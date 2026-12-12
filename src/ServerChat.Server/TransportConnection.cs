using System.Net.Sockets;
using System.Threading.Channels;
using ServerChat.Protocol;

namespace ServerChat.Server;

internal sealed class TransportConnection : IChatPeer, IDisposable
{
    private readonly TcpClient _client;
    private readonly ServerOptions _options;
    private readonly TimeProvider _clock;
    private readonly Channel<Packet> _outgoing;
    private readonly CancellationTokenSource _abort = new();
    private readonly long _acceptedAt;
    private long _lastReceivedAt;
    private int _closing;
    private string? _userName;
    private readonly object _disposeGate = new();
    private bool _disposed;

    internal TransportConnection(TcpClient client, ServerOptions options, TimeProvider clock)
    {
        _client = client;
        _client.NoDelay = true;
        _options = options;
        _clock = clock;
        _acceptedAt = _lastReceivedAt = clock.GetTimestamp();
        _outgoing = Channel.CreateBounded<Packet>(new BoundedChannelOptions(options.OutgoingCapacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait
        });
    }

    public Guid SessionId { get; } = Guid.NewGuid();
    public string? UserName => Volatile.Read(ref _userName);
    public bool IsClosing => Volatile.Read(ref _closing) != 0;
    internal Task Completion { get; set; } = Task.CompletedTask;
    public void SetUserName(string name) => Volatile.Write(ref _userName, name);
    public bool TrySend(Packet packet) => !IsClosing && _outgoing.Writer.TryWrite(packet);

    public void Complete()
    {
        Interlocked.Exchange(ref _closing, 1);
        _outgoing.Writer.TryComplete();
    }

    public void Abort()
    {
        lock (_disposeGate)
        {
            if (_disposed) return;
            Complete();
            _abort.Cancel();
            _client.Close();
        }
    }

    internal async Task RunAsync(Func<Packet, CancellationToken, ValueTask> dispatch)
    {
        NetworkStream stream = _client.GetStream();
        Task reader = ReadAsync(stream, dispatch);
        Task writer = WriteAsync(stream);
        Task heartbeat = MonitorAsync();
        try
        {
            await Task.WhenAny(reader, writer, heartbeat);
        }
        finally
        {
            Abort();
            // Observe every task so no background fault is left unobserved.
            await ObserveAsync(Task.WhenAll(reader, writer, heartbeat));
        }
    }

    private async Task ReadAsync(NetworkStream stream, Func<Packet, CancellationToken, ValueTask> dispatch)
    {
        while (!_abort.IsCancellationRequested)
        {
            Packet? packet = await PacketStream.ReadAsync(stream, _abort.Token);
            if (packet is null) return;
            Interlocked.Exchange(ref _lastReceivedAt, _clock.GetTimestamp());
            await dispatch(packet, _abort.Token);
        }
    }

    private async Task WriteAsync(NetworkStream stream)
    {
        await foreach (Packet packet in _outgoing.Reader.ReadAllAsync(_abort.Token))
            await PacketStream.WriteAsync(stream, packet, _abort.Token);
    }

    private async Task MonitorAsync()
    {
        using var timer = new PeriodicTimer(_options.HeartbeatInterval, _clock);
        while (await timer.WaitForNextTickAsync(_abort.Token))
        {
            if (IsClosing) continue; // Allow the writer to drain until the server shutdown deadline.
            long now = _clock.GetTimestamp();
            if (UserName is null)
            {
                if (_clock.GetElapsedTime(_acceptedAt, now) >= _options.JoinTimeout) return;
            }
            else
            {
                if (_clock.GetElapsedTime(Interlocked.Read(ref _lastReceivedAt), now) >= _options.IdleTimeout) return;
                if (!TrySend(Packet.Create(PacketKind.Ping, new EmptyPayload()))) return;
            }
        }
    }

    private static async Task ObserveAsync(Task task)
    {
        try { await task; }
        catch (Exception exception) when (exception is IOException or SocketException or OperationCanceledException or ObjectDisposedException)
        {
            // Expected for a peer disconnect, malformed frame, cancellation or server shutdown.
        }
    }

    public void Dispose()
    {
        lock (_disposeGate)
        {
            if (_disposed) return;
            _disposed = true;
            _client.Dispose();
            _abort.Dispose();
        }
    }
}
