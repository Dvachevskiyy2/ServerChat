using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using ServerChat.Core;
using ServerChat.Protocol;

namespace ServerChat.Server;

public sealed class ChatServer : IAsyncDisposable
{
    private readonly ServerOptions _options;
    private readonly TimeProvider _clock;
    private readonly Action<string> _log;
    private readonly TcpListener _listener;
    private readonly ChatRoom _room;
    private readonly Channel<RoomOperation> _commands;
    private readonly ConcurrentDictionary<Guid, TransportConnection> _connections = new();
    private readonly CancellationTokenSource _acceptCancellation = new();
    private readonly object _lifecycle = new();
    private Task _acceptTask = Task.CompletedTask;
    private Task _roomTask = Task.CompletedTask;
    private Task? _stopTask;
    private bool _started;

    public ChatServer(ServerOptions options, IMessageRepository repository,
        TimeProvider? clock = null, Action<string>? log = null)
    {
        options.Validate();
        ArgumentNullException.ThrowIfNull(repository);
        _options = options;
        _clock = clock ?? TimeProvider.System;
        _log = log ?? (_ => { });
        _listener = new TcpListener(options.Address, options.Port);
        _room = new ChatRoom(repository, _clock);
        _commands = Channel.CreateBounded<RoomOperation>(new BoundedChannelOptions(options.CommandCapacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait
        });
    }

    public IPEndPoint EndPoint => (IPEndPoint)_listener.LocalEndpoint;

    public void Start()
    {
        lock (_lifecycle)
        {
            if (_started || _stopTask is not null)
                throw new InvalidOperationException("Этот экземпляр сервера уже запускался или остановлен.");
            _listener.Start();
            _started = true;
            _roomTask = ProcessCommandsAsync();
            _acceptTask = AcceptAsync();
        }
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (!_acceptCancellation.IsCancellationRequested)
            {
                TcpClient client = await _listener.AcceptTcpClientAsync(_acceptCancellation.Token);
                if (_connections.Count >= _options.MaxConnections)
                {
                    client.Dispose();
                    continue;
                }
                var connection = new TransportConnection(client, _options, _clock);
                _connections.TryAdd(connection.SessionId, connection);
                connection.Completion = RunConnectionAsync(connection);
            }
        }
        catch (Exception exception) when (_acceptCancellation.IsCancellationRequested &&
            exception is OperationCanceledException or SocketException or ObjectDisposedException)
        {
            // Listener is intentionally stopped.
        }
    }

    private async Task RunConnectionAsync(TransportConnection connection)
    {
        try
        {
            await connection.RunAsync((packet, token) =>
                _commands.Writer.WriteAsync(new RoomOperation(connection, packet), token));
        }
        catch (Exception exception)
        {
            _log($"Ошибка соединения {connection.SessionId}: {exception.Message}");
        }
        finally
        {
            await _commands.Writer.WriteAsync(new RoomOperation(connection, null));
            // Abort can still be called by the room until its disconnect command is processed.
            // Disposal happens on the room loop after removing the user.
        }
    }

    private async Task ProcessCommandsAsync()
    {
        await foreach (RoomOperation operation in _commands.Reader.ReadAllAsync())
        {
            if (operation.StopCompletion is not null)
            {
                _room.Stop(_connections.Values);
                operation.StopCompletion.TrySetResult();
                continue;
            }
            TransportConnection peer = operation.Connection!;
            if (operation.Packet is null)
            {
                _room.Disconnected(peer);
                _connections.TryRemove(peer.SessionId, out _);
                peer.Dispose();
                continue;
            }
            try
            {
                await _room.DispatchAsync(peer, operation.Packet);
            }
            catch (Exception exception)
            {
                _log($"Ошибка обработки команды: {exception.Message}");
                ChatRoom.Error(peer, operation.Packet, "server_error", "Сервер не смог выполнить команду.");
            }
        }
    }

    public Task StopAsync()
    {
        lock (_lifecycle) return _stopTask ??= StopCoreAsync();
    }

    private async Task StopCoreAsync()
    {
        _acceptCancellation.Cancel();
        _listener.Stop();
        if (!_started) return;
        await _acceptTask;
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await _commands.Writer.WriteAsync(new RoomOperation(null, null, stopped));
        await stopped.Task;

        TransportConnection[] remaining = _connections.Values.ToArray();
        Task drained = Task.WhenAll(remaining.Select(connection => connection.Completion));
        try { await drained.WaitAsync(_options.ShutdownTimeout); }
        catch (TimeoutException)
        {
            foreach (var connection in remaining) connection.Abort();
            await drained;
        }
        _commands.Writer.TryComplete();
        await _roomTask;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _acceptCancellation.Dispose();
    }

    private sealed record RoomOperation(TransportConnection? Connection, Packet? Packet,
        TaskCompletionSource? StopCompletion = null);
}
