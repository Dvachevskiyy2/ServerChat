using System.Buffers.Binary;
using System.Text;
using ServerChat.Protocol;

namespace ServerChat.Tests;

public sealed class PacketStreamTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(7)]
    public async Task FragmentedReadsPreserveUnicodeAndCorrelation(int fragmentSize)
    {
        var sent = Packet.Create(PacketKind.SendMessage, new SendMessageRequest("Привет, мир! 🌍"));
        using var buffer = new MemoryStream();
        await PacketStream.WriteAsync(buffer, sent);
        using var input = new FragmentedStream(buffer.ToArray(), fragmentSize);

        var received = Assert.IsType<Packet>(await PacketStream.ReadAsync(input));

        Assert.Equal(sent.Id, received.Id);
        Assert.Equal(PacketKind.SendMessage, received.Kind);
        Assert.Equal("Привет, мир! 🌍", received.ReadPayload<SendMessageRequest>().Text);
        Assert.Null(await PacketStream.ReadAsync(input));
    }

    [Fact]
    public async Task ConsecutiveFramesRemainSeparate()
    {
        using var stream = new MemoryStream();
        await PacketStream.WriteAsync(stream, Packet.Create(PacketKind.Join, new JoinRequest("Артём")));
        await PacketStream.WriteAsync(stream, Packet.Create(PacketKind.Ping, new EmptyPayload()));
        stream.Position = 0;

        Assert.Equal(PacketKind.Join, (await PacketStream.ReadAsync(stream))!.Kind);
        Assert.Equal(PacketKind.Ping, (await PacketStream.ReadAsync(stream))!.Kind);
        Assert.Null(await PacketStream.ReadAsync(stream));
    }

    [Fact]
    public async Task EveryTruncationInsideFrameFails()
    {
        using var buffer = new MemoryStream();
        await PacketStream.WriteAsync(buffer, Packet.Create(PacketKind.Join, new JoinRequest("Тест")));
        byte[] frame = buffer.ToArray();
        for (int length = 1; length < frame.Length; length++)
        {
            using var truncated = new MemoryStream(frame, 0, length);
            await Assert.ThrowsAsync<EndOfStreamException>(async () => await PacketStream.ReadAsync(truncated));
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    [InlineData(ProtocolLimits.MaxFrameBytes + 1)]
    [InlineData(int.MaxValue)]
    public async Task InvalidLengthIsRejectedBeforeReadingBody(int length)
    {
        byte[] header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, length);
        using var stream = new MemoryStream(header);

        await Assert.ThrowsAsync<ProtocolException>(async () => await PacketStream.ReadAsync(stream));
        Assert.Equal(4, stream.Position);
    }

    [Theory]
    [InlineData("null")]
    [InlineData("[]")]
    [InlineData("{")]
    [InlineData("{}")]
    [InlineData("{\"version\":1,\"kind\":\"Ping\",\"payload\":{}}")]
    [InlineData("{\"version\":2,\"kind\":\"Ping\",\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":{}}")]
    [InlineData("{\"version\":1,\"kind\":\"Unknown\",\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":{}}")]
    [InlineData("{\"version\":1,\"kind\":0,\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":{}}")]
    [InlineData("{\"version\":1,\"kind\":\"Ping\",\"id\":\"00000000-0000-0000-0000-000000000000\",\"payload\":{}}")]
    [InlineData("{\"version\":1,\"kind\":\"Ping\",\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":null}")]
    [InlineData("{\"version\":1,\"kind\":\"Ping\",\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":[]}")]
    public async Task InvalidEnvelopeIsRejected(string json)
    {
        using var stream = Frame(Encoding.UTF8.GetBytes(json));
        await Assert.ThrowsAsync<ProtocolException>(async () => await PacketStream.ReadAsync(stream));
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("{\"userName\":null}")]
    [InlineData("{\"userName\":42}")]
    public async Task InvalidTypedPayloadIsRejected(string payload)
    {
        string json = "{\"version\":1,\"kind\":\"Join\",\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":" + payload + "}";
        using var stream = Frame(Encoding.UTF8.GetBytes(json));
        var packet = Assert.IsType<Packet>(await PacketStream.ReadAsync(stream));
        Assert.Throws<ProtocolException>(() => packet.ReadPayload<JoinRequest>());
    }

    [Fact]
    public async Task MaximumLengthFrameIsAccepted()
    {
        byte[] json = Encoding.UTF8.GetBytes("{\"version\":1,\"kind\":\"Ping\",\"id\":\"11111111-1111-1111-1111-111111111111\",\"payload\":{}}");
        byte[] body = new byte[ProtocolLimits.MaxFrameBytes];
        Array.Fill(body, (byte)' ');
        json.CopyTo(body, 0);
        using var stream = Frame(body);
        Assert.Equal(PacketKind.Ping, (await PacketStream.ReadAsync(stream))!.Kind);
    }

    [Fact]
    public async Task OversizedWriteLeavesStreamUntouched()
    {
        var packet = Packet.Create(PacketKind.SendMessage,
            new SendMessageRequest(new string('x', ProtocolLimits.MaxFrameBytes)));
        using var stream = new MemoryStream();
        await Assert.ThrowsAsync<ProtocolException>(async () => await PacketStream.WriteAsync(stream, packet));
        Assert.Equal(0, stream.Length);
    }

    [Fact]
    public async Task InvalidOutgoingPacketLeavesStreamUntouched()
    {
        var packet = Packet.Create(PacketKind.Ping, new EmptyPayload()) with { Version = 99 };
        using var stream = new MemoryStream();
        await Assert.ThrowsAsync<ProtocolException>(async () => await PacketStream.WriteAsync(stream, packet));
        Assert.Equal(0, stream.Length);
    }

    [Fact]
    public async Task CancellationIsPropagated()
    {
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        using var stream = Frame(Encoding.UTF8.GetBytes("{}"));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await PacketStream.ReadAsync(stream, cancellation.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await PacketStream.WriteAsync(stream, Packet.Create(PacketKind.Ping, new EmptyPayload()), cancellation.Token));
    }

    private static MemoryStream Frame(byte[] body)
    {
        var stream = new MemoryStream();
        Span<byte> header = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, body.Length);
        stream.Write(header);
        stream.Write(body);
        stream.Position = 0;
        return stream;
    }

    private sealed class FragmentedStream(byte[] content, int fragmentSize) : MemoryStream(content)
    {
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            base.ReadAsync(buffer[..Math.Min(buffer.Length, fragmentSize)], cancellationToken);
    }
}
