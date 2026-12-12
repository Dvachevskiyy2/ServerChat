using System.Net.Sockets;
using ServerChat.Protocol;
using ServerChat.Server;

namespace ServerChat.Tests;

public sealed class ChatRoomTests
{
    [Fact]
    public async Task RejectedDeliveryDisconnectsSlowPeerWithoutBlockingOthers()
    {
        var room = new ChatRoom(new InMemoryMessageRepository(), TimeProvider.System);
        var healthy = new FakePeer();
        var slow = new FakePeer();
        await room.DispatchAsync(healthy, Packet.Create(PacketKind.Join, new JoinRequest("Быстрый")));
        await room.DispatchAsync(slow, Packet.Create(PacketKind.Join, new JoinRequest("Медленный")));
        healthy.Received.Clear();
        slow.RejectWrites = true;

        await room.DispatchAsync(healthy, Packet.Create(PacketKind.SendMessage,
            new SendMessageRequest("Сообщение"))).AsTask().WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(slow.IsClosing);
        Assert.False(healthy.IsClosing);
        Assert.Equal(new[] { PacketKind.ChatEvent, PacketKind.Acknowledged }, healthy.Received.Select(packet => packet.Kind));
        room.Disconnected(slow);
        room.Disconnected(slow);
        Assert.Single(healthy.Received, packet => packet.Kind == PacketKind.ChatEvent &&
            packet.ReadPayload<ChatEvent>().EventType == "user_left");
    }

    [Fact]
    public void OutgoingQueueIsBoundedAndAbortIsSafeAfterDisposal()
    {
        using var connection = new TransportConnection(new TcpClient(),
            new ServerOptions { OutgoingCapacity = 1 }, TimeProvider.System);
        var packet = Packet.Create(PacketKind.Ping, new EmptyPayload());
        Assert.True(connection.TrySend(packet));
        Assert.False(connection.TrySend(packet));
        connection.Abort();
        Assert.False(connection.TrySend(packet));
        connection.Dispose();
        connection.Abort();
    }

    private sealed class FakePeer : IChatPeer
    {
        public Guid SessionId { get; } = Guid.NewGuid();
        public string? UserName { get; private set; }
        public bool IsClosing { get; private set; }
        public bool RejectWrites { get; set; }
        public List<Packet> Received { get; } = new();
        public void SetUserName(string name) => UserName = name;
        public bool TrySend(Packet packet)
        {
            if (RejectWrites || IsClosing) return false;
            Received.Add(packet);
            return true;
        }
        public void Complete() => IsClosing = true;
        public void Abort() => IsClosing = true;
    }
}
