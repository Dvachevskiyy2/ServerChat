using ServerChat.Protocol;

namespace ServerChat.Server;

internal interface IChatPeer
{
    Guid SessionId { get; }
    string? UserName { get; }
    bool IsClosing { get; }
    void SetUserName(string name);
    bool TrySend(Packet packet);
    void Complete();
    void Abort();
}
