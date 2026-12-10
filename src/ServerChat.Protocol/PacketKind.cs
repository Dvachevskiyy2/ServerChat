namespace ServerChat.Protocol;

public enum PacketKind
{
    Join, Joined, Leave, SendMessage, EditMessage, DeleteMessage,
    GetHistory, History, UploadImage, GetImage, Image, ChatEvent,
    Acknowledged, Error, Ping, Pong, ServerStopping
}
