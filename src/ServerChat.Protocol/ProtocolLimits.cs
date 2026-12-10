namespace ServerChat.Protocol;

public static class ProtocolLimits
{
    public const int Version = 1;
    public const int MaxFrameBytes = 8 * 1024 * 1024;
    public const int MaxImageBytes = 5 * 1024 * 1024;
    public const int MaxTextLength = 4000;
    public const int MaxUserNameLength = 32;
    public const int MaxHistoryPageSize = 100;
}
