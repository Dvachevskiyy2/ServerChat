namespace ServerChat.Protocol;

public sealed class ProtocolException : IOException
{
    public ProtocolException(string message) : base(message) { }

    public ProtocolException(string message, Exception innerException)
        : base(message, innerException) { }
}
