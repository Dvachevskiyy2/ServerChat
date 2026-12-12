using System.Net;

namespace ServerChat.Server;

public sealed record ServerOptions
{
    public IPAddress Address { get; init; } = IPAddress.Any;
    public int Port { get; init; } = 5000;
    public int MaxConnections { get; init; } = 32;
    public int OutgoingCapacity { get; init; } = 64;
    public int CommandCapacity { get; init; } = 128;
    public TimeSpan JoinTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(45);
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(3);

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Address);
        if (Port is < 0 or > 65535 || MaxConnections <= 0 || OutgoingCapacity <= 0 || CommandCapacity <= 0)
            throw new ArgumentOutOfRangeException(nameof(Port), "Некорректные лимиты сервера.");
        if (JoinTimeout <= TimeSpan.Zero || HeartbeatInterval <= TimeSpan.Zero ||
            IdleTimeout <= HeartbeatInterval || ShutdownTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(JoinTimeout), "Некорректные тайм-ауты сервера.");
    }
}
