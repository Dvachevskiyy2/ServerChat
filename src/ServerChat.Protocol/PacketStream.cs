using System.Buffers.Binary;
using System.Text.Json;

namespace ServerChat.Protocol;

/// <summary>
/// Length-prefixed JSON framing. The caller owns the stream and must serialize writes.
/// A partial read/write or cancellation requires closing the connection.
/// </summary>
public static class PacketStream
{
    public static async ValueTask<Packet?> ReadAsync(
        Stream stream, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        var header = new byte[sizeof(int)];
        // EOF before the header is a clean disconnect; EOF inside a frame is truncation.
        if (await stream.ReadAsync(header.AsMemory(0, 1), cancellationToken).ConfigureAwait(false) == 0)
        {
            return null;
        }

        await stream.ReadExactlyAsync(header.AsMemory(1), cancellationToken).ConfigureAwait(false);
        int length = BinaryPrimitives.ReadInt32BigEndian(header);
        if (length <= 0 || length > ProtocolLimits.MaxFrameBytes)
        {
            throw new ProtocolException("Недопустимая длина TCP-кадра.");
        }

        var body = new byte[length];
        await stream.ReadExactlyAsync(body, cancellationToken).ConfigureAwait(false);
        try
        {
            var packet = JsonSerializer.Deserialize<Packet>(body, PacketJson.Options)
                ?? throw new ProtocolException("Пустой TCP-пакет.");
            Validate(packet);
            return packet;
        }
        catch (JsonException exception)
        {
            throw new ProtocolException("Некорректный JSON или структура TCP-пакета.", exception);
        }
    }

    public static async ValueTask WriteAsync(
        Stream stream, Packet packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(packet);
        Validate(packet);
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(packet, PacketJson.Options);
        if (body.Length > ProtocolLimits.MaxFrameBytes)
        {
            throw new ProtocolException("TCP-пакет превышает допустимый размер.");
        }

        var header = new byte[sizeof(int)];
        BinaryPrimitives.WriteInt32BigEndian(header, body.Length);
        await stream.WriteAsync(header, cancellationToken).ConfigureAwait(false);
        await stream.WriteAsync(body, cancellationToken).ConfigureAwait(false);
    }

    private static void Validate(Packet packet)
    {
        if (packet.Version != ProtocolLimits.Version)
        {
            throw new ProtocolException("Версия протокола не поддерживается.");
        }
        if (!Enum.IsDefined(packet.Kind))
        {
            throw new ProtocolException("Неизвестный тип пакета.");
        }
        if (packet.Id == Guid.Empty || packet.Payload.ValueKind != JsonValueKind.Object)
        {
            throw new ProtocolException("Пакет должен содержать идентификатор и объект данных.");
        }
    }
}
