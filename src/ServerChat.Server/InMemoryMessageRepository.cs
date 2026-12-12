using ServerChat.Core;

namespace ServerChat.Server;

/// <summary>Temporary storage, accessed only by the serialized room command loop.</summary>
public sealed class InMemoryMessageRepository : IMessageRepository
{
    private readonly Queue<ChatMessage> _messages = new();
    private const int Capacity = 1000;

    public ValueTask AddAsync(ChatMessage message, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _messages.Enqueue(message);
        if (_messages.Count > Capacity) _messages.Dequeue();
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyList<ChatMessage>> GetRecentAsync(int count, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult<IReadOnlyList<ChatMessage>>(_messages.TakeLast(count).ToArray());
    }
}
