namespace ServerChat.Core;

public sealed record ChatMessage(
    Guid Id, long Sequence, Guid AuthorSessionId, string AuthorName,
    DateTimeOffset SentAtUtc, string Text);

public interface IMessageRepository
{
    ValueTask AddAsync(ChatMessage message, CancellationToken cancellationToken);
    ValueTask<IReadOnlyList<ChatMessage>> GetRecentAsync(int count, CancellationToken cancellationToken);
}
