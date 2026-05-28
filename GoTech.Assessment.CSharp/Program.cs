var broker = new Broker();
var topic1 = new Topic();
var topic2 = new Topic();
var deadLetterQueue = new DeadLetterQueue();

var publisher1 = new Publisher(broker, topic1);
var publisher2 = new Publisher(broker, topic2);

for (int i = 0; i < 5; i++)
{
    publisher1.Publish($"Message {i}");
    publisher2.Publish($"Message {i}");
}

var subscriber1 = new Subscriber(broker, deadLetterQueue, topic1);
subscriber1.Subscribe();

for (int i = 5; i < 10; i++)
{
    publisher1.Publish($"Message {i}");
    publisher2.Publish($"Message {i}");
}

var subscriber2 = new Subscriber(broker, deadLetterQueue, topic1, topic2);
subscriber2.Subscribe();

Console.ReadLine();

internal sealed class Broker
{
    private readonly List<Message> _messages = [];

    public int MessageCount => _messages.Count;

    public void Send<TMessage>(TMessage message, Topic topic)
    {
        if (message is null)
        {
            return;
        }

        _messages.Add(new Message(message, topic));
    }

    public Message? Read(int offset, params Topic[] topics)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(offset, _messages.Count);

        return _messages.Skip(offset)
            .Take(1).FirstOrDefault(x => topics.Contains(x.Topic));
    }

    public void Remove(int offset)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(offset, _messages.Count);

        _messages.RemoveAt(offset);
    }
}

internal sealed class Publisher(
    Broker broker,
    Topic topic)
{
    public void Publish<TMessage>(TMessage message)
    {
        broker.Send(message, topic);
    }
}

internal sealed class Subscriber(
    Broker broker,
    DeadLetterQueue deadLetterQueue,
    params Topic[] topics)
{
    private readonly string _id = $"subscriber{++_idCounter}";
    private static int _idCounter;
    private bool _isSubscribed;
    private int _readPosition;
    private readonly List<int> _deadLetteredMessageIds = [];

    public async Task Subscribe()
    {
        if (_isSubscribed)
        {
            return;
        }

        while (true)
        {
            _isSubscribed = true;

            if (_readPosition >= broker.MessageCount)
            {
                return;
            }

            Message? message = broker.Read(_readPosition, topics);
            if (message is null || _deadLetteredMessageIds.Any(x => x == message.Id))
            {
                _readPosition++;
                continue;
            }

            try
            {
                if (_readPosition > 0 && _readPosition % 10 == 0)
                {
                    throw new Exception();
                }

                Console.WriteLine($"Consumed by {_id} -> {message}");
                _readPosition++;
            }
            catch (Exception)
            {
                deadLetterQueue.Add(_id, message);
                _deadLetteredMessageIds.Add(message.Id);
                //broker.Remove(_readPosition);
                Console.WriteLine($"Dead-lettered by {_id} -> {message}");
            }

            await Task.Delay(50);
        }
    }
}

internal sealed record Message(object Data, Topic Topic)
{
    public readonly int Id = ++_idCounter;
    private static int _idCounter;
}

internal sealed class Topic
{
    private readonly string _id = $"topic{++_idCounter}";
    private static int _idCounter;

    public override string ToString()
    {
        return $"{_id}";
    }
}

internal sealed record DeadLetteredMessage(string SubscriberId, Message Message, string? ErrorMessage = null)
{
    public int Id => ++_idCounter;
    private static int _idCounter;
}

internal sealed class DeadLetterQueue
{
    private readonly List<DeadLetteredMessage> _messages = [];

    public void Add(string subscriberId, Message message, string? errorMessage = null)
    {
        _messages.Add(new DeadLetteredMessage(subscriberId, message, errorMessage));
    }
}