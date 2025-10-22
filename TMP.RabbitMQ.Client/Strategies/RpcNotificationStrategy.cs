using System.Collections.Concurrent;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using TMP.RabbitMQ.Client.Interfaces;

namespace TMP.RabbitMQ.Client.Strategies
{
    internal class RpcNotificationStrategy : IMessagePublisherStrategy
    {
        public async Task Execute()
        {
            var client = new RpcClient();
            await client.StartAsync();
            Console.WriteLine($"\n [x] Requesting the RPC Exchange");

            var response = await client.CallAsync("This is a test from the RPC client");
            Console.WriteLine($"\n [.] Response received: {response}");
        }
    }

    internal class RpcClient : IAsyncDisposable
    {
        private const string EXCHANGE_NAME = "ex.rpc.payment";
        private const string ROUTING_KEY = "rpc.payment";

        private readonly IConnectionFactory _connectionFactory;
        private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _callbackMapper = new();

        private IConnection? _connection;
        private IChannel? _channel;
        private string? _replyQueueName;

        public RpcClient()
        {
            _connectionFactory = new ConnectionFactory
            {
                HostName = "localhost",
                Port = 5672,
                UserName = "root",
                Password = "holamundo.",
            };
        }

        public async Task StartAsync()
        {
            _connection = await _connectionFactory.CreateConnectionAsync();
            _channel = await _connection.CreateChannelAsync();

            var result = await _channel.QueueDeclareAsync(
                durable: true,
                exclusive: false,
                autoDelete: false);

            _replyQueueName = result.QueueName;
            Console.WriteLine($"\n Queue declared: {result.QueueName}");

            var consumer = new AsyncEventingBasicConsumer(_channel);
            consumer.ReceivedAsync += (model, ea) =>
            {
                string? correlationId = ea.BasicProperties.CorrelationId;
                if (string.IsNullOrEmpty(correlationId))
                {
                    return Task.CompletedTask;
                }

                Console.WriteLine($"[x]. Receiving message with '{correlationId}' the given correlationId");
                if (_callbackMapper.TryRemove(correlationId, out var tcs))
                {
                    var body = ea.Body.ToArray();
                    var response = Encoding.UTF8.GetString(body);
                    tcs.TrySetResult(response);
                }

                return Task.CompletedTask;
            };

            await _channel.BasicConsumeAsync(_replyQueueName, true, consumer);
        }

        public async Task<string> CallAsync(string message, CancellationToken cancellationToken = default)
        {
            if (_channel is null)
                throw new InvalidOperationException();

            string correlationId = Guid.NewGuid().ToString();
            var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            _callbackMapper.TryAdd(correlationId, tcs);

            await _channel.BasicPublishAsync(
                exchange: EXCHANGE_NAME,
                routingKey: ROUTING_KEY,
                mandatory: true,
                basicProperties: new BasicProperties
                {
                    CorrelationId = correlationId,
                    ReplyTo = _replyQueueName
                },
                body: Encoding.UTF8.GetBytes(message)
            );

            Console.WriteLine("[x]. Publishing RPC Message");
            using CancellationTokenRegistration ctr = cancellationToken.Register(() =>
            {
                _callbackMapper.TryRemove(correlationId, out _);
                tcs.SetCanceled();
            });

            return await tcs.Task;
        }

        public async ValueTask DisposeAsync()
        {
            if (_channel is not null)
            {
                await _channel.CloseAsync();
            }

            if (_connection is not null)
            {
                await _connection.CloseAsync();
            }
        }
    }
}
