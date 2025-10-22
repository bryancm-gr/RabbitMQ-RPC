using TMP.RabbitMQ.Client.Interfaces;

namespace TMP.RabbitMQ.Client
{
    internal class MessagePublisherContext
    {
        private IMessagePublisherStrategy? _strategy;

        public MessagePublisherContext()
        {
        }

        public MessagePublisherContext(IMessagePublisherStrategy strategy)
        {
            _strategy = strategy;
        }

        public void SetStrategy(IMessagePublisherStrategy strategy)
        {
            _strategy = strategy;
        }

        public async Task Execute()
        {
            if (_strategy is null)
                throw new InvalidOperationException("Strategy not set");

            await _strategy.Execute();
        }

    }
}
