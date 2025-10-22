namespace TMP.RabbitMQ.Client.Interfaces
{
    internal interface IMessagePublisherStrategy
    {
        public Task Execute();
    }
}
