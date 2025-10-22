using TMP.RabbitMQ.Client.Interfaces;
using TMP.RabbitMQ.Client.Strategies;

namespace TMP.RabbitMQ.Client
{
  static class MenuBuilder
  {
    public static void DisplayMenu()
    {
      Console.WriteLine("1. RPC Pattern");
      Console.WriteLine("2. Message Notification (locally)");
      Console.Write("Select an option: ");
    }

    public static IMessagePublisherStrategy GetUserChoice()
    {
      var input = Console.ReadLine();
      return input?.Trim() switch
      {
        "1" => new RpcNotificationStrategy(),
        "2" => new LocalMessageNotificationStrategy(),
        _ => throw new InvalidOperationException("Invalid choice"),
      };
    }
  }
}