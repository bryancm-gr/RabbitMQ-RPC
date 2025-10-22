using TMP.RabbitMQ.Client;

MenuBuilder.DisplayMenu();
var messagePublisherContext = new MessagePublisherContext();
messagePublisherContext.SetStrategy(MenuBuilder.GetUserChoice());

await messagePublisherContext.Execute();
Console.WriteLine("Process finished");
