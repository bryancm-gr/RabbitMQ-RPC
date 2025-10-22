using System.Text.Json;
using RabbitMQ.Client;
using Security.Encryption.AES.Enums;
using Security.Encryption.AES;
using TMP.RabbitMQ.Client.Interfaces;

namespace TMP.RabbitMQ.Client.Strategies
{
  internal class LocalMessageNotificationStrategy : IMessagePublisherStrategy
  {
    public async Task Execute()
    {
      var factory = new ConnectionFactory
      {
        HostName = "localhost",
        Port = 5672,
        UserName = "root",
        Password = "holamundo.",
      };

      using var connection = await factory.CreateConnectionAsync();
      using var channel = await connection.CreateChannelAsync();
      Console.WriteLine("\nRabbitMQ connection established");

      var encrypter = new SecureEncryptionBuilder()
          .WithKey(Convert.FromBase64String("ZXBUeUxkc2U3ZklrcjhNbjhDYjdyOGJ4c0dCWnVQbmM="))
          .UseMode(AesEncryptionMode.GCM)
          .Build();

      Console.WriteLine("\nEncrypter created");

      var exchange = "notification.direct";
      var routingKey = "notification.direct.email";
      //var payload = "{\r\n  \"to\": \"b.carrera@gruporamos.com\",\r\n  \"cc\": \"\",\r\n  \"bcc\": \"\",\r\n  \"subject\": \"Testing with new DTO\",\r\n  \"body\": \"<strong>Here's the payload</strong>\"\r\n}";

      var body = @"
<!DOCTYPE html>
<html lang=""en"">
<head>
  <meta charset=""UTF-8"">
  <title>Welcome Email</title>
  <style>
    body {
      margin: 0;
      padding: 0;
      background-color: #f4f4f4;
      font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
    }
    .email-container {
      max-width: 600px;
      margin: 30px auto;
      background-color: #ffffff;
      border-radius: 8px;
      overflow: hidden;
      box-shadow: 0 2px 8px rgba(0,0,0,0.1);
    }
    .header {
      background-color: #4a90e2;
      color: white;
      text-align: center;
      padding: 30px 20px;
    }
    .header h1 {
      margin: 0;
      font-size: 28px;
    }
    .body {
      padding: 20px;
      color: #333;
      line-height: 1.6;
    }
    .body img {
      max-width: 100%;
      height: auto;
      display: block;
      margin: 20px auto;
      border-radius: 8px;
    }
    .footer {
      background-color: #f0f0f0;
      text-align: center;
      padding: 15px;
      font-size: 12px;
      color: #777;
    }
  </style>
</head>
<body>
  <div class=""email-container"">
    <div class=""header"">
      <h1>Welcome to Our Community!</h1>
    </div>
    <div class=""body"">
      <p>Hello and welcome!</p>
      <p>We're thrilled to have you join us. Get ready to explore, learn, and grow with our amazing team and resources. Whether you're here to connect, share, or simply look around, we're glad you're here.</p>
      
      <!-- Image Placeholder -->
      <img src=""https://gruporamos.com/images/grupo-ramos-logo-portada.png"" alt=""Welcome Image"">

      <p>If you have any questions, don’t hesitate to reach out. We're always here to help!</p>
      <p>Cheers,<br>The Team</p>
    </div>
    <div class=""footer"">
      &copy; 2025 Your Company. All rights reserved.
    </div>
  </div>
</body>
</html>";
      string[] recipients = ["b.carrera@gruporamos.com"];

      foreach (var item in recipients)
      {
        await channel.BasicPublishAsync(exchange, routingKey, encrypter.Encrypt(JsonSerializer.Serialize(new
        {
          to = item,
          replyTo = "d.patricio@gruporamos.com",
          cc = "",
          bcc = "",
          subject = "Welcome to our community(d)",
          body
        })));
      }



      Console.WriteLine("\nMessage sent to RabbitMQ");
    }
  }
}
