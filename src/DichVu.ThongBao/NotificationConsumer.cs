using System.Text;
using System.Text.Json;
using DichVu.ThongBao.Hubs;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts.Events;

namespace DichVu.ThongBao;

public class NotificationConsumer(
    IHubContext<CourseRegistrationHub> hubContext,
    IConfiguration config,
    ILogger<NotificationConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var host = config["RabbitMQ:Host"] ?? "localhost";
        var factory = new ConnectionFactory { HostName = host };

        await using var conn = await factory.CreateConnectionAsync(stoppingToken);
        await using var channel = await conn.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync("registration.events", ExchangeType.Fanout, durable: true, cancellationToken: stoppingToken);
        var queue = await channel.QueueDeclareAsync("notification.queue", durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(queue.QueueName, "registration.events", string.Empty, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());
            var evt = JsonSerializer.Deserialize<RegistrationEvent>(json);
            if (evt is not null)
            {
                logger.LogInformation("Nhan su kien {EventType} cho hoc phan {CourseId} (con {Remaining} cho)",
                    evt.EventType, evt.CourseId, evt.RemainingSeats);

                await hubContext.Clients.All.SendAsync("CourseSeatUpdated", evt, stoppingToken);
                await hubContext.Clients.Group(evt.CourseId).SendAsync("CourseSeatUpdated", evt, stoppingToken);
            }
            await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
        };

        await channel.BasicConsumeAsync(queue.QueueName, autoAck: false, consumer, stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}