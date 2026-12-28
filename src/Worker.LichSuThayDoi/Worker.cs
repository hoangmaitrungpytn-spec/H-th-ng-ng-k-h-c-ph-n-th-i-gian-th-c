using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts.Events;

namespace Worker.LichSuThayDoi;

public class Worker(IConfiguration config, ILogger<Worker> logger) : BackgroundService
{
    private readonly string _logFilePath = Path.Combine(AppContext.BaseDirectory, "lich_su_dang_ky.log");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var host = config["RabbitMQ:Host"] ?? "localhost";
        var factory = new ConnectionFactory { HostName = host };

        await using var conn = await factory.CreateConnectionAsync(stoppingToken);
        await using var channel = await conn.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync("registration.events", ExchangeType.Fanout, durable: true, cancellationToken: stoppingToken);
        var queue = await channel.QueueDeclareAsync("audit.history.queue", durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(queue.QueueName, "registration.events", string.Empty, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());
            var evt = JsonSerializer.Deserialize<RegistrationEvent>(json);
            if (evt is not null)
            {
                var logLine = $"[{evt.Timestamp:yyyy-MM-dd HH:mm:ss}] {evt.EventType} | SV: {evt.StudentId} | HP: {evt.CourseId} | Con lai: {evt.RemainingSeats} | Ma DK: {evt.RegistrationId}";
                logger.LogInformation("{LogLine}", logLine);

                await File.AppendAllTextAsync(_logFilePath, logLine + Environment.NewLine, stoppingToken);
            }
            await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
        };

        await channel.BasicConsumeAsync(queue.QueueName, autoAck: false, consumer, stoppingToken);
        logger.LogInformation("Worker Lich su thay doi dang lang nghe su kien tu RabbitMQ...");

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}