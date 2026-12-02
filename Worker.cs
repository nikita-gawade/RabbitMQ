
using System.Text;
using System.Text.Json;
using Communication.Worker.Models;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Communication.Worker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _configuration;

    private IConnection? _connection;
    private IChannel? _channel;

    public Worker(
        ILogger<Worker> logger,
        IConfiguration configuration)
    {
        _logger = logger;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        var settings = _configuration.GetSection("RabbitMQ");

        var factory = new ConnectionFactory
        {
            HostName = settings["HostName"]!,
            Port = int.Parse(settings["Port"]!),
            UserName = settings["UserName"]!,
            Password = settings["Password"]!,
            VirtualHost = settings["VirtualHost"]!
        };

        _connection = await factory.CreateConnectionAsync(
            "Communication.Worker");

        _channel = await _connection.CreateChannelAsync();

        string queueName = settings["QueueName"]!;

        await _channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            string message = Encoding.UTF8.GetString(
                eventArgs.Body.ToArray());

            // ACK immediately after receiving
            await _channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false);

            _logger.LogInformation(
                "Message received and ACKed: {Message}",
                message);

            try
            {
                var email = JsonSerializer.Deserialize<EmailRequest>(message);

                if (email == null)
                    throw new Exception("Invalid email message");

                _logger.LogInformation(
                    "Processing RequestId: {RequestId}",
                    email.RequestId);

                // Simulate email sending
                await Task.Delay(1000, stoppingToken);

                _logger.LogInformation(
                    "Email sent successfully: {RequestId}",
                    email.RequestId);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Email processing failed");
            }
        };
        await _channel.BasicConsumeAsync(
            queue: queueName,
            autoAck: false,
            consumer: consumer);

        _logger.LogInformation(
            "Worker listening on queue: {QueueName}",
            queueName);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(
        CancellationToken cancellationToken)
    {
        if (_channel != null)
            await _channel.DisposeAsync();

        if (_connection != null)
            await _connection.DisposeAsync();

        await base.StopAsync(cancellationToken);
    }
}
