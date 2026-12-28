using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.IO.Compression;
using System.Text;
using System.Text.Json;

namespace PagamentoFake.Mensageria;

public sealed class RabbitMQPublisher(RabbitMQConexao conexao,
            ILogger<RabbitMQPublisher> logger)
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public async Task PublicarAsync<T>(
        T evento,
        string routingKey,
        Guid eventoId,
        CancellationToken ct = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(evento);

        ArgumentException.ThrowIfNullOrWhiteSpace(routingKey);

        if (eventoId == Guid.Empty)
            throw new ArgumentException(
                "O identificador do evento é inválido.",
                nameof(eventoId));

        var connection = await conexao
            .ObterConexaoAsync(ct);

        //Cria um canal de publicação com Publisher Confirms habilitado.
        var channelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true);

        await using var channel = await connection
            .CreateChannelAsync(channelOptions, ct);

        //Transforma o objeto do evento em bytes contendo JSON
        var body = JsonSerializer.SerializeToUtf8Bytes(
            evento,
            JsonOptions);

        var properties = new BasicProperties
        {
            ContentType = "application/json",
            Persistent = true,
            MessageId = eventoId.ToString(),
            Type = typeof(T).Name
        };
        //Publica o evento na exchange e aguarda a confirmação do broker, conforme a configuração do canal.
        await channel.BasicPublishAsync(
            exchange: RabbitMQTopologia.Exchange,
            routingKey: routingKey,
            mandatory: true,
            basicProperties: properties,
            body: body,
            cancellationToken: ct);

        logger.LogInformation(
            "Evento {Evento} publicado. " +
            "Exchange: {Exchange}, " +
            "RoutingKey: {RoutingKey}, " +
            "MessageId: {MessageId}, " +
            "PayloadBytes: {PayloadBytes}",
            typeof(T).Name,
            RabbitMQTopologia.Exchange,
            routingKey,
            properties.MessageId,
            body.Length);
    }
}
