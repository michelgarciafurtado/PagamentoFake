using PagamentoFake.Contratos;
using PagamentoFake.Mensageria;
using PagamentoFake.Servicos;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;

namespace PagamentoFake.Consumers;

public sealed class PagamentoConsumer(RabbitMQConexao conexao,
                                      RabbitMQTopologia topologia,
                                      RabbitMQPublisher publisher,
                                      ProcessadorPagamento processadorPagamento,
                                      ILogger<PagamentoConsumer> logger) : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions =
        new(JsonSerializerDefaults.Web);



    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await topologia.ConfigurarAsync(stoppingToken);

        var conn = await conexao.ObterConexaoAsync(stoppingToken);

        await using var channel = await conn.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_,ea) =>
        {
            await ProcessarMensagemAsync(channel, ea, stoppingToken);
        };

        //Registra o consumer no RabbitMQ
        var consumerTag = await channel.BasicConsumeAsync(
            queue: RabbitMQTopologia.FilaSolicitacoes,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
           "Consumer iniciado. Fila: {Fila}, ConsumerTag: {ConsumerTag}",
           RabbitMQTopologia.FilaSolicitacoes,
           consumerTag);

        await Task.Delay(
               Timeout.Infinite,
               stoppingToken);

    }

    private async Task ProcessarMensagemAsync(IChannel channel, BasicDeliverEventArgs ea, CancellationToken ct)
    {
        PagamentosSolicitado solicitacao;

        try
        {
            ct.ThrowIfCancellationRequested();
            solicitacao = DesserializarSolicitacao(ea.Body); //Converte o JSON recebido em PagamentosSolicitado e valida seus campos.

        }
        catch (OperationCanceledException)
                when (ct.IsCancellationRequested)
        {
            logger.LogInformation(
           "Processamento interrompido pelo encerramento do serviço.");

            return;
        }
        catch (JsonException ex)
        {
            logger.LogError(ex, "Mensagem invalida {DeliveryTag}", ea.DeliveryTag);

            await channel.BasicNackAsync(
            deliveryTag: ea.DeliveryTag,
            multiple: false,
            requeue: false,
            cancellationToken: ct);

            return;
        }
        bool aprovado;

        try
        {
     
            logger.LogInformation(
               "Solicitação recebida. " +
               "EventoId: {EventoId}, " +
               "DoacaoId: {DoacaoId}, " +
               "Valor: {Valor}, " +
               "Redelivered: {Redelivered}",
               solicitacao.EventoId,
               solicitacao.DoacaoId,
               solicitacao.Valor,
               ea.Redelivered);

            aprovado = await processadorPagamento.ProcessarAsync(solicitacao.Valor, ct);//retorna na proporcao 80/20 pagamento aprovado/reprovado

            await PublicarResultadoAsync(solicitacao, aprovado, ct);//Cria um evento PagamentoAprovado ou PagamentoRecusado.

        }
        catch (OperationCanceledException)
        when (ct.IsCancellationRequested)
        {
            logger.LogInformation(
                "Processamento interrompido. DoacaoId: {DoacaoId}",
                solicitacao.DoacaoId);

            return;
        }
        catch (Exception ex)
        {
            logger.LogError(
                ex,
                "Falha no processamento. DeliveryTag: {DeliveryTag}",
                ea.DeliveryTag);

            await Task.Delay(
                TimeSpan.FromSeconds(5),
                ct);

            await channel.BasicNackAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false,
                requeue: true,
                cancellationToken: ct);

            return;
        }

        await channel.BasicAckAsync(
           deliveryTag: ea.DeliveryTag,
           multiple: false,
           cancellationToken: ct);

            logger.LogInformation(
                "Pagamento processado. " +
                "DoacaoId: {DoacaoId}, " +
                "Aprovado: {Aprovado}, " +
                "DeliveryTag: {DeliveryTag}",
                solicitacao.DoacaoId,
                aprovado,
                ea.DeliveryTag);
    }
    
    private static PagamentosSolicitado DesserializarSolicitacao(ReadOnlyMemory<byte> body)
    {
        var solicitacao = JsonSerializer.Deserialize<PagamentosSolicitado>(body.Span, JsonOptions);

        if (solicitacao is null)
            throw new JsonException("Solicitacao de pagamento invalida");

        if (solicitacao.EventoId == Guid.Empty || solicitacao.DoacaoId == Guid.Empty
            || solicitacao.DoadorId == Guid.Empty || solicitacao.CampanhaId == Guid.Empty)
        {
            throw new JsonException("Identificadores de solicitação invalidos");
        }

        if (solicitacao.Valor <= 0)
        {
            throw new JsonException("O valor do pagamento deve ser maior que 0");
        }

        if (solicitacao.DataSolicitacao == default)
        {
            throw new JsonException("Data da solicitacao invalida");
        }

        return solicitacao;
    }

    private async Task PublicarResultadoAsync(
    PagamentosSolicitado solicitacao,
    bool aprovado,
    CancellationToken ct)
    {
        if (aprovado)
        {
            var evento = new PagamentoAprovado(
                EventoId: Guid.NewGuid(),
                DoacaoId: solicitacao.DoacaoId,
                PagamentoId: Guid.NewGuid(),
                Valor: solicitacao.Valor,
                DataProcessamento: DateTimeOffset.UtcNow
            );

            await publisher.PublicarAsync(
                evento,
                RabbitMQTopologia.PagamentoAprovado,
                evento.EventoId,
                ct);

            return;
        }

        var eventoRecusado = new PagamentoRecusado(
            EventoId: Guid.NewGuid(),
            DoacaoId: solicitacao.DoacaoId,
            Motivo: "Pagamento recusado pela operadora.",
            DataProcessamento: DateTimeOffset.UtcNow
        );

        await publisher.PublicarAsync(
            eventoRecusado,
            RabbitMQTopologia.PagamentoRecusado,
            eventoRecusado.EventoId,
            ct);
    }
}
