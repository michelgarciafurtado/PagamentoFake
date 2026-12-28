using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Mensageria;

public sealed class RabbitMQTopologia(RabbitMQConexao conn)
{
    public const string Exchange = "pagamentos.exchange";

    public const string FilaSolicitacoes = "pagamentos.solicitados";

    public const string FilaResultados = "pagamentos.resultados";

    public const string PagamentoSolicitado = "pagamento.solicitado";

    public const string PagamentoAprovado = "pagamento.aprovado";

    public const string PagamentoRecusado = "pagamento.recusado";

    public async Task ConfigurarAsync(CancellationToken ct = default)
    {
        var conexao = await conn.ObterConexaoAsync(ct);

        await using var channel = await conexao.CreateChannelAsync(cancellationToken: ct);

        await channel.ExchangeDeclareAsync(exchange: Exchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: ct);

        await channel.QueueDeclareAsync(
         queue: FilaSolicitacoes,
         durable: true,
         exclusive: false,
         autoDelete: false,
         arguments: new Dictionary<string, object?>
         {
             ["x-queue-type"] = "classic"
         },
         cancellationToken: ct);

        await channel.QueueDeclareAsync(
            queue: FilaResultados,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "classic"
            },
            cancellationToken: ct);

        await channel.QueueBindAsync(
            queue: FilaSolicitacoes,
            exchange: Exchange,
            routingKey: PagamentoSolicitado,
            cancellationToken: ct);

        await channel.QueueBindAsync(
          queue: FilaResultados,
          exchange: Exchange,
          routingKey: PagamentoAprovado,
          cancellationToken: ct);

        await channel.QueueBindAsync(
            queue: FilaResultados,
            exchange: Exchange,
            routingKey: PagamentoRecusado,
            cancellationToken: ct);
    }

}
