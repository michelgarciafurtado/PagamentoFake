using PagamentoFake.Contratos;
using PagamentoFake.Mensageria;
using System.Text.Json;

namespace PagamentoFake
{
    public class Worker(RabbitMQConexao conexao,
                        RabbitMQTopologia topologia,
                         RabbitMQPublisher publisher,
                        ILogger<Worker> logger) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            logger.LogInformation("Microsserviço PagamentoFake iniciado.");

            var connection = await conexao.ObterConexaoAsync(stoppingToken);

            logger.LogInformation("Conexao com RabbitMQ estabelecida. IsOpen: {IsOpen}", connection.IsOpen);

            await topologia.ConfigurarAsync(stoppingToken);

            logger.LogInformation("Conexão com RabbitMQ configurada com sucesso");


            var aprovado = new PagamentoAprovado(
            EventoId: Guid.NewGuid(),
            DoacaoId: Guid.NewGuid(),
            PagamentoId: Guid.NewGuid(),
            Valor: 150.00m,
            DataProcessamento: DateTimeOffset.UtcNow
        );

            await publisher.PublicarAsync(
                aprovado,
                RabbitMQTopologia.PagamentoAprovado,
                aprovado.EventoId,
                stoppingToken);

            var recusado = new PagamentoRecusado(
                EventoId: Guid.NewGuid(),
                DoacaoId: Guid.NewGuid(),
                Motivo: "Pagamento recusado em teste.",
                DataProcessamento: DateTimeOffset.UtcNow
            );

            await publisher.PublicarAsync(
                recusado,
                RabbitMQTopologia.PagamentoRecusado,
                recusado.EventoId,
                stoppingToken);

            logger.LogInformation(
                "Teste de publicação concluído com sucesso.");

            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
    }
}
