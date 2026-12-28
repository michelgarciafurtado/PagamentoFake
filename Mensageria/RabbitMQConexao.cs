using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Mensageria;

public sealed class RabbitMQConexao : IAsyncDisposable
{
    private readonly ConnectionFactory _factory;

    private readonly SemaphoreSlim _semaphore = new(1, 1);

    private IConnection? _connection;

    public RabbitMQConexao(IOptions<RabbitMQConfiguracao> options)
    {
        var configuracao = options.Value;

        _factory = new ConnectionFactory
        {
            HostName = configuracao.HostName,
            Port = configuracao.Port,
            UserName = configuracao.UserName,
            Password = configuracao.Password,
            VirtualHost = configuracao.VirtualHost,

            ClientProvidedName = "PagamentoFake",

            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,

            NetworkRecoveryInterval =
                TimeSpan.FromSeconds(5),

            RequestedHeartbeat =
                TimeSpan.FromSeconds(60)
        };
    }

    public async Task<IConnection> ObterConexaoAsync(
        CancellationToken ct = default)
    {
        await _semaphore.WaitAsync(ct);

        try
        {
            if (_connection is not null)
                return _connection;

            _connection = await _factory
                .CreateConnectionAsync(ct);

            return _connection;
        }
        finally
        {
            _semaphore.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (_connection is not null)
                await _connection.DisposeAsync();
        }
        finally
        {
            _semaphore.Dispose();
        }
    }
}
