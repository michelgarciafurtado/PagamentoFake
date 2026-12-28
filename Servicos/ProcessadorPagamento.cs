using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Servicos;

public sealed class ProcessadorPagamento
{
    private const int PercentualAprovacao = 80;

    private static readonly TimeSpan TempoProcessamento = TimeSpan.FromSeconds(2);

    public async Task<bool> ProcessarAsync(decimal Valor, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        if (Valor <= 0)
            return false;

        await Task.Delay(TempoProcessamento, ct);

        return Random.Shared.Next(100) < PercentualAprovacao;
    }
}
