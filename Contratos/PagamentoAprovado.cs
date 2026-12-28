using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Contratos;

public sealed record PagamentoAprovado(
    Guid EventoId,
    Guid DoacaoId,
    Guid PagamentoId,
    decimal Valor,
    DateTimeOffset DataProcessamento
);
