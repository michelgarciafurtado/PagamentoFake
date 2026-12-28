using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Contratos;

public sealed record PagamentoRecusado(
    Guid EventoId,
    Guid DoacaoId,
    string Motivo,
    DateTimeOffset DataProcessamento
);
