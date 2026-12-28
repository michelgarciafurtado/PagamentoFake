using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Contratos;

public sealed record PagamentosSolicitado
(
    Guid EventoId,
    Guid DoacaoId,
    Guid DoadorId,
    Guid CampanhaId,
    decimal Valor,
    DateTimeOffset DataSolicitacao
);
