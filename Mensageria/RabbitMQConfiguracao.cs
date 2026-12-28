using System;
using System.Collections.Generic;
using System.Text;

namespace PagamentoFake.Mensageria;

public sealed class RabbitMQConfiguracao
{
    public const string Secao = "RabbitMQ";

    public string HostName { get; set; } = "localhost";

    public int Port { get; set; } = 5672;

    public string UserName { get; set; } = string.Empty;

    public string Password { get; set; } = string.Empty;

    public string VirtualHost { get; set; } = "/";
}
