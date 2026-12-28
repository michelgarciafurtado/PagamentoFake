using PagamentoFake;
using PagamentoFake.Consumers;
using PagamentoFake.Mensageria;
using PagamentoFake.Servicos;

var builder = Host.CreateApplicationBuilder(args);

builder.Services
    .AddOptions<RabbitMQConfiguracao>()
      .Bind(
          builder.Configuration.GetSection(RabbitMQConfiguracao.Secao)
          )
      .Validate(
         c => !string.IsNullOrEmpty(c.HostName), "HostName do RabbitMQ não configurado")
      .Validate(
         c => c.Port is > 0 and  <= 65535, "Porta não configurada")
       .Validate(
        c => !string.IsNullOrWhiteSpace(c.UserName),
        "Usuário do RabbitMQ não configurado.")
    .Validate(
        c => !string.IsNullOrWhiteSpace(c.Password),
        "Senha do RabbitMQ não configurada.")
    .ValidateOnStart();

builder.Services.AddSingleton<RabbitMQConexao>();

builder.Services.AddSingleton<RabbitMQTopologia>();

builder.Services.AddSingleton<ProcessadorPagamento>();

builder.Services.AddSingleton<RabbitMQPublisher>();

builder.Services.AddHostedService<PagamentoConsumer>();

var host = builder.Build();
await host.RunAsync();
