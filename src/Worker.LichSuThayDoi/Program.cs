using Worker.LichSuThayDoi;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<Worker.LichSuThayDoi.Worker>();

var host = builder.Build();
host.Run();