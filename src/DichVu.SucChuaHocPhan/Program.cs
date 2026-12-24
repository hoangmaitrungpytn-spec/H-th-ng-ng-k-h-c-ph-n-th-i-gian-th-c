using DichVu.SucChuaHocPhan.Services;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddGrpc();

var app = builder.Build();
app.MapGrpcService<CapacityGrpcService>();
app.MapGet("/", () => "Dich vu quan ly suc chua hoc phan (gRPC) dang chay.");

app.Run();