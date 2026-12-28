using DichVu.ThongBao;
using DichVu.ThongBao.Hubs;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSignalR();
builder.Services.AddHostedService<NotificationConsumer>();
builder.Services.AddCors(o => o.AddDefaultPolicy(p =>
    p.AllowAnyHeader()
     .AllowAnyMethod()
     .SetIsOriginAllowed(_ => true)
     .AllowCredentials()));

var app = builder.Build();
app.UseCors();

app.MapGet("/", () => "Dich vu thong bao (SignalR + RabbitMQ) dang chay.");
app.MapHub<CourseRegistrationHub>("/hubs/registration");

app.Run();