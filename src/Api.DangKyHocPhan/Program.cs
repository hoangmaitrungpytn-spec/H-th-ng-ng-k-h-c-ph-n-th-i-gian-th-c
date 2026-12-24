using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using Shared.Contracts.Events;
using Shared.Contracts.Grpc;

var builder = WebApplication.CreateBuilder(args);

var grpcUrl = builder.Configuration["Services:CapacityGrpcUrl"] ?? "http://localhost:5001";
var rabbitHost = builder.Configuration["RabbitMQ:Host"] ?? "localhost";

builder.Services.AddGrpcClient<CourseCapacityGrpc.CourseCapacityGrpcClient>(o =>
    o.Address = new Uri(grpcUrl));

builder.Services.AddCors(o => o.AddDefaultPolicy(p =>
    p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));

var app = builder.Build();
app.UseCors();

// Lưu tạm danh sách đăng ký trong bộ nhớ (để demo nhanh)
var registrations = new List<RegistrationRecord>();

app.MapGet("/", () => "API Dang ky hoc phan dang hoat dong.");

// 1. Tra cứu danh sách lớp học phần
app.MapGet("/courses", async (CourseCapacityGrpc.CourseCapacityGrpcClient grpc) =>
{
    var res = await grpc.GetCoursesAsync(new EmptyRequest());
    return Results.Ok(res.Courses);
});

// 2. Tra cứu 1 lớp học phần theo mã
app.MapGet("/courses/{id}", async (string id, CourseCapacityGrpc.CourseCapacityGrpcClient grpc) =>
{
    var res = await grpc.GetCourseAsync(new CourseRequest { CourseId = id });
    return Results.Ok(res);
});

// 3. Đăng ký học phần
app.MapPost("/registrations", async (RegisterRequest req, CourseCapacityGrpc.CourseCapacityGrpcClient grpc) =>
{
    // Ngăn đăng ký trùng
    if (registrations.Any(r => r.StudentId == req.StudentId && r.CourseId == req.CourseId && r.Status == "Active"))
        return Results.Conflict(new { message = "Sinh viên đã đăng ký học phần này rồi." });

    // Gọi gRPC giữ chỗ
    var seat = await grpc.ReserveSeatAsync(new SeatRequest { CourseId = req.CourseId, StudentId = req.StudentId });
    if (!seat.Success)
        return Results.BadRequest(new { message = seat.Message });

    var record = new RegistrationRecord(Guid.NewGuid(), req.StudentId, req.CourseId, "Active", DateTime.UtcNow);
    registrations.Add(record);

    // Phát sự kiện qua RabbitMQ (nếu RabbitMQ đang chạy)
    await PublishEventAsync(rabbitHost, new RegistrationEvent(
        "RegistrationCreated", record.Id, record.StudentId, record.CourseId, seat.RemainingSeats, DateTime.UtcNow));

    return Results.Created($"/registrations/{record.Id}", record);
});

// 4. Hủy đăng ký học phần
app.MapDelete("/registrations/{id:guid}", async (Guid id, CourseCapacityGrpc.CourseCapacityGrpcClient grpc) =>
{
    var idx = registrations.FindIndex(r => r.Id == id && r.Status == "Active");
    if (idx == -1) return Results.NotFound(new { message = "Không tìm thấy đăng ký hợp lệ." });

    var old = registrations[idx];
    var seat = await grpc.ReleaseSeatAsync(new SeatRequest { CourseId = old.CourseId, StudentId = old.StudentId });
    registrations[idx] = old with { Status = "Cancelled" };

    await PublishEventAsync(rabbitHost, new RegistrationEvent(
        "RegistrationCancelled", old.Id, old.StudentId, old.CourseId, seat.RemainingSeats, DateTime.UtcNow));

    return Results.Ok(registrations[idx]);
});

// 5. Tra cứu học phần đã đăng ký của 1 sinh viên
app.MapGet("/students/{studentId}/registrations", (string studentId) =>
    Results.Ok(registrations.Where(r => r.StudentId == studentId)));

app.Run();

static async Task PublishEventAsync(string host, RegistrationEvent evt)
{
    var factory = new ConnectionFactory { HostName = host };
    await using var conn = await factory.CreateConnectionAsync();
    await using var channel = await conn.CreateChannelAsync();
    await channel.ExchangeDeclareAsync("registration.events", ExchangeType.Fanout, durable: true);

    var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(evt));
    await channel.BasicPublishAsync("registration.events", string.Empty, body);
}

public record RegisterRequest(string StudentId, string CourseId);
public record RegistrationRecord(Guid Id, string StudentId, string CourseId, string Status, DateTime CreatedAt);