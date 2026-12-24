using Grpc.Core;
using Shared.Contracts.Grpc;

namespace DichVu.SucChuaHocPhan.Services;

public class CapacityGrpcService : CourseCapacityGrpc.CourseCapacityGrpcBase
{
    private static readonly SemaphoreSlim _lock = new(1, 1);

    // Dữ liệu lớp học phần mẫu (có thể mở rộng sang SQLite/PostgreSQL sau)
    private static readonly Dictionary<string, (string Name, int Cap, int Enrolled)> _courses = new()
    {
        ["INT101"] = ("Phát triển ứng dụng phân tán", 2, 0),
        ["INT102"] = ("Lập trình Web nâng cao", 30, 12),
        ["INT103"] = ("Cơ sở dữ liệu phân tán", 25, 25) // Lớp đã đủ chỗ để test
    };

    public override Task<CourseListReply> GetCourses(EmptyRequest request, ServerCallContext context)
    {
        var reply = new CourseListReply();
        foreach (var (id, c) in _courses)
        {
            reply.Courses.Add(new CourseReply
            {
                Id = id,
                Name = c.Name,
                Capacity = c.Cap,
                EnrolledCount = c.Enrolled,
                RemainingSeats = c.Cap - c.Enrolled
            });
        }
        return Task.FromResult(reply);
    }

    public override Task<CourseReply> GetCourse(CourseRequest request, ServerCallContext context)
    {
        if (!_courses.TryGetValue(request.CourseId, out var c))
            throw new RpcException(new Status(StatusCode.NotFound, "Không tìm thấy học phần"));

        return Task.FromResult(new CourseReply
        {
            Id = request.CourseId,
            Name = c.Name,
            Capacity = c.Cap,
            EnrolledCount = c.Enrolled,
            RemainingSeats = c.Cap - c.Enrolled
        });
    }

    public override async Task<SeatReply> ReserveSeat(SeatRequest request, ServerCallContext context)
    {
        await _lock.WaitAsync();
        try
        {
            if (!_courses.TryGetValue(request.CourseId, out var c))
                return new SeatReply { Success = false, Message = "Học phần không tồn tại" };

            if (c.Enrolled >= c.Cap)
                return new SeatReply { Success = false, Message = "Lớp đã đủ chỗ", RemainingSeats = 0 };

            c.Enrolled++;
            _courses[request.CourseId] = c;
            return new SeatReply
            {
                Success = true,
                Message = "Giữ chỗ thành công",
                RemainingSeats = c.Cap - c.Enrolled
            };
        }
        finally
        {
            _lock.Release();
        }
    }

    public override async Task<SeatReply> ReleaseSeat(SeatRequest request, ServerCallContext context)
    {
        await _lock.WaitAsync();
        try
        {
            if (!_courses.TryGetValue(request.CourseId, out var c))
                return new SeatReply { Success = false, Message = "Học phần không tồn tại" };

            if (c.Enrolled > 0) c.Enrolled--;
            _courses[request.CourseId] = c;
            return new SeatReply
            {
                Success = true,
                Message = "Đã trả chỗ",
                RemainingSeats = c.Cap - c.Enrolled
            };
        }
        finally
        {
            _lock.Release();
        }
    }
}