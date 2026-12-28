using Microsoft.AspNetCore.SignalR;

namespace DichVu.ThongBao.Hubs;

public class CourseRegistrationHub : Hub
{
    public async Task JoinCourseGroup(string courseId)
    {
        await Groups.AddToGroupAsync(Context.ConnectionId, courseId);
    }

    public async Task LeaveCourseGroup(string courseId)
    {
        await Groups.RemoveFromGroupAsync(Context.ConnectionId, courseId);
    }
}