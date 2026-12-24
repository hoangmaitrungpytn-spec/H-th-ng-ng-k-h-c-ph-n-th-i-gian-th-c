namespace Shared.Contracts.Events;

public record RegistrationEvent(
    string EventType, // "RegistrationCreated" | "RegistrationCancelled"
    Guid RegistrationId,
    string StudentId,
    string CourseId,
    int RemainingSeats,
    DateTime Timestamp
);