namespace Notifications.Api;

/// <summary>
/// Assembly marker used by WebApplicationFactory in integration tests.
/// Avoids the naming conflict that arises when both Notifications.Api
/// and Notifications.Worker expose a top-level Program class.
/// </summary>
public sealed class ApiMarker { }
