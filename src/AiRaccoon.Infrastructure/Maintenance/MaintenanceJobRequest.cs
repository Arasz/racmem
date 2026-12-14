namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>Runs the named maintenance job once; equal names coalesce while queued.</summary>
public sealed record MaintenanceJobRequest(string Name);
