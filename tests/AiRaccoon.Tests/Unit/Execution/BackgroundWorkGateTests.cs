using System.Text.RegularExpressions;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

/// <summary>Background work goes through the executor, so a new loop, timer or task in `src` needs an entry here.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed partial class BackgroundWorkGateTests
{
    // Runners that move onto the executor in later slices are listed with the ones that stay.
    private static readonly string[] Approved =
    [
        // Stays: the model's own load and inference threads.
        "AiRaccoon.Infrastructure/Embedding/NeuralEngine/NeuralEngineEmbeddingGenerator.cs: Task.Factory.StartNew( x1",
        "AiRaccoon.Infrastructure/Embedding/NeuralEngine/NeuralEngineEmbeddingGenerator.cs: Task.Run( x2",
        "AiRaccoon.Infrastructure/Embedding/OnnxEmbeddingGenerator.cs: Task.Run( x1",
        "AiRaccoon.Infrastructure/Embedding/SingleThreadExecutor.cs: new Thread( x1",
        // Stays: runs once at startup.
        "AiRaccoon.Infrastructure/Maintenance/ProjectIdAliasCacheHostedService.cs: IHostedService x1",
        // Stays: a trigger's own debounce timer.
        "AiRaccoon.Infrastructure/Watch/WatchEventSource.cs: CreateTimer( x1",
        // Stays: the executor, its triggers and its host registration.
        "AiRaccoon.Infrastructure/Execution/CadenceTrigger.cs: new PeriodicTimer( x1",
        "AiRaccoon.Infrastructure/Execution/Executor.cs: : BackgroundService x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<Executor> x1",
        // Stays: watchdogs and polls in the hosting processes.
        "AiRaccoon/Hosting/Common/OwnerOnlySecretFile.cs: new PeriodicTimer( x1",
        "AiRaccoon/Hosting/Node/ServerRestart.cs: new PeriodicTimer( x1",
        "AiRaccoon/Hosting/Proxy/BackendLauncher.cs: new PeriodicTimer( x1",
        "AiRaccoon/Hosting/Watchdog/IdleWatchdog.cs: : BackgroundService x1",
        "AiRaccoon/Hosting/Watchdog/IdleWatchdog.cs: new PeriodicTimer( x1",
        "AiRaccoon/Hosting/Watchdog/InstallWatchdog.cs: : BackgroundService x1",
        "AiRaccoon/Hosting/Watchdog/InstallWatchdog.cs: new PeriodicTimer( x1",
        // To move onto the executor.
        "AiRaccoon.Infrastructure/Logging/LogFlusher.cs: : BackgroundService x1",
        "AiRaccoon.Infrastructure/Logging/LogFlusher.cs: new PeriodicTimer( x1",
        "AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs: : BackgroundService x1",
        "AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs: new PeriodicTimer( x1",
        "AiRaccoon.Infrastructure/Metrics/MetricsFlusher.cs: : BackgroundService x1",
        "AiRaccoon.Infrastructure/Metrics/MetricsFlusher.cs: new PeriodicTimer( x1",
        "AiRaccoon.Infrastructure/Scheduling/BackgroundScheduler.cs: : BackgroundService x1",
        "AiRaccoon.Infrastructure/Watch/WatchHostedService.cs: : BackgroundService x1",
        "AiRaccoon.Infrastructure/Watch/WatchScanGuard.cs: Task.Run( x1",
        "AiRaccoon.Infrastructure/Watch/WatchScheduler.cs: Task.Run( x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<BackgroundScheduler> x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<BankMaintenanceHostedService> x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<LogFlusher> x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<MetricsFlusher> x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<ProjectIdAliasCacheHostedService> x1",
        "AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<WatchHostedService> x1"
    ];

    [Fact]
    public void Src_StartsBackgroundWorkOnlyWhereApproved()
    {
        var src = Path.Combine(Path.GetDirectoryName(TestData.RepoFile("AiRaccoon.slnx"))!, "src");

        var found = Directory.EnumerateFiles(src, "*.cs", SearchOption.AllDirectories)
            .Select(file => (Path: Path.GetRelativePath(src, file).Replace('\\', '/'), File: file))
            .Where(f => !f.Path.Split('/').Any(part => part is "bin" or "obj"))
            .SelectMany(f => Starter().Matches(File.ReadAllText(f.File)).Select(m => $"{f.Path}: {m.Value}"))
            .GroupBy(entry => entry)
            .Select(group => $"{group.Key} x{group.Count()}")
            .ToList();

        found.Except(Approved).ShouldBeEmpty(
            "background work goes through the executor (ADR-0174); send a request instead of starting a loop, timer or task");
        Approved.Except(found).ShouldBeEmpty("remove approvals that no longer match anything");
    }

    [GeneratedRegex(@"AddHostedService<\w+>|: BackgroundService|\bIHostedService\b|\bIHostedLifecycleService\b|new PeriodicTimer\(|\bCreateTimer\(|new (?:System\.Threading\.)?Timer\(|\bTask\.Run\(|\bTask\.Factory\.StartNew\(|new Thread\(|\bQueueUserWorkItem\b")]
    private static partial Regex Starter();
}
