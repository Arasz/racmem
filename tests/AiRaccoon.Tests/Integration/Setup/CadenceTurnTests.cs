using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Extraction;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Setup;
using AiRaccoon.Tests.TestHelpers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using AiRaccoon.Core.Degradation;
using AiRaccoon.Core.Memory;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Setup;

/// <summary>The production registrations turn a cadence tick into one turn on lane 2.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class CadenceTurnTests : IDisposable
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private readonly string _dataRoot = TestData.CreateTempRoot("cadence-turn");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryFact]
    public Task Sweep_ACadenceTick_RunsOneSweepTurnOnLane2() =>
        AssertOneTurnPerTickAsync<SweepRequest>("sweep.reaper",
            TimeSpan.FromHours(SweepConfigKeys.DefaultIntervalHours));

    [RetryFact]
    public Task Extraction_ACadenceTick_RunsOneExtractionTurnOnLane2() =>
        AssertOneTurnPerTickAsync<ExtractionRequest>("extraction.pass",
            TimeSpan.FromMinutes(ExtractionConfigKeys.DefaultIntervalMinutes));

    private async Task AssertOneTurnPerTickAsync<TRequest>(string operation, TimeSpan interval)
        where TRequest : notnull
    {
        var ct = TestContext.Current.CancellationToken;
        var telemetry = new TurnTelemetry(operation);
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        services.AddSingleton<TimeProvider>(_time);
        services.AddSingleton<IOperationTelemetry>(telemetry);
        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<ExecutorLanes>().Other.ShouldContain(t => t.RequestType == typeof(TRequest));
        var trigger = provider.GetServices<ICadenceTrigger>().OfType<CadenceTrigger<TRequest>>().ShouldHaveSingleItem();
        var executor = provider.GetServices<IHostedService>().OfType<Executor>().ShouldHaveSingleItem();

        await executor.StartAsync(ct);
        (await trigger.Waits.WaitAsync(1, Patience, ct)).ShouldBeTrue("the trigger must be waiting for its first tick");
        telemetry.Turns.Count.ShouldBe(0, "nothing runs at startup");
        _time.Advance(interval);

        (await telemetry.Turns.WaitAsync(1, Patience, ct)).ShouldBeTrue("one tick runs one turn");
        (await trigger.Waits.WaitAsync(2, Patience, ct)).ShouldBeTrue();
        await executor.StopAsync(ct).WaitAsync(Patience, ct);
        telemetry.Turns.Count.ShouldBe(1);
    }
}
