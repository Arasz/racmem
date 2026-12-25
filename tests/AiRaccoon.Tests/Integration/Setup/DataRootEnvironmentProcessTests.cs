using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using AiRaccoon.Tests.TestHelpers;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Setup;

/// <summary>
///     The built binary reads <c>AIRACCOON_DATA_ROOT</c> from its process environment. The variable is
///     set on the child only; HOME is sandboxed so a regression cannot reach the developer's bank.
///     Skipped on Windows, where the profile cannot be sandboxed this way.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Slow)]
public sealed class DataRootEnvironmentProcessTests
{
    private static string FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port.ToString(CultureInfo.InvariantCulture);
    }

    [RetryFact]
    public async Task VerbWithoutTheFlag_LooksForTheBankAtTheEnvironmentRoot()
    {
        Assert.SkipWhen(OperatingSystem.IsWindows(),
            "Windows resolves the user profile without USERPROFILE, so the default bank cannot be sandboxed");
        var parent = TestData.CreateTempRoot("data-root-env");
        var root = Path.Combine(parent, "from-env");
        try
        {
            var (exit, _, stderr) = await RunAsync(parent, root, "project", "id", "check", "0b7c2b0e-6a8e-4f7e-9d1a-2f3c4d5e6f70");

            exit.ShouldBe(ErrorCode.Bank.NoBank, stderr);
            stderr.ShouldContain(root);
        }
        finally
        {
            TestData.DeleteTempRoot(parent);
        }
    }

    [RetryTheory]
    [InlineData("list")]
    [InlineData("unset")]
    public async Task EncryptionVerbAtAnEmptyRoot_RefusesAndCreatesNothing(string verb)
    {
        Assert.SkipWhen(OperatingSystem.IsWindows(),
            "Windows resolves the user profile without USERPROFILE, so the default bank cannot be sandboxed");
        var parent = TestData.CreateTempRoot("data-root-env");
        var root = Path.Combine(parent, "typo");
        Directory.CreateDirectory(root);
        try
        {
            var (exit, _, stderr) = await RunAsync(parent, root, "encryption", verb);

            exit.ShouldBe(ErrorCode.Bank.NoBank, stderr);
            Directory.EnumerateFileSystemEntries(root).ShouldBeEmpty();
        }
        finally
        {
            TestData.DeleteTempRoot(parent);
        }
    }

    [RetryFact]
    public async Task EncryptionListAtARootWithOnlyASidecar_StillReportsTheSource()
    {
        Assert.SkipWhen(OperatingSystem.IsWindows(),
            "Windows resolves the user profile without USERPROFILE, so the default bank cannot be sandboxed");
        var parent = TestData.CreateTempRoot("data-root-env");
        var root = Path.Combine(parent, "bootstrapped");
        Directory.CreateDirectory(root);
        try
        {
            await File.WriteAllTextAsync(Path.Combine(root, "memory.db.source"), """{"source":"env"}""",
                TestContext.Current.CancellationToken);

            var (exit, stdout, stderr) = await RunAsync(parent, root, "encryption", "list");

            exit.ShouldBe(0, stderr);
            stdout.ShouldContain("source: env");
        }
        finally
        {
            TestData.DeleteTempRoot(parent);
        }
    }

    private static async Task<(int Exit, string Stdout, string Stderr)> RunAsync(string home, string dataRoot, params string[] verb)
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var startInfo = new ProcessStartInfo(RaccoonProcess.Executable)
        {
            RedirectStandardError = true,
            RedirectStandardOutput = true,
            UseShellExecute = false
        };
        foreach (var argument in (string[])["--port", FreePort(), .. verb])
        {
            startInfo.ArgumentList.Add(argument);
        }

        startInfo.Environment["AIRACCOON_DATA_ROOT"] = dataRoot;
        startInfo.Environment["HOME"] = home;

        using var process = Process.Start(startInfo)!;
        try
        {
            var stdout = process.StandardOutput.ReadToEndAsync(cancellationToken);
            var stderr = process.StandardError.ReadToEndAsync(cancellationToken);
            await process.WaitForExitAsync(cancellationToken).WaitAsync(TimeSpan.FromSeconds(60), cancellationToken);
            return (process.ExitCode, await stdout, await stderr);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(true);
            }
        }
    }
}
