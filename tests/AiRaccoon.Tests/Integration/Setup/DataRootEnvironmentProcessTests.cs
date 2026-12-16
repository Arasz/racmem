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
        var cancellationToken = TestContext.Current.CancellationToken;
        var parent = TestData.CreateTempRoot("data-root-env");
        var root = Path.Combine(parent, "from-env");
        var startInfo = new ProcessStartInfo(RaccoonProcess.Executable)
        {
            RedirectStandardError = true,
            RedirectStandardOutput = true,
            UseShellExecute = false
        };
        foreach (var argument in new[] { "--port", FreePort(), "project", "id", "check", "0b7c2b0e-6a8e-4f7e-9d1a-2f3c4d5e6f70" })
        {
            startInfo.ArgumentList.Add(argument);
        }

        startInfo.Environment["AIRACCOON_DATA_ROOT"] = root;
        startInfo.Environment["HOME"] = parent;

        using var process = Process.Start(startInfo)!;
        try
        {
            var stderr = process.StandardError.ReadToEndAsync(cancellationToken);
            await process.WaitForExitAsync(cancellationToken).WaitAsync(TimeSpan.FromSeconds(60), cancellationToken);

            process.ExitCode.ShouldBe(ErrorCode.Bank.NoBank);
            (await stderr).ShouldContain(root);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(true);
            }

            TestData.DeleteTempRoot(parent);
        }
    }
}
