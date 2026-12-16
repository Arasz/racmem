using AiRaccoon.Setup;
using AiRaccoon.Setup.Cli;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Setup;

/// <summary>
///     Data root precedence: <c>--data-root</c>, then <c>AIRACCOON_DATA_ROOT</c>, then the default.
///     The environment is injected so no test mutates the process environment.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public class CliArgsDataRootTests
{
    private static string DataRootFor(string? environment, params string[] args)
    {
        CliArgs.TryParse(args, out var parsed, name => name == "AIRACCOON_DATA_ROOT" ? environment : null)
            .ShouldBeTrue();
        return parsed!.Options.DataRoot;
    }

    [Fact]
    public void FlagBeatsEnvironment() => DataRootFor("/from-env", "--data-root", "/from-flag").ShouldBe("/from-flag");

    [Fact]
    public void EnvironmentBeatsDefault() => DataRootFor("/from-env").ShouldBe("/from-env");

    [Fact]
    public void EnvironmentAppliesToAVerb() => DataRootFor("/from-env", "serve").ShouldBe("/from-env");

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void MissingOrBlankEnvironmentFallsBackToDefault(string? environment) =>
        DataRootFor(environment).ShouldBe(DefaultOptions.DataRoot);

    [Fact]
    public void BlankFlagFallsThroughToEnvironment() => DataRootFor("/from-env", "--data-root", "").ShouldBe("/from-env");

    private static readonly string Home = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);

    [Fact]
    public void TildeInEnvironmentValueExpands() => DataRootFor("~/bank").ShouldBe(Path.Combine(Home, "bank"));

    [Fact]
    public void TildeInFlagValueExpands() => DataRootFor(null, "--data-root", "~/x").ShouldBe(Path.Combine(Home, "x"));

    [Fact]
    public void BareTildeExpandsToHome() => DataRootFor("~").ShouldBe(Home);
}
