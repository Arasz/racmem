namespace AiRaccoon.Setup.Cli;

/// <summary>
///     The data root: <c>--data-root</c>, then <c>AIRACCOON_DATA_ROOT</c>, then
///     <see cref="DefaultOptions.DataRoot" />. A blank value counts as not given; a leading <c>~</c>
///     expands to <paramref name="home" />.
/// </summary>
internal static class DataRootSetting
{
    public const string EnvironmentVariable = "AIRACCOON_DATA_ROOT";

    public static string Resolve(string? option, string? environment, string home)
    {
        var path = !string.IsNullOrWhiteSpace(option) ? option
            : !string.IsNullOrWhiteSpace(environment) ? environment
            : DefaultOptions.DataRoot;
        return path == "~" ? home : path.StartsWith("~/", StringComparison.Ordinal) ? Path.Combine(home, path[2..]) : path;
    }
}
