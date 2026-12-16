namespace AiRaccoon.Setup.Cli;

/// <summary>
///     Resolves the data root: <c>--data-root</c>, then <c>AIRACCOON_DATA_ROOT</c>, then
///     <see cref="DefaultOptions.DataRoot" />. A blank value counts as not given.
/// </summary>
internal static class DataRootSetting
{
    public const string EnvironmentVariable = "AIRACCOON_DATA_ROOT";

    public static string Resolve(string? option, string? environment) =>
        !string.IsNullOrWhiteSpace(option) ? option
        : !string.IsNullOrWhiteSpace(environment) ? environment
        : DefaultOptions.DataRoot;
}
