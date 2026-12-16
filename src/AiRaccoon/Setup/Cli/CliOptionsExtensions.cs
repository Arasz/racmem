using AiRaccoon.Hosting.Common;
using AiRaccoon.Infrastructure.Options;

namespace AiRaccoon.Setup.Cli;

public static class CliOptionsExtensions
{
    extension(RootCliOptions options)
    {
        public ServerConfig ToServerConfig()
        {
            var infrastructureOptions = new InfrastructureOptions
            {
                DataRoot = options.DataRoot,
                Scope = options.InstallScope,
                Quiet = options.Quiet,
                LogLevel = options.LogLevel
            };

            return new ServerConfig(options.Port, options.Transport, infrastructureOptions);
        }
    }
}
