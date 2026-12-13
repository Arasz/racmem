using System.Diagnostics;
using System.Runtime.InteropServices;

namespace AiRaccoon.Infrastructure.Metrics;

/// <summary>Windows process I/O totals, including reads the file cache served; null on other systems.</summary>
public sealed class ProcessIoCounters : IProcessIoCounters
{
    public ProcessIo? Read()
    {
        if (!OperatingSystem.IsWindows())
        {
            return null;
        }

        using var process = Process.GetCurrentProcess();
        return GetProcessIoCounters(process.SafeHandle, out var c)
            ? new ProcessIo(c.ReadOperationCount, c.ReadTransferCount, c.WriteOperationCount, c.WriteTransferCount)
            : null;
    }

    [DllImport("kernel32.dll", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
    private static extern bool GetProcessIoCounters(SafeHandle process, out IoCounters counters);

    [StructLayout(LayoutKind.Sequential)]
    private struct IoCounters
    {
        public ulong ReadOperationCount;
        public ulong WriteOperationCount;
        public ulong OtherOperationCount;
        public ulong ReadTransferCount;
        public ulong WriteTransferCount;
        public ulong OtherTransferCount;
    }
}
