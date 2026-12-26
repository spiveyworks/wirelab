using System;
using System.Threading;

sealed partial class Wire
{
    // Both accept retries and idle scans need a fallback when a timer fails.
    // Keep the pause short so a stop is seen soon and retries cannot spin.
    internal static void TimerlessPause(TimeSpan wanted) => Thread.Sleep((int)Math.Clamp(wanted.TotalMilliseconds, 1, 10));
}
