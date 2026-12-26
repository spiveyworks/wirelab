using System.Diagnostics;
using Http11;

if (args is ["--chunk-lines"])
{
    ChunkLineProbe.Run();
    return;
}

if (args is ["--upload-reads"])
{
    UploadReadProbe.Run();
    return;
}

if (args is ["--suspended-reads"])
{
    SuspendedReadProbe.Run();
    return;
}

if (args is ["--suspended-trailers"])
{
    SuspendedReadProbe.Run(trailers: true);
    return;
}

if (args is ["--forward", var engine, var peerPort, var warmup, var requests])
{
    await ForwardProbe.Run(engine, int.Parse(peerPort), int.Parse(warmup), int.Parse(requests));
    return;
}

if (args is ["--request-bodies"])
{
    RequestProbe.Run();
    return;
}

if (args is ["--uploads", var port])
{
    await PoolProbe.Run(int.Parse(port));
    return;
}

if (args is ["--sources"])
{
    await SourceProbe.Run();
    return;
}

if (args is ["--downloads"])
{
    await DownloadProbe.Run();
    return;
}

if (args is ["--bodies"])
{
    BodyProbe.Run();
    return;
}

// Exercise the public connection API. All reads, handler calls and writes
// complete inline, so thread-local allocation counters span the whole run.
const int batch = ScanInput.Batch;
var options = new ServerOptions { MaxRequests = batch };
bool scans = args is ["--scans", _];
int rounds = scans ? int.Parse(args[1]) : args.Length == 0 ? 128 : int.Parse(args.Single());
ArgumentOutOfRangeException.ThrowIfNegativeOrZero(rounds);
using var process = Process.GetCurrentProcess();
Console.WriteLine("workload,requests,read_bytes,write_bytes,receive_alloc,handler_alloc,send_alloc,other_alloc,total_alloc,cpu_ticks,wall_ticks,writes");
foreach (var input in ScanInput.Cases(scans))
{
    using var stream = input.Create(measurePhases: true);
    RequestHandler handler = stream.Handle;
    void Run(int connections)
    {
        for (int i = 0; i < connections; i++) stream.Run(options, handler);
    }

    Run(32);
    stream.ResetCounters();
    var cpu = process.TotalProcessorTime;
    long start = Stopwatch.GetTimestamp();
    long before = GC.GetAllocatedBytesForCurrentThread();
    Run(rounds);
    long total = GC.GetAllocatedBytesForCurrentThread() - before;
    var elapsed = Stopwatch.GetElapsedTime(start);
    cpu = process.TotalProcessorTime - cpu;
    long other = total - stream.Receive - stream.Handler - stream.Send;
    if (other < 0) throw new InvalidOperationException("Overlapping measurement windows");
    Console.WriteLine($"{input.Name},{batch * rounds},{stream.ReadBytes},{stream.WrittenBytes},{stream.Receive},{stream.Handler},{stream.Send},{other},{total},{cpu.Ticks},{elapsed.Ticks},{stream.Writes}");
}
