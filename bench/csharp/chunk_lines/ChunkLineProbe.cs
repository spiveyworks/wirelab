using System.Diagnostics;
using System.Text;
using Http11;

// Construct the request and expected trailer outside the measurement.
// Keep the decoded payload and response identical for all workloads.
sealed class ChunkLineProbe(byte[] input, string trailer) : ProbeStream
{
    const int Batch = 64;
    static readonly byte[] Payload = Enumerable.Range(0, 128).Select(i => (byte)i).ToArray();
    int offset, replies;
    bool dispatched;

    static byte[] Request(int chunks, string trailer)
    {
        const string start = "POST / HTTP/1.1\r\nHost: example.org\r\n";
        if (chunks == 0)
            return [.. Encoding.ASCII.GetBytes($"{start}Content-Length: {Payload.Length}\r\n\r\n"), .. Payload];

        var wire = new List<byte>(Encoding.ASCII.GetBytes(start + "Transfer-Encoding: chunked\r\n\r\n"));
        int size = Payload.Length / chunks;
        byte[] line = Encoding.ASCII.GetBytes($"{size:x}\r\n");
        for (int i = 0; i < chunks; i++)
        {
            wire.AddRange(line);
            wire.AddRange(Payload.AsSpan(i * size, size));
            wire.AddRange("\r\n"u8);
        }
        wire.AddRange("0\r\n"u8);
        if (trailer.Length != 0)
            wire.AddRange(Encoding.ASCII.GetBytes($"X-End: {trailer}\r\n"));
        wire.AddRange("\r\n"u8);
        return wire.ToArray();
    }

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        if (offset == input.Length || replies == Batch) throw new InvalidDataException("Unexpected read");
        int n = Math.Min(buffer.Length, input.Length - offset);
        input.AsSpan(offset, n).CopyTo(buffer.Span);
        offset += n;
        return new(n);
    }

    ValueTask<HttpResponse> Handle(HttpRequest request, CancellationToken token)
    {
        if (dispatched || offset != input.Length || request.Method != "POST" || request.Target != "/" ||
            !request.Body.Span.SequenceEqual(Payload))
            throw new InvalidDataException("Unexpected request");
        if (trailer.Length == 0 ? request.Trailers.Count != 0 :
            request.Trailers.Count != 1 || request.Trailers[0] != new HttpField("x-end", trailer))
            throw new InvalidDataException("Unexpected trailers");
        dispatched = true;
        return new(new HttpResponse(200));
    }

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        if (!dispatched || !ResponseFields(buffer.Span, replies + 1 == Batch)
                .SequenceEqual("\r\nContent-Length: 0\r\n\r\n"u8))
            throw new InvalidDataException("Unexpected response");
        dispatched = false;
        offset = 0;
        replies++;
        return ValueTask.CompletedTask;
    }

    public static void Run()
    {
        using var process = Process.GetCurrentProcess();
        var options = new ServerOptions { MaxRequests = Batch, MaxBodyBytes = Payload.Length };
        Console.WriteLine("chunks,trailer_bytes,wire_bytes,requests,managed_bytes,cpu_ticks,wall_ticks");
        foreach (var (chunks, trailerBytes, rounds) in new[] {
            (0, 0, 2048), (1, 0, 2048), (128, 0, 256), (1, 16, 2048), (1, 4096, 512) })
        {
            string trailer = new('x', trailerBytes);
            byte[] input = Request(chunks, trailer);
            using var peer = new ChunkLineProbe(input, trailer);
            RequestHandler handler = peer.Handle;
            void Repeat(int connections)
            {
                for (int i = 0; i < connections; i++)
                {
                    peer.replies = 0;
                    Task task = HttpServer.ServeConnectionAsync(peer, options, handler);
                    if (!task.IsCompleted) throw new InvalidOperationException("Expected inline completion");
                    task.GetAwaiter().GetResult();
                    if (peer.replies != Batch || peer.offset != 0 || peer.dispatched)
                        throw new InvalidDataException("Incomplete batch");
                }
            }

            Repeat(16);
            var cpu = process.TotalProcessorTime;
            long start = Stopwatch.GetTimestamp();
            long before = GC.GetAllocatedBytesForCurrentThread();
            Repeat(rounds);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            var wall = Stopwatch.GetElapsedTime(start);
            cpu = process.TotalProcessorTime - cpu;
            Console.WriteLine($"{chunks},{trailerBytes},{input.Length},{Batch * rounds},{allocated},{cpu.Ticks},{wall.Ticks}");
        }
    }
}
