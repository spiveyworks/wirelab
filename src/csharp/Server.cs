using System;
using System.Buffers;
using System.Buffers.Text;
using Http11;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

sealed partial class Wire
{
    internal static async Task Listen(ServerOptions settings, Func<ServerApplication> createApplication, CancellationToken stop, Socket? borrowed = null)
    {
        using var owner = borrowed is null ? new TcpListener(settings.Address, settings.Port) : null;
        owner?.Start(settings.Backlog);
        var listener = borrowed ?? owner!.Server;
        await RunSlots(listener, settings, createApplication, stop, stop, default);
        stop.ThrowIfCancellationRequested();
    }

    internal static async Task<ShutdownResult> ListenGracefully(ServerOptions settings,
        Func<ServerApplication> createApplication, CancellationToken stopping, Socket? borrowed = null)
    {
        if (stopping.IsCancellationRequested) return ShutdownResult.Drained;
        using var owner = borrowed is null ? new TcpListener(settings.Address, settings.Port) : null;
        owner?.Start(settings.Backlog);
        var listener = borrowed ?? owner!.Server;
        using var deadline = new CancellationTokenSource(Timeout.InfiniteTimeSpan, settings.TimeProvider);
        using var draining = new CancellationTokenSource();
        await using var stop = stopping.Register(() =>
        {
            // Cancel pending accepts in either mode. Only the listener we
            // bound may discard its backlog. A host-owned queue belongs to
            // the next generation (spec/ACTIVATION.md).
            deadline.CancelAfter(settings.ShutdownTimeout);
            draining.Cancel();
            owner?.Stop();
        });
        await RunSlots(listener, settings, createApplication, draining.Token, deadline.Token, draining.Token);
        return deadline.IsCancellationRequested ? ShutdownResult.TimedOut : ShutdownResult.Drained;
    }

    static async Task RunSlots(Socket listener, ServerOptions settings, Func<ServerApplication> createApplication,
        CancellationToken accepting, CancellationToken abort, CancellationToken draining)
    {
        var idle = new IdleSlots(listener, settings.MaxConnections, accepting, settings.TimeProvider);
        var addresses = settings.MaxConnectionsPerAddress == 0 ? null :
            new AddressLimit(settings.MaxConnections, settings.MaxConnectionsPerAddress);
        // A borrowed backlog belongs to the next listener if setup fails (#233,
        // spec/SHUTDOWN.md). Keep even a synchronously completing AcceptAsync
        // behind one decision, and run no handler on the launcher's call stack.
        var ready = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        // RFC 9112 §9.3.2 orders one connection. Each slot awaits its own
        // socket so a slow peer holds no lock or thread while waiting for I/O.
        async Task ConnectionSlot(int index)
        {
            var slot = idle.Add(index);
            if (!await ready.Task) return;
            while (!accepting.IsCancellationRequested)
            {
                Socket accepted;
                try { accepted = await listener.AcceptAsync(accepting); }
                catch (Exception ex) when (accepting.IsCancellationRequested &&
                    ex is OperationCanceledException or SocketException or InvalidOperationException)
                {
                    return;
                }
                catch (Exception ex) when (ex is SocketException or OutOfMemoryException)
                {
                    try { await Task.Delay(settings.AcceptRetryDelay, settings.TimeProvider, accepting); }
                    catch (OperationCanceledException) when (accepting.IsCancellationRequested) { return; }
                    catch (Exception)
                    {
                        // The host's clock gave no timer. An error that escaped
                        // here would end the slot for good (#240). Pause without
                        // one. The yield lets other work have this thread first.
                        await Task.Yield();
                        TimerlessPause(settings.AcceptRetryDelay);
                    }
                    continue;
                }
                // An error that escaped here would end the slot, not only the
                // connection, and nobody would hear of it before shutdown.
                try { await Serve(accepted); }
                catch (Exception ex)
                {
                    try { settings.ConnectionError?.Invoke(ex); }
                    catch (Exception) { }
                }
                finally
                {
                    // Only admitted peers installed a slot. Serve has already
                    // disposed the socket, even on cancellation or failure.
                    if (slot.Peer is not null)
                    {
                        idle.Release(slot);
                        addresses?.Release(index);
                    }
                }
            }

            async Task Serve(Socket accepted)
            {
                using var socket = accepted;
                try
                {
                    if (addresses is not null && !addresses.TryTake(index, socket.RemoteEndPoint))
                    {
                        // Like nginx limit_conn, default to 503 (RFC 9110 §15.6.4).
                        // Count TCP peers before headers. Make a single best-effort
                        // write without waiting for input or a slow reader (#112).
                        socket.Blocking = false;
                        socket.Send("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"u8,
                            SocketFlags.None, out _);
                        return;
                    }
                    idle.Take(slot, accepted);
                    // An inherited listener may be nonblocking. NetworkStream
                    // requires a blocking socket. Change only the accepted peer.
                    if (!socket.Blocking) socket.Blocking = true;
                    socket.NoDelay = true;
                    using var stream = new NetworkStream(socket, ownsSocket: false);
                    await RunAsync(stream, settings, createApplication, abort, draining, slot);
                    // RFC 9112 section 9.6. Never parse late bytes as another request.
                    socket.Shutdown(SocketShutdown.Send);
                    // A linked source would time its delay by the system clock.
                    using var closing = new CancellationTokenSource(Timeout.InfiniteTimeSpan, settings.TimeProvider);
                    using var aborted = abort.UnsafeRegister(
                        static state => ((CancellationTokenSource)state!).Cancel(), closing);
                    closing.CancelAfter(settings.DrainTimeout);
                    byte[] discard = ArrayPool<byte>.Shared.Rent(Limits.ReadBufferBytes);
                    try
                    {
                        var window = discard.AsMemory(0, Limits.ReadBufferBytes);
                        // Time is the only bound. Stopping after a byte count resets a
                        // client that is still sending, which can destroy the reply.
                        do closing.Token.ThrowIfCancellationRequested();
                        while (await socket.ReceiveAsync(window, SocketFlags.None, closing.Token) != 0);
                    }
                    finally { ArrayPool<byte>.Shared.Return(discard, clearArray: true); }
                }
                catch (Exception ex) when (ex is SocketException or IOException or OperationCanceledException) { }
            }
        }
        var slots = new Task[settings.MaxConnections];
        int launched = 0;
        Task pool;
        try
        {
            for (int i = 0; i < slots.Length; i++)
            {
                slots[i] = ConnectionSlot(i);
                // Setup runs synchronously to the gate. A completed task
                // here carries a setup error, even if invocation succeeded.
                if (slots[i].IsCompleted) await slots[i];
                launched++;
            }
            pool = Task.WhenAll(slots);
        }
        catch
        {
            ready.SetResult(false);
            for (int i = 0; i < launched; i++) await slots[i];
            throw;
        }
        ready.SetResult(true);
        await pool;
    }

    // RFC 9110 §5.6.2. Both wire bytes and application text must use tchar.
    const string AlphaNumeric = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    const string TokenPunctuation = "!#$%&'*+-.^_`|~";
    const string TokenAlphabet = AlphaNumeric + TokenPunctuation;
    static readonly SearchValues<byte> TokenBytes = SearchValues.Create(Encoding.ASCII.GetBytes(TokenAlphabet));
    static readonly SearchValues<char> TokenChars = SearchValues.Create(TokenAlphabet);

    static bool Token(char c) => char.IsAsciiLetterOrDigit(c) || TokenPunctuation.Contains(c);

    // RFC 9110 §§5.1, 5.6.2. An exact ASCII match establishes a valid
    // token. Reuse only fixed literals, never intern peer-supplied names.
    internal static bool ValidHeaderName(string? name) => !string.IsNullOrEmpty(name) &&
        name.Length < Limits.LineBytes && !name.AsSpan().ContainsAnyExcept(TokenChars);

    internal static bool ValidProjectionPath(string? path) => !string.IsNullOrEmpty(path) &&
        path.Length <= Limits.LineBytes - "X  HTTP/1.1".Length && path[0] == '/' &&
        !path.Contains('?') && Component(path, true);

    // These names must reach the protocol switch even when not selected.
    static string? ProtocolName(ReadOnlySpan<byte> name) => name.Length switch
    {
        2 when Ascii.EqualsIgnoreCase(name, "te"u8) => "te",
        4 when Ascii.EqualsIgnoreCase(name, "host"u8) => "host",
        6 when Ascii.EqualsIgnoreCase(name, "expect"u8) => "expect",
        7 when Ascii.EqualsIgnoreCase(name, "upgrade"u8) => "upgrade",
        10 when Ascii.EqualsIgnoreCase(name, "connection"u8) => "connection",
        13 when Ascii.EqualsIgnoreCase(name, "authorization"u8) => "authorization",
        14 when Ascii.EqualsIgnoreCase(name, "content-length"u8) => "content-length",
        17 when Ascii.EqualsIgnoreCase(name, "transfer-encoding"u8) => "transfer-encoding",
        19 when Ascii.EqualsIgnoreCase(name, "proxy-authorization"u8) => "proxy-authorization",
        _ => null
    };

    static string FieldName(ReadOnlySpan<byte> name) => name.Length switch
    {
        6 when Ascii.EqualsIgnoreCase(name, "accept"u8) => "accept",
        10 when Ascii.EqualsIgnoreCase(name, "user-agent"u8) => "user-agent",
        15 when Ascii.EqualsIgnoreCase(name, "accept-encoding"u8) => "accept-encoding",
        15 when Ascii.EqualsIgnoreCase(name, "accept-language"u8) => "accept-language",
        _ => NormalizeName(name)
    };

    static string NormalizeName(ReadOnlySpan<byte> name)
    {
        if (name.ContainsAnyExcept(TokenBytes)) throw new InvalidDataException();
        return string.Create(name.Length, name, static (destination, source) =>
        {
            if (Ascii.ToLower(source, destination, out _) != OperationStatus.Done)
                throw new InvalidDataException();
        });
    }

    static (string, string) Field(ReadOnlySpan<byte> s) => Field(null, out _, s);

    static (string, string) Field(HeaderProjection? projection, out bool selected, ReadOnlySpan<byte> s)
    {
        selected = projection == null;
        int k = s.IndexOf((byte)':');
        if (k < 1) throw new InvalidDataException();
        var name = s[..k];
        var key = ProtocolName(name);
        if (projection == null) key ??= FieldName(name);
        else
        {
            // LineBytes already checked every octet of the value. Always check
            // tchar too, even when the application does not need the field.
            if (key == null && name.ContainsAnyExcept(TokenBytes)) throw new InvalidDataException();
            var match = projection.Match(name);
            selected = match != null;
            key ??= match;
            if (key == null) return ("", "");
        }
        // RFC 9110 §5.5. Preserve obs-text one octet per char. Neither
        // the name nor the value can reference the rented read window.
        return (key, Encoding.Latin1.GetString(s[(k + 1)..].Trim(" \t"u8)));
    }

    static void RequireCodingElements(ReadOnlySpan<char> value)
    {
        foreach (var range in value.Split(','))
            if (value[range].Trim(" \t").IsEmpty) throw new InvalidDataException();
    }

    public sealed class Rejection(int status) : Exception
    {
        public int Status => status;
    }

    // Decimal digits only. Chunk sizes have their own parser. A hexadecimal
    // branch lived here unused until fault injection found that no test
    // noticed it changing (evidence/MUTATION.md).
    static int Count(string s)
    {
        if (s.Length == 0) throw new InvalidDataException();
        int n = 0;
        foreach (char c in s)
        {
            if (!char.IsAsciiDigit(c)) throw new InvalidDataException();
            if (n <= Limit) n = n * 10 + (c - '0');
        }
        if (n > Limit) throw new Rejection(413);
        return n;
    }

    // RFC 9112 §§7.1–7.1.1. Parse only the hex prefix as a number.
    // The extension table consumes the remaining octets, including obs-text.
    static int Chunk(ReadOnlySpan<byte> s)
    {
        if (s.IsEmpty || !char.IsAsciiHexDigit((char)s[0])) throw new InvalidDataException();
        // With a leading hex digit, failure means the prefix overflowed uint.
        if (!Utf8Parser.TryParse(s, out uint n, out int i, 'X') || n > Limit) throw new Rejection(413);

        int state = 0;
        while (i < s.Length)
        {
            state = ExtensionTable.Step(state, ExtClassTable.Step(s[i++]));
            if (state == 9) throw new InvalidDataException();
        }
        if (ExtensionTable.Step(state, 8) != 0) throw new InvalidDataException();
        return (int)n;
    }

    // One cursor serves the buffered, forwarding and application-read paths.
    // pos may already point into a pipelined successor when payloadLeft reaches zero.
    Mode payloadMode;
    int payloadLeft, payloadBudget, chunkBudget;
    bool afterChunk;
    // Set once this side has read a request head. A client never sets it.
    bool servingRequest;
    HttpField[]? payloadEnd;

    void BeginPayload(Mode mode, int size)
    {
        if (mode is not (Mode.Empty or Mode.Fixed or Mode.Chunks or Mode.Eof))
            throw new InvalidDataException();
        payloadMode = mode;
        payloadLeft = mode == Mode.Fixed ? size : 0;
        // Session already set the request's bound for admission. Both
        // buffered and streaming readers spend that same decoded allowance.
        if (!servingRequest) payloadBudget = clientBodyLimit ?? options.MaxBodyBytes;
        if (payloadLeft < 0 || payloadLeft > payloadBudget) throw new Rejection(413);
        chunkBudget = Limits.ChunkOverhead;
        afterChunk = false;
        payloadEnd = mode == Mode.Empty || (mode == Mode.Fixed && size == 0) ? [] : null;
    }

    // Return only the decoded prefix currently available. Advance after the
    // destination accepts it, including when the destination is a discard.
    async ValueTask<int> PayloadAvailable()
    {
        if (payloadEnd != null) return 0;
        if (payloadLeft == 0 && payloadMode == Mode.Chunks)
        {
            // CVE-2025-43859 (evidence/LINES.md). RFC 9112 §7.1 requires
            // a separate CRLF even when the data itself ends in CRLF.
            if (afterChunk) await ReadLineBytes(0);
            var line = await LineBytes();
            // Charge size lines and delimiters separately from the body.
            // RFC 9112 §7.1.1, CVE-2024-22019 (evidence/METADATA.md).
            chunkBudget -= line.Length + 4;
            if (chunkBudget < 0) throw new InvalidDataException();
            // A server refuses every chunk extension. RFC 9112 §7.1.1 says to
            // ignore those it does not know, and no client we know sends one.
            // Kestrel refuses them by default since its smuggling fix
            // (CVE-2025-55315), and we have no old clients to keep working (#74).
            // Our client still reads them in a response.
            if (servingRequest)
                foreach (byte digit in line.Span)
                    if (!char.IsAsciiHexDigit((char)digit)) throw new InvalidDataException();
            payloadLeft = Chunk(line.Span);
            if (payloadLeft == 0)
            {
                // A zero chunk starts the trailer section. Even an empty
                // section requires its blank line. CVE-2023-46589.
                payloadEnd = await ReadTrailers();
                return 0;
            }
            if (payloadLeft > payloadBudget) throw new Rejection(413);
            payloadBudget -= payloadLeft;
            afterChunk = true;
        }
        if (payloadMode == Mode.Eof && payloadLeft == 0)
        {
            if (pos == end)
            {
                pos = 0;
                end = await transport.ReadAsync(ReadWindow, token);
                if (end == 0)
                {
                    payloadEnd = [];
                    return 0;
                }
            }
            payloadLeft = end - pos;
            if (payloadLeft > payloadBudget) throw new Rejection(413);
            payloadBudget -= payloadLeft;
        }
        if (pos == end) await Fill();
        return Math.Min(payloadLeft, end - pos);
    }

    void AdvancePayload(int count)
    {
        pos += count;
        payloadLeft -= count;
        if (payloadMode == Mode.Fixed && payloadLeft == 0) payloadEnd = [];
        if (bodyTimer != null) EarnBodyTime(count);
    }

    internal int? RequestLength => payloadMode == Mode.Chunks ? null : payloadLeft;

    internal HttpField[]? RequestTrailers => payloadEnd;

    // RFC 9112 §9.5 leaves time limits to the host. Like Kestrel, check
    // after the await. Our local rule also covers a late timer callback
    // (#22, spec/TEARDOWN.md). Every refill shares the same origin.
    long bodyStart;
    CancellationTokenSource? bodyTimer;
    // The current request came from an HTTP/1.0 client (#106).
    bool legacyPeer;

    TimeSpan BodyLimit => phase == ExchangeOutcome.HandlerTimeout
        ? options.HandlerTimeout : options.BodyTimeout + bodyEarned;

    // #101, spec/TEARDOWN.md. A body earns one second for every 64 KiB of
    // content that has arrived, so an honest slow upload can finish and a
    // trickle gains nothing. Count decoded bytes as they are taken, never a
    // declared length, chunk framing or trailers. The most a body can earn
    // is MaxBodyBytes / BodyRateBytes seconds (lean/PhaseClock.lean).
    long bodyReceived;
    TimeSpan bodyEarned;
    // A streaming handler shares the shorter of its own deadline and the
    // body deadline. Only the body deadline moves.
    bool bodyPulled;
    // A duplex reply keeps the deadline it started with.
    bool bodyFrozen;

    void EarnBodyTime(int count)
    {
        long before = bodyReceived / Limits.BodyRateBytes;
        bodyReceived += count;
        long steps = bodyReceived / Limits.BodyRateBytes - before;
        if (steps == 0 || bodyFrozen || phase != ExchangeOutcome.BodyTimeout || bodyTimer is not { } timer) return;
        // Bytes that arrive at or after the deadline earn nothing.
        CheckBodyClock();
        bodyEarned += TimeSpan.FromSeconds(steps);
        if (bodyPulled && options.HandlerTimeout < options.BodyTimeout + bodyEarned) phase = ExchangeOutcome.HandlerTimeout;
        // The timer counts whole milliseconds. Round up, so that it never
        // fires early. The clock check still refuses a late byte exactly.
        long left = (BodyLimit - clock.GetElapsedTime(bodyStart)).Ticks;
        if (left > 0) timer.CancelAfter(TimeSpan.FromMilliseconds((left + TimeSpan.TicksPerMillisecond - 1) / TimeSpan.TicksPerMillisecond));
        else CheckBodyClock();
    }

    static bool WithinBodyBudget(long elapsed, long limit) => elapsed < limit;

    void CheckBodyClock()
    {
        if (bodyTimer is { } timer && !WithinBodyBudget(clock.GetElapsedTime(bodyStart).Ticks, BodyLimit.Ticks))
        {
            // Signal a waiting handler too. Even if it catches cancellation,
            // EndAsync cannot authorize a reply on this connection.
            timer.Cancel();
            token.ThrowIfCancellationRequested();
        }
    }

    internal async ValueTask<int> ReadRequestAsync(Memory<byte> destination, bool discard)
    {
        do
        {
            token.ThrowIfCancellationRequested();
            // Fixed bytes already in the input buffer cannot require a
            // transport wait. Keep the publication check below even then
            // (#33). A chunk boundary can still require a framing read.
            if (payloadMode != Mode.Fixed || pos >= end) CheckBodyClock();
            int count = await PayloadAvailable();
            // A successful refill can race cancellation (#19). Sample before
            // copying into caller memory or exposing the trailer boundary.
            token.ThrowIfCancellationRequested();
            CheckBodyClock();
            if (count == 0) return 0;
            if (!discard)
            {
                count = Math.Min(count, destination.Length);
                input.AsSpan(pos, count).CopyTo(destination.Span);
            }
            AdvancePayload(count);
            if (!discard) return count;
        } while (payloadEnd == null);
        return 0;
    }

    async Task<HttpField[]> Pump(Mode mode, int size, BodyBuffer? stage, Stream? destination = null)
    {
        BeginPayload(mode, size);
        while (payloadEnd == null)
        {
            int n = await PayloadAvailable();
            if (n == 0) break;
            if (destination != null)
            {
                // Never refill or return this pooled buffer until the
                // destination releases the slice, even on cancellation.
                token.ThrowIfCancellationRequested();
                await destination.WriteAsync(input.AsMemory(pos, n), token);
                if (DownloadDestination == null) await destination.FlushAsync(token);
                else downloaded += n;
            }
            else if (stage != null) stage.Append(input.AsSpan(pos, n), mode == Mode.Fixed ? size : 0);
            else throw new InvalidOperationException("Missing body destination");
            AdvancePayload(n);
        }
        return payloadEnd!;
    }

    internal static string Start(int status, bool close) =>
        $"HTTP/1.1 {status} {(status == 200 ? "OK" : "")}\r\nDate: {DateTime.UtcNow:R}\r\n" +
        (close ? "Connection: close\r\n" : "");

    // RFC 9112 §3. The strict profile requires exactly two SP separators.
    // Reject additional spaces before testing the version (including 505).
    // See lean/RequestLineSplit.lean for the delimiter grammar.
    static (int First, int Second) RequestSeparators(ReadOnlySpan<byte> line)
    {
        int first = line.IndexOf((byte)' ');
        if (first <= 0) throw new InvalidDataException();
        var rest = line[(first + 1)..];
        int next = rest.IndexOf((byte)' ');
        if (next <= 0) throw new InvalidDataException();
        var version = rest[(next + 1)..];
        if (version.IsEmpty || version.Contains((byte)' ')) throw new InvalidDataException();
        return (first, first + 1 + next);
    }

    static (string Method, string Target, int Error) ParseRequestLine(ReadOnlySpan<byte> line)
    {
        var (first, second) = RequestSeparators(line);
        var method = line[..first];
        var target = line[(first + 1)..second];
        var version = line[(second + 1)..];
        foreach (byte b in method) if (!Token((char)b)) throw new InvalidDataException();
        // RFC 9112 §3.2. Reject a fragment or non-visible byte before
        // ASCII decoding could replace it. Both searches operate on the borrowed line.
        if (target.ContainsAnyExceptInRange((byte)'!', (byte)'~') || target.Contains((byte)'#'))
            throw new InvalidDataException();
        Span<char> text = stackalloc char[8];
        if (version.Length != text.Length || Ascii.ToUtf16(version, text, out _) != OperationStatus.Done)
            throw new InvalidDataException();
        int error = VersionError(text);
        // Methods are case-sensitive. Only reuse known exact literals,
        // never intern arbitrary extension methods or request targets.
        string verb = method.Length switch
        {
            3 when method.SequenceEqual("GET"u8) => "GET",
            4 when method.SequenceEqual("HEAD"u8) => "HEAD",
            4 when method.SequenceEqual("POST"u8) => "POST",
            3 when method.SequenceEqual("PUT"u8) => "PUT",
            6 when method.SequenceEqual("DELETE"u8) => "DELETE",
            7 when method.SequenceEqual("OPTIONS"u8) => "OPTIONS",
            7 when method.SequenceEqual("CONNECT"u8) => "CONNECT",
            5 when method.SequenceEqual("TRACE"u8) => "TRACE",
            _ => Encoding.ASCII.GetString(method)
        };
        return (verb, Encoding.ASCII.GetString(target), error);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    async ValueTask<ReadOnlyMemory<byte>> RequestLine(bool first)
    {
        // Only EOF before the first byte of a new request is an idle close.
        // Fill leaves buffered bytes untouched, including a pipelined successor.
        if (first) await Fill();
        try
        {
            return await LineBytes();
        }
        catch (EndOfStreamException ex)
        {
            throw new InvalidDataException("Incomplete request head", ex);
        }
        catch (InvalidDataException) when (first && lineOverflow)
        {
            throw new Rejection(OverlongStatus(splitLine.AsSpan(0, Limits.LineBytes)));
        }
    }

    // RFC 9112 §3, spec/START-LINES.md. What a request line over the limit gets,
    // from the bytes before the limit. 414 when a method and a space came first,
    // 501 when the method itself never ended, 400 when the line was already
    // malformed. nginx and Kestrel send 414 for an over-long target too (#133).
    static int OverlongStatus(ReadOnlySpan<byte> line)
    {
        int method = 0;
        while (method < line.Length && Token((char)line[method])) method++;
        if (method == line.Length) return 501;
        if (method == 0 || line[method] != ' ') return 400;
        var target = line[(method + 1)..];
        // The limit can fall inside the version of a line that is just too long.
        int end = target.IndexOf((byte)' ');
        if (end >= 0)
        {
            if (!"HTTP/1."u8.StartsWith(target[(end + 1)..])) return 400;
            target = target[..end];
        }
        foreach (byte b in target) if (b < '!' || b > '~' || b == '#') return 400;
        return target.IsEmpty ? 400 : 414;
    }

    // RFC 9110 §11.4. A comma in a credentials value may only separate
    // name=value parameters. RFC 9110 §5.3 lets anyone on the way join repeated
    // lines with a comma, which hides the repeat we refuse, so `Basic a, Basic b`
    // is refused here (#130). The rest of the grammar is not enforced: AWS
    // Signature Version 4 sends unquoted values the grammar forbids.
    static bool OneCredential(string value)
    {
        // 0 free, 1 after a comma, 2 in a name, 3 after a name, 4 after '='.
        int state = 0;
        bool quoted = false;
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (quoted)
            {
                if (c == '\\') i++;
                else if (c == '"') quoted = false;
                continue;
            }
            bool blank = c is ' ' or '\t';
            switch (state)
            {
                case 1 when blank: case 3 when blank: case 4 when blank: break;
                case 1 or 2 when Token(c): state = 2; break;
                case 2 when blank: state = 3; break;
                case 2 or 3 when c == '=': state = 4; break;
                case 4 when c is '=' or ',': return false;
                case 0 or 4:
                    if (c == '"') quoted = true;
                    state = c == ',' ? 1 : 0;
                    break;
                default: return false;
            }
        }
        return state == 0 && !quoted;
    }

    // Keep a lone Host inline. A larger section borrows scratch space only
    // during parsing. The application may retain the exact array indefinitely.
    struct HeaderScratch
    {
        HttpField first;
        HttpField[]? more;
        int count;

        public void Add(HttpField field)
        {
            if (count == 0) first = field;
            else
            {
                if (more == null || count > more.Length)
                {
                    var next = ArrayPool<HttpField>.Shared.Rent(count);
                    if (more != null)
                    {
                        more.CopyTo(next, 0);
                        ArrayPool<HttpField>.Shared.Return(more, clearArray: true);
                    }
                    more = next;
                }
                more[count - 1] = field;
            }
            count++;
        }

        public HttpField[] Finish()
        {
            if (count == 0) return [];
            var result = new HttpField[count];
            result[0] = first;
            if (more != null) more.AsSpan(0, count - 1).CopyTo(result.AsSpan(1));
            Clear();
            return result;
        }

        public void Clear()
        {
            if (more != null) ArrayPool<HttpField>.Shared.Return(more, clearArray: true);
            this = default;
        }
    }

    // #264, spec/CONNECTIONS.md. Announce the end on this reply if a client
    // waits for the slot. Keep a peer whose next request is already here, an
    // upload the handler has yet to read, and a response already started.
    bool LastReply(bool settled, bool unread, BodyHandling handling) =>
        !settled && !unread && handling != BodyHandling.Stream && pos == end && idleSlot?.HandOver() == true;

    async Task Session(CancellationTokenSource timeout, Func<ServerApplication> createApplication)
    {
        uint used = 0;
        while (!draining.IsCancellationRequested && Quota.Admit(used))
        {
            bool committed = false;
            ServerApplication.Reservation reservation = default;
            HeaderScratch fields = default;
            try
            {
                // RFC 9112 §9.5 leaves the duration to us. Start one deadline for the
                // whole head so each byte cannot restart the clock (CVE-2018-12122,
                // lean/PhaseClock.lean).
                // Local shutdown policy (spec/SHUTDOWN.md). Wake an idle or
                // partial head immediately, including on reused connections.
                using var pendingHead = draining.UnsafeRegister(
                    static state => ((CancellationTokenSource)state!).Cancel(), timeout);
                timeout.CancelAfter(options.HeaderTimeout);
                var line = await RequestLine(true);
                // RFC 9112 §2.2. Ignore one empty line before a request line. Some clients
                // send a CRLF after a body. Exactly one, so the skip is bounded
                // (CVE-2003-0132). See spec/FRAMING.md.
                if (line.IsEmpty) line = await RequestLine(true);
                var (method, target, versionError) = ParseRequestLine(line.Span);
                if (versionError == 505)
                {
                    committed = true;
                    Settle(ExchangeOutcome.Rejected);
                    await WriteVersionError(method == "HEAD");
                    return;
                }
                // RFC 9112 Appendix C. Serve an HTTP/1.0 client by the rules it can
                // follow: no reuse, no chunked reply, no interim reply. Go, nginx
                // and Kestrel serve them, and so do load testers and health checks.
                bool legacy = versionError == 400 && line.Span.EndsWith(" HTTP/1.0"u8);
                if (legacy) versionError = 0;
                legacyPeer = legacy;
                if (versionError != 0) throw new Rejection(versionError);
                var (path, absolute) = Target(method, target);
                bool connect = method == "CONNECT";
                if (legacy && connect) throw new InvalidDataException();
                var negotiation = new Negotiation();
                string? host = null;
                bool close = !Quota.AllowReuse(used) || used + 1 >= options.MaxRequests || legacy;
                var app = createApplication();
                if (app.Endpoints is { } routes && routes.TryGetValue((method, path), out var endpoint)) app = endpoint;
                else if (app.Paths is { } paths && paths.TryGetValue(path, out var matched)) app = matched;
                var expectations = new Expectations();
                used = Quota.Debit(used);
                bool capture = app.CaptureHeaders;
                var projection = app.Projection;
                int length = -1, budget = Limits.SectionBytes - line.Length - 2;
                bool authorization = false, proxyAuthorization = false, coded = false;
                var chain = new TransferChain();
                var preferences = new TransferChain();
                for (int count = 0; ; count++)
                {
                    var raw = await RequestLine(false);
                    budget -= raw.Length + 2;
                    if (budget < 0) throw new Rejection(431);
                    if (raw.IsEmpty) break;
                    if (count >= Limits.Fields) throw new Rejection(431);
                    var (name, value) = Field(projection, out bool selected, raw.Span);
                    if (capture)
                    {
                        if (selected) fields.Add(new(name, value));
                    }
                    else app.ObserveHeader(name, value);
                    switch (name)
                    {
                        case "host":
                            if (host != null || !Host(value)) throw new InvalidDataException();
                            host = value;
                            break;
                        // RFC 9110 §10.1.1. Ignore an expectation from HTTP/1.0.
                        case "expect":
                            if (!legacy) expectations.Push(value);
                            break;
                        case "te":
                            if (!legacy) preferences.Push(value, preferences: true);
                            break;
                        // RFC 9110 §7.8. Ignore Upgrade from HTTP/1.0.
                        case "upgrade": if (!legacy) negotiation.Upgrade(value, app.UpgradeProtocol); break;
                        case "connection": negotiation.Connection(value); break;
                        // RFC 9110 §8.6 lets a server accept equal lengths in a
                        // list or on two lines. nginx refuses any repeat, and so do
                        // we. Go accepts equal values on two lines and refuses a
                        // list. One value has one reader (#104).
                        case "content-length":
                            if (length >= 0) throw new InvalidDataException();
                            length = Count(value);
                            break;
                        // Two sets of credentials let two readers pick different ones.
                        case "authorization":
                            if (authorization || !OneCredential(value)) throw new InvalidDataException();
                            authorization = true;
                            break;
                        case "proxy-authorization":
                            if (proxyAuthorization || !OneCredential(value)) throw new InvalidDataException();
                            proxyAuthorization = true;
                            break;
                        // CVE-2024-1135 (evidence/CODINGS.md). A later field can change which
                        // coding is final. Keep one ordered chain across lines (RFC 9110 §5.3),
                        // then decide framing before decoder support (RFC 9112 §§6.1, 6.3).
                        case "transfer-encoding":
                            // RFC 9112 §6.1. HTTP/1.0 has no transfer codings. Treat the
                            // framing as faulty.
                            if (legacy) throw new InvalidDataException();
                            // One Transfer-Encoding line only, as in Go and nginx. Codings spread
                            // over several lines are a way to show two servers two framings (#88).
                            if (coded) throw new InvalidDataException();
                            coded = true;
                            // RFC 9110 §5.6.1 lets a recipient skip empty list elements. Here an
                            // empty element is refused. `chunked,` and an extra empty line are
                            // known disguises for smuggling. Found by the differential fuzzer (#88).
                            RequireCodingElements(value);
                            chain.Push(value);
                            break;
                    }
                }
                var headers = capture ? fields.Finish() : null;
                close |= negotiation.Closing;
                var coding = chain.Finish();
                servingRequest = true;
                var mode = Policy.Select(Role.Request, coding, length < 0 ? Length.Absent : Length.Valid);
                // HTTP/1.0 did not require Host.
                if (host == null)
                {
                    if (!legacy) throw new InvalidDataException();
                    host = "";
                }
                int error = Capability.Lookup((int)mode, chain.Unsupported ? 1 : 0);
                if (error != 0) throw new Rejection(error);
                if (expectations.Refused) throw new Rejection(417);
                if (connect && app.TunnelAuthority == null) throw new Rejection(501);
                payloadBudget = app.BodyLimit ?? options.MaxBodyBytes;
                if (length > payloadBudget) throw new Rejection(413);
                if (connect && target != app.TunnelAuthority) throw new Rejection(403);
                // The last refusal, so a request with another fault keeps that answer (#135).
                if (Misdirected(target)) throw new Rejection(421);
                // Retire the wakeup before sampling the admission gate. Once
                // the sample admits a request, even 100 Continue must proceed
                // under the ordinary budgets. Reading twice can lose that
                // request and record a rejection instead (#15).
                pendingHead.Dispose();
                if (draining.IsCancellationRequested)
                {
                    Settle(ExchangeOutcome.Cancelled);
                    return;
                }
                bool expect = expectations.Pending && (mode == Mode.Chunks || length > 0);
                // Preserve the parsed eligibility decision independently of mutable
                // application headers. CONNECT never falls through to an ordinary 2xx.
                bool allowed = false;
                if (connect || app.UpgradeProtocol != null)
                {
                    // RFC 9110 §7.8 requires 100 before 101 when Expect is present.
                    // Only the public handlers below consume a body before switching.
                    // The fixture can hand off immediately, so keep its stricter gate.
                    bool upload = options.AllowUpgradeWithBody && !connect && (mode == Mode.Chunks || length > 0)
                        && app is BufferedApplication or StreamingApplication;
                    allowed = HandoffAllowed(connect, options.UpgradeMethods.Contains(method), close,
                        expectations.Pending && !(upload && expect),
                        !upload && (length > 0 || coding != Transfer.Absent), host == app.TunnelAuthority,
                        negotiation.Nominated, negotiation.Offered);
                }
                if (connect && !allowed) throw new InvalidDataException();
                var head = new RequestHead(method, target, path, SelectAuthority(absolute, host),
                    close, expect, negotiation.Te, preferences.Willing, !connect && allowed ? app.UpgradeProtocol : null);
                // An unmatched endpoint never needs an upload. End HTTP before
                // Continue, leaving no unread content on a reusable connection.
                if (app.Endpoints != null && (mode == Mode.Chunks || length > 0)) throw new Rejection(404);
                // Count selected initial field lines only, after the protocol
                // checks but before reserving capacity or sending Continue.
                if (app is BorrowedApplication borrowed && !borrowed.Field.Accepts(headers!.Length))
                    throw new Rejection(400);
                var handling = app.Prepare(head);
                if (handling == BodyHandling.Handoff)
                {
                    if (!allowed) throw new InvalidDataException();
                    timeout.CancelAfter(options.HandoffTimeout);
                    committed = true;
                    await Write(connect ? Start(200, false) + "\r\n" :
                        $"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: {app.UpgradeProtocol}\r\n\r\n");
                    await app.HandoffAsync(this, transport);
                    return;
                }
                if (handling == BodyHandling.EarlyFinal)
                {
                    timeout.CancelAfter(options.WriteTimeout);
                    committed = true;
                    await app.RespondAsync(this, head with { Close = true }, headers, null, [], timeout);
                    return;
                }
                // Local admission policy before RFC 9110 §10.1.1 Continue. Reserve
                // the full bound for chunks and hold through async response writes.
                // Keep the grant and Continue in the same protected region.
                // A nested using here creates a second resume switch before
                // the write, obscuring the admission cut in lean/CallerIL.lean.
                reservation = app.Reserve(this, mode == Mode.Chunks ? payloadBudget : Math.Max(0, length));
                bool buffer = handling == BodyHandling.Buffer;
                bool hasPayload = mode == Mode.Chunks || length > 0;
                bodyReceived = 0;
                bodyEarned = TimeSpan.Zero;
                bodyPulled = handling == BodyHandling.Pull;
                bodyFrozen = false;
                phase = handling == BodyHandling.Pull && options.HandlerTimeout < options.BodyTimeout
                    ? ExchangeOutcome.HandlerTimeout : ExchangeOutcome.BodyTimeout;
                if (hasPayload || handling == BodyHandling.Pull)
                {
                    bodyTimer = timeout;
                    bodyStart = clock.GetTimestamp();
                }
                // Retire the head timer even when the request body is empty.
                timeout.CancelAfter(BodyLimit);
                if (expect)
                {
                    // RFC 9110 §§7.8 and 10.1.1. A buffered transport can
                    // complete the write while the peer still awaits permission
                    // to send the body. Flush before requesting another byte.
                    await Write("HTTP/1.1 100 Continue\r\n\r\n");
                    token.ThrowIfCancellationRequested();
                    await transport.FlushAsync(token);
                    token.ThrowIfCancellationRequested();
                    CheckBodyClock();
                }
                using var stage = buffer && hasPayload ? new BodyBuffer() : null;
                Stream? destination = buffer || handling == BodyHandling.Pull ? null : Stream.Null;
                if (handling == BodyHandling.Stream)
                {
                    committed = true;
                    destination = await app.OpenBodyStreamAsync(this, head);
                }
                using var sink = destination;
                HttpField[] trailers;
                try
                {
                    // RFC 9112 §9.3 requires reading the whole request or closing. Even an
                    // application that ignores the body must never inherit a partial read
                    // as the next request (CVE-2022-22720, evidence/DRAIN.md).
                    if (handling == BodyHandling.Pull)
                    {
                        BeginPayload(mode, Math.Max(0, length));
                        trailers = [];
                    }
                    else trailers = await Pump(mode, Math.Max(0, length), stage, sink);
                }
                catch (EndOfStreamException ex) when (!committed)
                {
                    // Only a framed request body is outstanding here. Idle EOF
                    // and EOF after response commitment must stay silent.
                    throw new InvalidDataException("Incomplete request body", ex);
                }
                // The transport owns the buffer until Pump finishes. Local
                // policy (#19) checks cancellation before handler dispatch,
                // while the original body deadline still owns the exchange.
                token.ThrowIfCancellationRequested();
                CheckBodyClock();
                if (handling != BodyHandling.Pull)
                {
                    bodyTimer = null;
                    timeout.CancelAfter(options.WriteTimeout);
                }
                committed = true;
                if (LastReply(close || allowed, hasPayload && handling == BodyHandling.Pull, handling))
                {
                    close = true;
                    head = head with { Close = true };
                }
                if (!await app.RespondAsync(this, head, headers, stage, trailers, timeout)) return;
                if (close) return;
            }
            catch (Exception ex) when (ex is InvalidDataException or Rejection)
            {
                if (!committed) await WriteError(ex is Rejection r ? r.Status : 400);
                return;
            }
            finally
            {
                fields.Clear();
                reservation.Release(PendingApplication);
                PendingApplication = null;
            }
        }
    }
}
