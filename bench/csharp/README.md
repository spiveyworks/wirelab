[Performance experiments](../README.md) / [.NET 11](../../src/csharp)

# How much does reading a line cost?

Start with [BenchmarkDotNet](../dotnet) for per-request time and managed allocations across nine server workloads. Use the probes below to attribute allocations or exercise sockets and suspended I/O.

[Suspended server reads](../paired/reader#what-does-pooling-save-when-reads-suspend) isolates the cost of awaiting the first fragment and finishing a split field.

[Chunked request trailers](chunk_lines/TRAILERS.md) measures allocation when the last line is buffered or arrives in a later read.

[Streaming upload reads](upload_reads) measures the managed allocation and CPU cost of waiting for the next body block.

[Proxy client](forward) compares the public HTTP/1.1 client with SocketsHttpHandler on identical loopback traffic.

[Span scans](scans) compares the .NET 11 field and URI scans on short, long and fragmented requests.

[Field names](fields) measures the cost of normalizing Host and repeated names and includes a new comparison with six other servers.

[Follow-up on the response writer](response) covers pooled buffers, single writes and the difference between allocation and socket performance.

The [first comparison](../LIBRARY.md) showed a large gap between C# and the other libraries on a short GET. To find out where the C# library allocates memory, we used its public connection API with a stream that completes every read and write synchronously. Then we repeated the comparison with real sockets.

**A 4 KiB field was the clearest result.** Managed allocation fell from 45,347 to 19,419 bytes per request. On loopback, median CPU time per request fell by 30% and median peak resident memory fell by 15.87 MiB. The smaller GET also allocated less, but its socket trials showed no consistent speed improvement.

[The upload study](uploads) follows large request bodies through the byte pool and handler, including cancellation and incomplete input.

## What changed?

The [original reader](https://github.com/davidfowl/wirelab/blob/0f737dd/src/csharp/Wire.cs) allocated a string builder and checked the input buffer through an asynchronous call on every byte. The [new reader](../../src/csharp/Wire.cs) searches for the first delimiter or forbidden octet using a set derived from the verified classification table. For a complete valid line it decodes one span directly. For a miss it keeps the cursor in place and runs the byte loop. The [field parser](../../src/csharp/Server.cs) trims only spaces and tabs from a span before creating the value string.

The two changes were measured together. We kept the limits, field validation and phase deadlines. The [proof and negative controls](../../evidence/LINES.md#can-the-c-reader-skip-the-byte-loop) explain why finding any CRLF somewhere in the buffer would be insufficient.

## Where allocations occur

The [probe](Program.cs) runs 64 sequential GET requests per connection. Every response contains two ordered Link values, a label and the three bytes `abc`. Each cell is a median per request across six trials of 8,192 requests, following 2,048 warmup requests per workload. CPU covers the entire in-process run, including the stream, request checks and response checks. It excludes startup and warmup.

| Input | Build | Receive B | Handler B | Send B | Other B | Total B | CPU µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| links | before | 1,384 | 240 | 1,726 | 133 | 3,483 | 6.44 |
| wide | before | 43,248 | 240 | 1,726 | 133 | 45,347 | 111.51 |
| many | before | 20,200 | 240 | 1,726 | 133 | 22,299 | 37.64 |
| split | before | 1,384 | 240 | 1,726 | 133 | 3,483 | 4.92 |
| links | after | 808 | 240 | 1,726 | 133 | 2,907 | 4.11 |
| wide | after | 17,320 | 240 | 1,726 | 133 | 19,419 | 6.79 |
| many | after | 10,824 | 240 | 1,726 | 133 | 12,923 | 12.95 |
| split | after | 1,304 | 240 | 1,726 | 133 | 3,403 | 4.57 |

[Raw counters](inline.csv) use the same input bytes and write counts in each pair. `links` is the short GET. `wide` adds one 4,096-byte field value. `many` adds 50 fields of eight value bytes each. `split` returns the short request one byte per read.

- **Receive** starts at the first read of a request and ends on entry to the handler.
- **Handler** checks the request and builds the response.
- **Send** covers handler return through validation of the final body write.
- **Other** is the remainder, including connection setup, cleanup and work between requests.

We use `GC.GetAllocatedBytesForCurrentThread` only with synchronous completions. A pending connection task aborts measurement. The probe checks request fields, delivered values, status, Date syntax, field order, length, body and close placement. It disables tiered compilation, records processor and wall time in 100 ns ticks and counts managed allocation, including objects already collected. Resident memory is a different measurement. The inline probe omits kernel networking and actual asynchronous continuations.

## What happens on a socket?

[The driver](../allocations.py) alternates which build starts first. Both use the same [store handler](../../comparison/boundary/csharp/Program.cs) and [response checks](../library.py). These are closed-loop, one-connection trials in the [shared Linux environment](../LIBRARY.md#what-the-numbers-count). Each server process starts fresh. CPU covers every server thread, excluding the client and warmup. Peak is process RSS including runtime and startup. Each row gives the median of six trials.

| Workload | Build | CPU µs/req | Peak MiB | Req/s | p50 µs | p99 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [Short GET](socket.csv) | before | 297.5 | 52.84 | 3,764 | 153.5 | 1,959.3 |
| [Short GET](socket.csv) | after | 353.7 | 53.24 | 3,491 | 156.3 | 2,358.4 |
| [Short GET, tiering disabled](socket-no-tiering.csv) | before | 178.3 | 61.01 | 5,318 | 95.7 | 1,571.2 |
| [Short GET, tiering disabled](socket-no-tiering.csv) | after | 179.3 | 61.22 | 5,241 | 102.0 | 1,587.3 |
| [4 KiB field](socket-wide.csv) | before | 483.5 | 69.38 | 2,698 | 237.9 | 2,585.6 |
| [4 KiB field](socket-wide.csv) | after | 339.0 | 53.51 | 3,758 | 148.2 | 2,152.5 |

CPU fell in all six wide-field pairs and only two of six default short GET pairs. The default short GET range was 185–487 µs before and 198–534 µs after. Disabling tiered compilation brought the short GET medians close together, with each build winning three pairs. These trials cannot isolate a cause for the variation. We retained the change for its lower allocations and the wide-field results. A general speed claim would require dedicated hardware, sustained load and multiple connection counts.

## Reproduce

Use Linux, Python 3.12 and the [pinned .NET SDK](../../global.json). Run from the project root. The commands use the current probe with a copy of the baseline server source. Both builds use the same handler. The current branch may have moved since this measurement, so use the commit that introduced this page to reproduce the recorded comparison.

```sh
source env.sh
tmp=$(mktemp -d)
git archive 0f737dd global.json src/csharp comparison/boundary/csharp | tar -x -C "$tmp"
mkdir -p "$tmp/bench/csharp"
cp bench/csharp/*.cs bench/csharp/*.csproj "$tmp/bench/csharp/"
dotnet build "$tmp/bench/csharp" -c Release -o "$tmp/before"
dotnet build "$tmp/comparison/boundary/csharp" -c Release -o "$tmp/before"
dotnet build bench/csharp -c Release
dotnet build comparison/boundary/csharp -c Release
python evidence/check-buffered-line.py
python -m unittest bench.test_library
python -m bench.allocations "$tmp/before" > "$tmp/inline.csv"
python -m bench.allocations "$tmp/before" --socket > "$tmp/socket.csv"
DOTNET_TieredCompilation=0 python -m bench.allocations "$tmp/before" --socket > "$tmp/socket-no-tiering.csv"
python -m bench.allocations "$tmp/before" --socket --wide > "$tmp/socket-wide.csv"
for file in "$tmp"/*.csv; do python -m bench.report "$file"; done
```

## Client downloads

For a 1 MiB fixed-length response, managed allocations fell from 1,050,200 bytes per call to 1,376 when the client wrote into a caller-owned destination. [All three trials](downloads.csv) gave the same readings on Linux with .NET SDK 11.0.101 and tiered compilation disabled.

| Decoded bytes | Buffered send, allocated bytes per call | Download, allocated bytes per call |
|---:|---:|---:|
| 1,024 | 2,456 | 1,360 |
| 131,072 | 132,608 | 1,376 |
| 1,048,576 | 1,050,200 | 1,376 |

[DownloadProbe](DownloadProbe.cs) reuses a connected client, a GET request and a checking destination. The simulated peer fills reads of up to 8 KiB. Both paths check every byte, the count and reuse. After eight warmups, each trial measures 64 exchanges with `GC.GetAllocatedBytesForCurrentThread`. The probe fails if an exchange suspends. These figures exclude setup, retained pool capacity, pending I/O, files and sockets. They cannot establish throughput, process memory or the cost of a slow destination.

```sh
dotnet build bench/csharp -c Release
DOTNET_TieredCompilation=0 dotnet bench/csharp/bin/Release/net11.0/AllocationProbe.dll --downloads
```

## Client upload sources

[SourceProbe](SourceProbe.cs) measured **1,272 managed bytes per exchange** for both fixed and chunked uploads at 1 KiB, 128 KiB and 1 MiB. [Raw data](sources.csv) covers three trials of 64 exchanges after eight warmups for each combination. The peer checks the payload, chunk sizes, terminator and completion before returning a 204. Both streams complete inline. The client reuses pooled storage.

The counter covers allocations on the calling thread on Linux with .NET SDK 11.0.101. Setup, retained pool capacity and pending I/O are outside it. These results say nothing about throughput or CPU on sockets.

```sh
dotnet build bench/csharp -c Release
DOTNET_TieredCompilation=0 dotnet bench/csharp/bin/Release/net11.0/AllocationProbe.dll --sources
```

## Reading a request body

[RequestProbe](RequestProbe.cs) exercises both .NET 11 public APIs with one request per connection. Each handler scans every byte and returns the same empty 200. The stream, request image and reader's 8 KiB destination are reused. The test rejects any asynchronous suspension so the thread allocation counter covers the entire call.

```sh
source env.sh
dotnet build bench/csharp -c Release
dotnet bench/csharp/bin/Release/net11.0/AllocationProbe.dll --request-bodies
```

[Five trials per combination](request-bodies.csv) after 16 warmups, alternating the order of the handlers. Each trial processes 256 MiB. The table shows median managed bytes per request and median **process CPU milliseconds per trial**. One HTTP chunk carries the whole payload in the chunked cases. TimeSpan ticks in the CSV are 100 ns.

| Body | Framing | Buffered bytes | Reader bytes | Buffered CPU ms | Reader CPU ms |
|---|---|---:|---:|---:|---:|
| 64 KiB | Fixed | 67,360 | 1,696 | 273.45 | 134.10 |
| 64 KiB | Chunked | 67,528 | 1,864 | 129.01 | 41.20 |
| 1 MiB | Fixed | 1,050,626 | 1,712 | 125.31 | 39.35 |
| 1 MiB | Chunked | 1,050,896 | 1,872 | 253.44 | 17.73 |

The buffered handler receives an array it can retain. The [streaming handler](../../src/csharp/Http11#reading-a-request-as-it-arrives) can reuse a small destination immediately. Both pay for the HTTP head and connection state. CPU includes garbage collection and JIT activity and varies across trials. The run used SDK 11.0.101 on Linux with a four-CPU quota. It excludes sockets, slow consumers, destination rental, and application storage. It measures neither peak RSS nor sustained network throughput.

## Cost of checking for cancellation after a read

[Issue #19](https://github.com/davidfowl/wirelab/issues/19) added checks before dispatching a buffered request and before publishing the result of a pulled read. We compared 1e46568 (A) with c1c3f12 (B) using the same [request probe](RequestProbe.cs). [Raw measurements](request-cancellation.csv) cover twelve processes on Linux x86-64 with a four-CPU quota and .NET SDK 11.0.101.

**Fixed-length 64 KiB requests used more CPU in the new streaming reader in all six pairs.** Managed allocation stayed at 1,264 bytes per request in that case. For a buffered request of the same size it stayed at 66,928 bytes. The check is a small source change. The size of the CPU difference warrants a separate comparison with identical binaries, normal tiering and measurements of generated machine code.

| KiB | Framing | Handler | A CPU ms | B CPU ms | Pairs with higher B CPU |
|---:|---|---|---:|---:|---:|
| 64 | Fixed | Buffered | 70.63 | 89.52 | 5/6 |
| 64 | Fixed | Reader | 30.92 | 35.19 | 6/6 |
| 64 | Chunked | Buffered | 80.54 | 84.83 | 3/6 |
| 64 | Chunked | Reader | 33.86 | 37.69 | 4/6 |
| 1024 | Fixed | Buffered | 139.51 | 194.85 | 5/6 |
| 1024 | Fixed | Reader | 21.97 | 24.37 | 3/6 |
| 1024 | Chunked | Buffered | 183.74 | 190.05 | 3/6 |
| 1024 | Chunked | Reader | 23.21 | 27.93 | 5/6 |

Each cell is the median of six process medians. Each process runs five trials per case at 256 MiB per trial. Divide `cpu_ticks` by 10,000 for milliseconds and `managed_bytes` by `requests` for bytes per request. Each consecutive pair contains one process per build. These shared-host measurements include GC and runtime work. They exclude sockets and asynchronous suspension. They do not isolate the cause of the difference.

Run from the repository root. The order is AB, BA, BA, AB, AB, BA. The CSV adds the process number and revision to the probe output.

```sh
source env.sh
work=$(mktemp -d)
for revision in 1e46568 c1c3f12; do
    mkdir "$work/$revision"
    git archive "$revision" global.json src/csharp bench/csharp | tar -x -C "$work/$revision"
    (cd "$work/$revision" && dotnet build bench/csharp -c Release --disable-build-servers)
done
i=0
for revision in 1e46568 c1c3f12 c1c3f12 1e46568 c1c3f12 1e46568 1e46568 c1c3f12 1e46568 c1c3f12 c1c3f12 1e46568; do
    i=$((i + 1))
    DOTNET_TieredCompilation=0 dotnet "$work/$revision/bench/csharp/bin/Release/net11.0/AllocationProbe.dll" --request-bodies > "$work/$revision-$i.csv"
done
```
## Cost of the elapsed-time check

[Issue #22](https://github.com/davidfowl/wirelab/issues/22) adds a monotonic sample alongside the cancellation signal. The [rule and evidence](../../spec/TEARDOWN.md#can-the-last-byte-be-too-late-before-the-timer-fires) explain why the signal alone is insufficient. We used the [same protocol as #19](#cost-of-checking-for-cancellation-after-a-read), substituting e33088d for A and b0b11ad for B in both loops. The new baseline already includes #19.

[Raw results](request-clock.csv) cover six pairs on Linux x86-64, .NET SDK 11.0.101, tiered compilation disabled and four CPUs of quota. CPU is the median of six process medians in milliseconds per 256 MiB trial. The final two columns report median managed bytes allocated per request across the 30 trials, rounded to a byte.

| KiB | Framing | Handler | A CPU ms | B CPU ms | Pairs with higher B CPU | A bytes | B bytes |
|---:|---|---|---:|---:|---:|---:|---:|
| 64 | Chunked | Buffered | 80.95 | 92.78 | 5/6 | 67032 | 67048 |
| 64 | Chunked | Reader | 37.48 | 47.38 | 5/6 | 1368 | 1384 |
| 64 | Fixed | Buffered | 86.97 | 85.02 | 2/6 | 66928 | 66944 |
| 64 | Fixed | Reader | 36.11 | 41.66 | 3/6 | 1264 | 1280 |
| 1024 | Chunked | Buffered | 205.32 | 246.40 | 3/6 | 1050466 | 1050569 |
| 1024 | Chunked | Reader | 27.15 | 30.99 | 4/6 | 1376 | 1392 |
| 1024 | Fixed | Buffered | 243.37 | 205.21 | 3/6 | 1050196 | 1050203 |
| 1024 | Fixed | Reader | 27.35 | 33.91 | 5/6 | 1272 | 1288 |

The streaming path allocated 16 more bytes per request in every case. This probe uses one request per connection, so it cannot distinguish per-request costs from the additional state on each connection. Streaming CPU medians rose in all four cases, with higher CPU in three to five of the six pairs depending on the workload. Buffered results varied by framing.

The probe scans real decoded bytes but completes reads inline. It excludes network I/O, timer wakeups and asynchronous suspension. These are paired measurements of two builds on a shared host. They cannot isolate the cost of a single clock sample.
