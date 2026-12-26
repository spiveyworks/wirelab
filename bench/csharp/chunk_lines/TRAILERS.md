[C# benchmarks](../README.md) / [Chunk lines](README.md)

# What does it cost to finish a chunked request?

**The pooled reader saved 72 managed bytes per inline chunked request** in all
16 pairs. The fixed-length control allocated the same amount on both builds.
When the read inside the trailer section suspended, the saving was about
120 bytes per request after warmup.

After the zero chunk, [PayloadAvailable](../../../src/csharp/Server.cs) awaits
[ReadTrailers](../../../src/csharp/Trailers.cs) once, even for an empty section.
Returning a `ValueTask<HttpField[]>` lets the reader return the array directly
on inline completion. The pooled builder reuses the async state machine on
suspension, as [ReadLineBytes](../../../src/csharp/Wire.cs) already does.
Only the state machine is pooled. Parsing, limits and ownership of the
returned fields are unchanged.

## When all reads complete inline

The [probe](ChunkLineProbe.cs) checks all 128 payload bytes, the trailer name
and value when present, the empty response and the final close. Each process
warms up with 1,024 requests per workload. These are medians from
[four pairs per workload](trailer-reads.csv), covering 3,538,944 measured requests.

| Request | Managed B/request before → after | Process CPU µs/request before → after |
|---|---:|---:|
| Fixed length | 600.88 → 600.88 | 2.09 → 1.91 |
| One chunk | 680.88 → 608.88 | 2.44 → 2.56 |
| 128 one-byte chunks | 680.88 → 608.88 | 20.03 → 17.17 |
| One chunk, 16-byte X-End value | 928.88 → 856.88 | 3.04 → 2.50 |
| One chunk, 4,096-byte X-End value | 9,088.88 → 9,016.88 | 4.29 → 4.29 |

CPU moved in both directions. The plain one-chunk median rose, and even the
fixed-length control moved. These measurements support a reduction in allocation.
They do not establish a throughput or latency improvement.

## When the reader has to wait

The [split probe](../SuspendedReadProbe.cs) alternates a split inside `X-End: yes`
with a split inside the final CRLF of an empty section. It checks both payloads
and verifies that the second request has no trailers. It waits for a registered
continuation before releasing each delayed fragment on the measuring thread.
Each schedule has 2,048 warmup and 8,192 measured requests per process.

| Delayed reads | Original B/request | Plain ValueTask B/request | Pooled ValueTask B/request |
|---|---:|---:|---:|
| Neither | 681.91 | 609.91 | 609.41 |
| First only | 692.54 | 620.54 | 620.54 |
| Trailer only | 1,019.52 | 1,043.50 | 899.50 |
| Both | 1,019.50 | 1,043.50 | 899.50 |

The original and pooled columns are medians from the [paired runs](trailer-suspensions.csv).
In a [separate comparison](trailer-unpooled.csv), a plain `ValueTask` increased
allocation by 24 bytes per request in every pair with a delayed trailer.
That regression is why the reader also uses the pooled builder.

Both probes use 64 requests per connection. Managed bytes include the handler
and transport on the current thread. Process CPU includes all threads. CPU and
wall ticks are 100 ns. The probes do not measure retained pool memory,
cross-thread resumption, network I/O or performance under load.

## Correctness checks

The C# examples passed all 341 loopback schedules across the `server`,
`storage`, `client` and `client-api` profiles. Those include 26 splits and
25 early EOFs for [trailer handling and connection reuse](../../../conformance/cases.json).
The [chunk line](../../../tests/library/csharp/ChunkLineChecks.cs),
[request body](../../../tests/library/csharp/RequestBodyChecks.cs) and
[read publication](../../../tests/library/csharp/ReadPublicationChecks.cs)
checks also passed in a focused test project. Windows Application Control
blocked the aggregate Checks.dll. The Python observer suite passed 86 of 87
tests. Its POSIX shutdown test failed on Windows on both revisions.
The full multi-language gate was not run.

## Reproduce

Run from the repository root with .NET SDK 11.0.101 and Python 3.12 on PATH.
The recorded run used Windows x64, an Intel Core i7-1165G7, .NET 11.0.1 and
`DOTNET_PROCESSOR_COUNT=2`. The [runner](compare.py) disables tiered compilation,
swaps only Http11.dll and alternates launch order across four pairs.
The baseline is `b2ee1d8d`, the updated probe is `b822437d` and the pooled
reader is `048009ad`.

```sh
export DOTNET_PROCESSOR_COUNT=2
out=$(mktemp -d)
git archive b2ee1d8d global.json src/csharp | tar -x -C "$out"
dotnet build "$out/src/csharp/Http11" -c Release -o "$out/before"
dotnet build bench/csharp -c Release
before="$out/before/Http11.dll"
after=bench/csharp/bin/Release/net11.0/Http11.dll
python bench/csharp/chunk_lines/compare.py "$before" "$after" > "$out/reads.csv"
python bench/csharp/chunk_lines/compare.py --suspended "$before" "$after" > "$out/suspended.csv"
```

For the plain control, build a copy of `048009ad` with just the
`[AsyncMethodBuilder(...)]` attribute removed from `ReadTrailers`. Pass that
library as the second DLL to the same `--suspended` command.
