[Performance experiments](../../README.md) / [Chunk framing budget](../../../evidence/METADATA.md)

# How expensive is one string per chunk?

The current server [rejects request chunk extensions](../../../spec/NOT-SUPPORTED.md).
The last workload below now gets a 400 before the handler runs. The current
[probe](ChunkLineProbe.cs) keeps the first three workloads and checks a 16-byte
or 4,096-byte trailer value instead. Its CSV reports `trailer_bytes` in place of
`extension_bytes`. See the [current measurements and commands](TRAILERS.md).
The historical samples below are unchanged.

In the original experiment all four requests delivered the same 128 bytes to a buffered .NET 11 handler. **The extra managed allocation from splitting a single chunk into 128 fell from 3,040 bytes to zero.** The server allocated 919.625 bytes per chunked request on average in this hosted workload, including its share of connection setup.

| Request | Managed bytes/request before → after | Median server process CPU µs/request before → after |
|---|---:|---:|
| Fixed length | 871.625 → 871.625 | 2.71 → 2.41 |
| One chunk | 975.625 → 919.625 | 2.98 → 2.83 |
| 128 one-byte chunks | 4,015.625 → 919.625 | 36.44 → 24.00 |
| One chunk with a 4,096-byte extension value | 9,199.625 → 919.625 | 22.31 → 18.72 |

[All 32 samples](results.csv) cover 589,824 measured requests. Allocation was identical across all four repetitions for every build and workload. For 128 chunks, CPU fell in all four pairs. For one plain chunk it rose twice and fell twice. Even the unchanged fixed-length control moved. These short shared-host measurements give stronger evidence for the allocation change than for an application speedup.

## Where did the bytes go?

The [old parser](https://github.com/davidfowl/wirelab/blob/6566ef2/src/csharp/Server.cs) decoded each size line into a string and sliced off the extension before converting the size. The [byte parser](../../../src/csharp/Server.cs) consumes a borrowed buffer before the next refill. It still charges the entire line and both delimiters against the message budget. No change to the extension state table or to how much metadata the reader accepts was intended.

The [probe](ChunkLineProbe.cs) checks every dispatch, payload byte, trailer count, empty response and final close. Each connection carries 64 requests on a synchronous in-memory transport. Each process warms up with 1,024 requests per workload. The [runner](compare.py) alternates which library goes first and disables tiered compilation. Managed allocation counts the current thread, including the application and transport. All requests must finish inline. CPU includes all threads of the process, including the probe. Both tick columns use 100 ns units. No TCP, async suspension or production workload is measured.

## Reproduce on Linux

Run these commands from a checkout of [347e7e5b](https://github.com/davidfowl/wirelab/tree/347e7e5b) for the original four workloads. Use the same .NET 11 SDK for both builds. The old revision lacks this probe, so build the probe once with the new library and change only the library DLL at runtime.

```sh
source env.sh
out=$(mktemp -d)
git archive 6566ef2 src/csharp global.json | tar -x -C "$out"
dotnet build "$out/src/csharp/Http11" -c Release
dotnet build bench/csharp -c Release
python bench/csharp/chunk_lines/compare.py \
    "$out/src/csharp/Http11/bin/Release/net11.0/Http11.dll" \
    bench/csharp/bin/Release/net11.0/Http11.dll > "$out/results.csv"
```

Recorded Linux x86-64 artifacts used SDK 11.0.101 and runtime 11.0.1. SHA-256 values identify this run. Rebuilds in other directories or commits can change assembly metadata.

| Artifact | SHA-256 |
|---|---|
| Earlier library used in the [seven-server run](../../servers) | `18c6db98b33873b58d29f66367a81d73f43fb7f2e27be585cf7037b4d0a288b3` |
| Updated library at f158c4c | `d3345acda41f0c57577192014436de7fc5b1b470dcedc60463bac73ece05ada8` |
| Probe used for both | `24089cfb976f5bf3f07867b92810f425f96cdfd793f63c70ac80bf3cf9e04f86` |
