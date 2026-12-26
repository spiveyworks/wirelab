# One slot, four waiting clients

A server can return every response in a batch and still lose the last worker.
After checking the four replies we sent a fifth request before letting any
other slot go. All three public examples served it in every trial.

## What changed when the clients kept their sockets open?

Median elapsed milliseconds across four paired trials per server on shared
Linux, using the native examples at `fe97133`. The clock starts when the
last slot owner sends its closing GET. **Queue** ends after the fourth
waiting client reads EOF. **Probe** ends when the fifth connection has
received its response and EOF, measured from the same start.

| Server | Slots | Prompt FIN, queue | Prompt FIN, probe | Held open, queue | Held open, probe |
| --- | ---: | ---: | ---: | ---: | ---: |
| C# | 128 | 5.6 | 6.6 | 308.5 | 413.5 |
| Blood | 8 | 2.7 | 3.4 | 304.4 | 405.8 |
| Rattle | 8 | 1.3 | 2.1 | 311.8 | 418.2 |

In the control, a client shuts down its sending side after reading EOF.
Otherwise all four keep their sending sides open through the probe.
With one slot, the first three [100 ms drains](../spec/TEARDOWN.md) can
delay the fourth reply. The last drain can delay the probe too. A per-peer
bound can accumulate across a queue. Removing the drain would reintroduce
the observed reset on late input. The two-second regression threshold is
a local test choice, well inside the held clients' read and write budgets.

## Where did the resources go?

| Server | Socket descriptors idle → full → end | Median CPU ms per held trial | Process peak RSS MiB |
| --- | --- | ---: | ---: |
| C# | 2 → 130 → 2 | 507.9 | 124.48 |
| Blood | 1 → 9 → 1 | 136.5 | 34.29 |
| Rattle | 1 → 9 → 1 | 49.1 | 9.25 |

[Raw counters](recovery.csv) include both schedules in alternating order,
one process per language, four-CPU quota. CPU is total server process time
from filling the listener through the final health check, including the
8 MiB echo. C# served 120 more paused uploads per trial. Workloads differ.
Socket counts sample Linux process descriptors, including runtime sockets.
The test requires the observed increase to match capacity and the count
to return to baseline within two seconds.

RSS samples use `smaps_rollup`. The high-water mark is the largest
`VmHWM` recorded across the process. C# went from 31.2 MiB resident before
the first trial to 124.5 MiB after the eighth. These samples cannot separate
live objects from runtime or allocator retention. The process memory
budget is still [open](https://github.com/davidfowl/wirelab/issues/4).

## Reproduce

Build the three [native examples](../tests/library) in the provisioned
workspace. The Rattle build for this run reused compiler dependencies and
replayed native Bazel actions. The driver checks the binary against its
verdict. Run from the repository root on Linux.

```sh
source env.sh
python tla/check-isolation.py
python -m bench.recovery
```

1. Start a binary echo with a small client receive window. Wait for the first response byte, then stop reading the 8 MiB response. Keep all but two slots in a separate partial upload after 100 Continue. One final client holds a keep-alive connection. In the current C# run it starts the closing GET and withholds the last empty line so the listener cannot retire the connection as idle during the queue check.
2. Queue four distinguishable echo requests, each pipelined with a closing GET. Require no readable response for 100 ms. Start the clock and finish sending the owner's closing GET. Check every body, successor and EOF in any admission order, then probe the same slot.
3. Resume the slow reader and every upload. Verify their exact bytes and successors, probe a fresh connection and check socket counts.

The test samples backpressure on loopback. It cannot tell exactly when a
server write blocked. The [TLA+ counterexample](../spec/CONNECTIONS.md#is-the-last-worker-available-again)
explains the competing clients. Sustained arrivals, overload rejection,
shutdown during service and hard memory budgets need separate checks.
