"""Measure 128 busy C# clients separately from a saturated listener (#120).

Ordinary runs collect process counters without server event logging. Private
runs join each failed client to the server's timeline in that same run.
"""
import argparse
import json
from math import ceil
import os
from pathlib import Path
import tempfile
import time

from tests.interop import server
from tests.library import busy_timeline as timeline
from tests.library import idle_slots
from tests.server.admission import busy_probe

SLOTS = idle_slots.SLOTS["csharp"]
COMMAND, PORT = idle_slots.EXAMPLES["csharp"]
MS = timeline.MS
ROUNDS = idle_slots.BUSY_ROUNDS
PAUSE = idle_slots.BUSY_PAUSE_MS * MS


def distribution(values):
    if not values:
        return None
    v = sorted(values)
    return {str(q): round(v[ceil(len(v) * q / 100) - 1] / MS, 3) for q in (50, 99, 100)}


def summarize(trace, *, slots=None):
    """Check every attempt. A lost connection also prevents later attempts."""
    slots = SLOTS if slots is None else slots
    clients, waiter = trace["clients"], trace["waiter"]
    if len(clients) != slots or len({p["port"] for p in clients}) != slots:
        raise ValueError("missing or duplicate connection")
    failures, pauses, overshoots, latencies = [], [], [], []
    replies = 0
    for i, peer in enumerate(clients):
        starts, sent = peer["sends"], peer["sent"]
        done, sleeps = peer["replies"], peer["sleep"]
        failure = peer.get("failure")
        if failure:
            if failure["index"] != i or failure["number"] != len(done):
                raise ValueError("failure attributed to the wrong request")
            failures.append(failure)
        elif len(done) != ROUNDS + 1:
            raise ValueError("missing client outcome")
        if not 1 <= len(done) <= len(starts) == len(done) + bool(failure) <= ROUNDS + 1:
            raise ValueError("missing initial reply or extra request")
        if not len(done) - 1 == len(sleeps) <= len(sent) <= len(starts) - 1:
            raise ValueError("missing pause or send completion")
        if peer.get("prefix") != (starts[:ROUNDS] if trace["split"] else None):
            raise ValueError("wrong split schedule")
        replies += len(done)
        timeline.ordered(starts[0], done[0])
        for number, start in enumerate(starts[1:], 1):
            end = done[number] if number < len(done) else failure["failed"]
            timeline.ordered(done[number - 1], start, end)
            if number <= len(sent):
                timeline.ordered(start, sent[number - 1], end)
            if number > 1:  # First follow-up has no requested sleep.
                pauses.append(start - done[number - 1])
            if number < len(done):
                # For split GETs this times the suffix to verified reply.
                latencies.append(end - start)
                before, after = sleeps[number - 1]
                timeline.ordered(end, before, before + PAUSE, after)
                if number + 1 < len(starts):
                    timeline.ordered(after, starts[number + 1])
                overshoots.append(after - before - PAUSE)
    failures.sort(key=lambda failure: failure["failed"])
    if trace.get("first") != next(iter(failures), None):
        raise ValueError("first failure differs from captured outcomes")
    if "error" in waiter:
        wait_ms = None
    else:
        timeline.ordered(waiter["start"], waiter["connected"], waiter["sent"], waiter["received"])
        if any(p["port"] == waiter["port"] for p in clients):
            raise ValueError("ambiguous waiting peer")
        wait_ms = round((waiter["received"] - waiter["start"]) / MS, 3)
    return dict(replies=replies, failed=len(failures), unattempted=slots * (ROUNDS + 1) - replies - len(failures),
                waiter_ms=wait_ms, waiter_error=waiter.get("error"), pause_ms=distribution(pauses),
                pauses_at_least_100ms=sum(p >= idle_slots.IDLE_MS * MS for p in pauses),
                sleep_overshoot_ms=distribution(overshoots), reply_ms=distribution(latencies)), failures


def order(observation):
    """Which operations were already observed at the next send attempt?"""
    if observation["close"] < observation["follow"]:
        return "after send shutdown"
    if observation["shutdown"] < observation["follow"]:
        return "after receive shutdown"
    if observation["decision_ns"] < observation["follow"]:
        return "after retirement decision"
    # The last positive listener poll precedes the sample used by the scan.
    # It can sharpen the lower bound even within the same millisecond.
    scan_lower = max(observation["poll"], observation["scan"] * MS)
    if observation["sent"] < scan_lower:
        return "send returned before scan"
    if observation["sent"] < observation["candidate"]:
        return "send returned before candidate log"
    return "order unresolved"


def observe(trace, rows, failures):
    # Only the private run has server-side timestamps. A different socket,
    # another run, or a missing event cannot establish the cause of an EOF.
    if not failures:
        timeline.inspect(trace, rows)
        # The split G can already be in the previous read buffer. Match
        # dispatch against the suffix write, without assuming a read per GET.
        dispatch = {}
        for event in sorted(rows, key=lambda e: e.ns):
            if event.name == "respond":
                dispatch.setdefault(event.port, []).append(event.ns)
        for peer in trace["clients"]:
            for port, span in timeline.exchanges(peer):
                for start, response, end in zip(peer["sends"][span], dispatch.get(port, []),
                                                 peer["replies"][span], strict=True):
                    timeline.ordered(start, response, end)
    results = []
    for failure in failures:
        try:
            t = timeline.inspect(dict(trace, first=failure), rows)
        except (AssertionError, ValueError, IndexError, KeyError) as error:
            results.append(dict(**failure, observation="unknown", reason=str(error)))
            continue
        results.append(dict(**failure, observation=order(t), ticks=t["scan"] - t["stamp"],
                            previous_reply_ns=t["received"], next_attempt_ns=t["follow"],
                            sent_ns=t["sent"], queued_ns=t["poll"], scan_ms=t["scan"], candidate_ns=t["candidate"],
                            cancelled_ns=t["read_cancel"], send_shutdown_ns=t["close"]))
    return results


def workload(folder, *, split, hook=None, probe=None, server_cpu=None, before_send=None, driver=None):
    if driver is not None and (before_send is not None or probe is not None):
        raise ValueError("custom drivers require the ordinary workload without a send hook")
    folder.mkdir()
    trace = dict(mode="busy", split=split, policy="cancel-read")
    if probe:
        cmd = ["dotnet", probe, str(PORT), str(SLOTS)]
        env = dict(os.environ, HTTP11_BUSY_CASE="busy")
    else:
        from tests.server.admission.metrics import monitor
        cmd = [*COMMAND, str(PORT)]
        env = monitor.environment(hook, folder)
    if server_cpu is not None:
        cmd = ["taskset", "-c", str(server_cpu), *cmd]
    try:
        with (folder / "server.log").open("x") as log, server(cmd, PORT, env=env, stderr=log) as app:
            if server_cpu is not None:
                trace["client_cpus"] = sorted(os.sched_getaffinity(0))
                trace["server_cpus"] = sorted(os.sched_getaffinity(app.pid))
                if trace["server_cpus"] != [server_cpu]:
                    raise RuntimeError("wrong server affinity")
            if probe:
                idle_slots.busy(PORT, SLOTS, trace=trace, split=split, before_send=before_send)
            else:
                with monitor.measure(app.pid, folder) as metrics:
                    trace["metrics"] = metrics
                    trace["start_ns"] = time.monotonic_ns()
                    try:
                        if driver is None:
                            idle_slots.busy(PORT, SLOTS, trace=trace, split=split, before_send=before_send)
                        else:
                            driver(PORT, SLOTS, trace=trace, split=split)
                    finally:
                        trace["end_ns"] = time.monotonic_ns()
    except (AssertionError, OSError) as error:
        if "first" not in trace and "error" not in trace.get("waiter", {}):
            raise
        trace["exception"] = repr(error)
    finally:
        (folder / "clients.json").write_text(json.dumps(trace) + "\n")


def queue_delay(waiter, rows):
    # A matching accept is a server observation. Connect completion can
    # precede or follow it. A positive poll only bounds time in the backlog.
    accepted = timeline.one([r for r in rows if r.port == waiter["port"]], "accept")
    timeline.ordered(waiter["start"], accepted.ns, waiter["received"])
    polls = [r.ns for r in rows if r.name in ("queued", "handover")
             and waiter["start"] <= r.ns <= accepted.ns]
    return dict(start_to_accept_ms=(accepted.ns - waiter["start"]) / MS,
                poll_to_accept_ms=(accepted.ns - min(polls)) / MS if polls else None,
                accept_to_reply_ms=(waiter["received"] - accepted.ns) / MS)


def late_order(trace, rows):
    client, = trace["clients"]
    own = [r for r in rows if r.port == client["port"]]
    waiter = [r for r in rows if r.port == trace["waiter"]["port"]]
    names = ("candidate", "retire", "read_cancel", "shutdown", "close", "release")
    timeline.ordered(*(timeline.one(own, name).ns for name in names), timeline.one(waiter, "accept").ns)
    if trace["mode"] != "late" or trace["first"]["error"] != "AssertionError(b'')":
        raise ValueError("expected a late GET on a retired connection")
    timeline.ordered(client["replies"][0], timeline.one(own, "close").ns,
                     client["sends"][1], trace["first"]["failed"])


def check_timer(folder):
    """A crash, missing marker or different failure cannot pass this control."""
    trace = json.loads((folder / "late.json").read_text())
    rows = list(timeline.events(folder / "late.log"))
    late_order(trace, rows)
    try:
        timeline.inspect(trace, rows)
    except timeline.EarlyRetirement as error:
        print("10 ms control rejected:", error)
        return
    raise ValueError("early retirement not observed in the short-timer control")


def check_window(trace):
    m = trace["metrics"]
    start, end = trace["start_ns"], trace["end_ns"]
    timeline.ordered(m["workers_start_ns"], m["start_ns"], start, end, m["end_ns"], m["workers_end_ns"])
    for peer in trace["clients"]:
        last = peer["failure"]["failed"] if "failure" in peer else peer["sleep"][-1][1]
        timeline.ordered(start, peer["sends"][0], last, end)
    waiter = trace["waiter"]
    timeline.ordered(start, waiter["start"], waiter.get("failed", waiter.get("received")), end)
    if min(m["cpu_ns"], m["allocated_bytes"], m["rss_bytes"]) < 0:
        raise ValueError("invalid process counter")


def report(folder, split, logged):
    trace = json.loads((folder / "clients.json").read_text())
    if trace["split"] != split or trace["mode"] != "busy" or trace["policy"] != "cancel-read":
        raise ValueError("wrong workload")
    summary, failures = summarize(trace)
    if logged:
        rows = list(timeline.events(folder / "server.log"))
        summary["readable_skips"] = sum(e.name == "readable" for e in rows)
        if not summary["waiter_error"]:
            summary.update(queue_delay(trace["waiter"], rows))
            failures = observe(trace, rows, failures)
    else:
        check_window(trace)
        summary["server"] = trace["metrics"]
    print(folder.name, json.dumps(summary), flush=True)
    for failure in failures:
        print("miss", json.dumps(failure))
    return not failures and not summary["waiter_error"] and "exception" not in trace


CASES = {"ordinary": (False, False), "active": (True, False),
         "observed": (False, True), "pipelined": (True, True)}


def replay(folder, active_only=False):
    missed = []
    for case, (split, logged) in CASES.items():
        if active_only and not split:
            continue
        if not report(folder / case, split, logged):
            missed.append(case)
    check_timer(folder / "early")
    if missed:
        raise SystemExit("Progress failures retained in " + ", ".join(missed))
    print("Active controls only. Original workload excluded." if active_only else "All workloads passed.")


def capture(folder, active_only):
    from tests.server.admission.metrics import monitor
    folder.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        hook = monitor.build(work)
        probe = busy_probe.build(work)
        for name, (split, logged) in CASES.items():
            if active_only and not split:
                continue
            print(f"Recording {name}", flush=True)
            workload(folder / name, split=split, hook=hook, probe=probe if logged else None)
    with tempfile.TemporaryDirectory() as tmp:
        early = busy_probe.build(Path(tmp), short_timer=True)
        (folder / "early").mkdir()
        timeline.capture(early, folder / "early", "late")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--keep", type=Path, help="new directory for raw client and server records")
    action.add_argument("--replay", type=Path, help="same checks from a saved directory without sockets")
    parser.add_argument("--active-only", action="store_true", help="only split GETs and timer control")
    args = parser.parse_args()
    if not __debug__:
        parser.error("run without -O")
    if args.keep:
        capture(args.keep, args.active_only)
    replay(args.keep or args.replay, args.active_only)
