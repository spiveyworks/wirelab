"""Replay idle retirement and the busy client separately (#115)."""
import argparse
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from tests.interop import server
from tests.library import idle_slots as clients
from tests.server.admission.busy_probe import ROOT, build

CONTROLS = ("stale", "race", "late", "split", "defer")
MS = 1_000_000


@dataclass(frozen=True)
class Event:
    ns: int
    slot: int
    port: int
    name: str
    value: int
    extra: int


def events(path):
    # The timestamp is sampled before logging. Different threads can publish
    # in the opposite order. Read the log only after the server exits.
    for line in path.read_text().splitlines():
        if line.startswith("busy "):
            _, ns, slot, port, name, value, extra = line.split()
            yield Event(int(ns), int(slot), int(port), name, int(value), int(extra))


def until(log, port, name):
    end = time.monotonic() + 10
    while time.monotonic() < end:
        if f" {port} {name} " in log.read_text():
            return
        time.sleep(.001)
    raise TimeoutError(f"missing {name} for {port}")


def controlled(port, mode, log, trace):
    # The one-slot controls only change the ordering. The busy schedule
    # below keeps its 128 slots and its original number of exchanges.
    with closing(clients.Client(port)) as old:
        peer = old.peer.getsockname()[1]
        row = dict(port=peer, sends=[], replies=[])
        trace["clients"] = [row]

        def exchange():
            row["sends"].append(time.monotonic_ns())
            old.get()
            row["replies"].append(time.monotonic_ns())

        exchange()
        with closing(clients.Client(port)) as waiter:
            trace["waiter"] = dict(port=waiter.peer.getsockname()[1])
            waiter.peer.sendall(clients.GET)
            until(log, peer, "candidate")
            if mode == "split":
                row["sends"].append(time.monotonic_ns())
                old.peer.sendall(clients.GET[:1])
                # Hold back the suffix until the watcher has cancelled the
                # selected read and its worker has cleared the old stamp.
                until(log, peer, "cancelled")
                until(log, peer, "resume_after_cancel")
                row["suffix"] = time.monotonic_ns()
                old.get(clients.GET[1:])
                row["replies"].append(time.monotonic_ns())
            elif mode != "late":
                exchange()
            if mode != "late":
                if mode == "stale":
                    until(log, peer, "reject")
                if mode == "defer":
                    until(log, peer, "cancelled")
                exchange()
            else:
                until(log, peer, "close")
                try:
                    exchange()
                except (AssertionError, OSError) as error:
                    trace["first"] = dict(index=0, number=len(row["replies"]),
                                          failed=time.monotonic_ns(), error=repr(error))
                else:
                    raise AssertionError("retired connection unexpectedly answered")
            old.close()
            waiter.reply()


def capture(app, folder, mode):
    port = clients.EXAMPLES["csharp"][1]
    slots = 1 if mode in CONTROLS else clients.SLOTS["csharp"]
    trace = dict(mode=mode, policy="cancel-read", controls=CONTROLS)
    log = folder / f"{mode}.log"
    with log.open("x") as output:
        try:
            with server(["dotnet", app, str(port), str(slots)], port,
                        env=dict(os.environ, HTTP11_BUSY_CASE=mode), stderr=output):
                if mode in CONTROLS:
                    controlled(port, mode, log, trace)
                else:
                    clients.busy(port, slots, trace=trace)
        finally:
            with (folder / f"{mode}.json").open("x") as report:
                json.dump(trace, report)


def one(rows, name):
    matches = [e for e in rows if e.name == name]
    if len(matches) != 1:
        raise ValueError(f"expected one {name}, got {len(matches)}")
    return matches[0]


def ordered(*times):
    if list(times) != sorted(times):
        raise ValueError(f"unexpected event order {times}")


def connection(rows, capacity):
    accepted = one(rows, "accept")
    if not 0 <= accepted.slot < capacity or any(e.slot != accepted.slot or e.ns < accepted.ns for e in rows):
        raise ValueError("ambiguous connection identity")
    return accepted


class EarlyRetirement(ValueError):
    """An otherwise consistent selection missed the 100-tick floor."""


def decision(rows, polls):
    candidate = one(rows, "candidate")
    cas, = [e for e in rows if e.name in ("reject", "retire")]
    mark, = [e for e in rows if e.name == "idle" and e.value == candidate.value and e.ns <= candidate.ns]
    scan = candidate.extra
    poll = max(p for p in polls if p <= candidate.ns)
    ordered(mark.ns, poll, candidate.ns, cas.ns)
    if not mark.ns // MS == mark.value == cas.value or not (
            poll // MS <= scan <= candidate.ns // MS):
        raise ValueError("inconsistent stamp or scan")
    if (cas.extra == cas.value) != (cas.name == "retire"):
        raise ValueError("decision disagrees with CompareExchange")
    # A successful exchange requires the selected mark to be current.
    # After candidate, the CAS can precede its own log entry on another thread.
    if cas.name == "retire" and any(
            e.name in ("resume", "idle") and mark.ns < e.ns < candidate.ns for e in rows):
        raise ValueError("selected idle interval already ended")
    if scan - mark.value < clients.IDLE_MS:
        raise EarlyRetirement(f"{cas.name} after {scan - mark.value} whole ticks")
    return mark, poll, candidate, cas


def exchange(rows, client, index):
    # These clients wait for each complete GET reply before sending again.
    # A GET can span several reads. Only the first read ends the idle wait.
    responses = [e.ns for e in rows if e.name == "respond"]
    writes = [e.ns for e in rows if e.name == "replied"]
    sent, received = client["sends"][index], client["replies"][index]
    start = responses[index]
    read, = [e.ns for e in rows if e.name == "read" and e.value > 0 and sent <= e.ns <= start]
    resume, = [e.ns for e in rows if e.name == "resume" and read <= e.ns <= start]
    ordered(sent, read, resume, start, received)
    ordered(start, writes[index])
    return dict(send=sent, read=read, resume=resume, respond=start, replied=writes[index], received=received)


def exchanges(peer):
    """Yield each connection and its slice of the logical client's requests."""
    port, begin = peer["port"], 0
    total = len(peer["sends"])
    for number, next_port in peer.get("reconnected", []):
        # The closing reply still belongs to the old socket.
        if not begin <= number < total:
            raise ValueError("invalid reconnect order")
        yield port, slice(begin, number + 1)
        port, begin = next_port, number + 1
    if begin < total:
        yield port, slice(begin, total)


def inspect(trace, log):
    mode = trace["mode"]
    peers = trace["clients"]
    capacity = clients.SLOTS["csharp"] if mode == "busy" else 1
    waiter = trace["waiter"]
    if len(peers) != capacity or len({p["port"] for p in peers} | {waiter["port"]}) != capacity + 1:
        raise ValueError("missing or duplicate peer")
    groups = defaultdict(list)
    for e in sorted(log, key=lambda e: e.ns):
        groups[e.port].append(e)
    waiting = groups[waiter["port"]]
    admitted = connection(waiting, capacity)
    ordered(admitted.ns, one(waiting, "respond").ns)
    failure = trace.get("first")
    if mode == "busy":
        ordered(waiter["start"], waiter["connected"], waiter["sent"], waiter["received"])
        ordered(waiter["start"], admitted.ns, one(waiting, "respond").ns, waiter["received"])
        if not failure:
            seen = {waiter["port"]}
            for peer in peers:
                if not len(peer["sends"]) == len(peer["replies"]) == 41:
                    raise ValueError("incomplete busy schedule")
                for port, span in exchanges(peer):
                    if port in seen:
                        raise ValueError("duplicate busy connection")
                    seen.add(port)
                    entries = groups[port]
                    connection(entries, capacity)
                    if sum(e.name == "replied" for e in entries) != span.stop - span.start:
                        raise ValueError("incomplete busy schedule")
            return dict(mode=mode, completed=capacity * 41, waiter_ns=waiter["received"] - waiter["start"])
        for peer in peers:
            connection(groups[peer["port"]], capacity)

    protected = mode in ("split", "defer") or (mode == "race" and trace.get("policy") == "cancel-read")
    if mode == "stale" or protected:
        assert not failure
        index, number = 0, 2
    else:
        index, number = failure["index"], failure["number"]
        assert 0 <= index < capacity and 1 <= number <= 40
        assert failure["error"] == "AssertionError(b'')", failure
        if mode in CONTROLS:
            assert number == {"late": 1, "race": 2}[mode]
    client = peers[index]
    assert len(client["sends"]) == number + 1
    assert len(client["replies"]) == number + (mode == "stale" or protected)
    rows = groups[client["port"]]
    accepted = connection(rows, capacity)
    previous = exchange(rows, client, number - 1)
    follow = client["sends"][number]
    ordered(previous["received"], follow)
    polls = [e.ns for e in groups[0] if e.name == "queued" and e.slot == -1]
    mark, poll, candidate, cas = decision(rows, polls)
    close, release = one(rows, "close").ns, one(rows, "release").ns
    ordered(previous["replied"], close, release)
    result = dict(mode=mode, index=index, number=number, port=accepted.port, slot=accepted.slot,
                  mark=mark.ns, stamp=mark.value, poll=poll, scan=candidate.extra,
                  candidate=candidate.ns, decision=cas.name, observed=cas.extra, decision_ns=cas.ns,
                  **previous, follow=follow, close=close, release=release, waiter_accept=admitted.ns)
    if mode in CONTROLS:
        ordered(release, admitted.ns)
    else:
        ordered(waiter["start"], poll, admitted.ns)
    if mode == "stale":
        assert cas.name == "reject" and not any(e.name == "shutdown" for e in rows)
        newer, = [e for e in rows if e.name == "idle" and previous["replied"] <= e.ns <= cas.ns]
        assert newer.ns // MS == newer.value == cas.extra >= candidate.extra
        ordered(candidate.ns, previous["send"], previous["replied"], newer.ns, cas.ns,
                follow, exchange(rows, client, number)["replied"], close)
        return dict(result, fresh=newer.ns)

    assert cas.name == "retire"
    if protected:
        cancelled = one(rows, "cancelled").ns
        assert not any(e.name in ("shutdown", "read_cancel") for e in rows)
        ordered(candidate.ns, previous["send"], previous["read"], cas.ns, previous["resume"])
        ordered(previous["replied"], exchange(rows, client, number)["replied"], close)
        if mode == "defer":
            fresh, = [e for e in rows if e.name == "idle" and previous["replied"] <= e.ns <= cancelled]
            ordered(previous["replied"], fresh.ns, cancelled, follow)
            result["fresh"] = fresh.ns
        else:
            ordered(cas.ns, cancelled, previous["resume"])
        if mode == "split":
            first, = [e for e in rows if e.ns == previous["read"] and e.name == "read"]
            assert first.value == 1
            ordered(previous["resume"], client["suffix"], previous["respond"])
            result["suffix"] = client["suffix"]
        return dict(result, cancelled=cancelled)

    shutdown = one(rows, "shutdown").ns
    eof = failure["failed"]
    ordered(follow, eof)
    ordered(cas.ns, shutdown)
    if "sent" in client:
        completed = client["sent"][number - 1]
        ordered(follow, completed, eof)
        result["sent"] = completed
    if mode == "race":
        ordered(candidate.ns, previous["send"], previous["read"], cas.ns, shutdown,
                previous["resume"], close, follow)
    elif mode == "late":
        ordered(previous["replied"], mark.ns, shutdown, close, follow)
    cancelled = trace.get("policy") == "cancel-read"
    if cancelled:
        empty = one(rows, "read_cancel")
        ordered(cas.ns, empty.ns, shutdown)
        result["read_cancel"] = empty.ns
    else:
        empty = one([e for e in rows if e.value == 0], "read")
        result["read_zero"] = empty.ns
    ordered(previous["replied"], empty.ns, close)
    ordered(candidate.ns, empty.ns)
    if any(e.name == "read" and e.value > 0 and e.ns > previous["read"] for e in rows):
        raise ValueError("additional request bytes require separate analysis")
    return dict(result, shutdown=shutdown, eof=eof)


def prove(work, results):
    shutil.copy(ROOT / "lean/BusyTimeline.lean", work)
    replay = ["import BusyTimeline", "open BusyTimeline"]
    for r in results:
        if "mark" not in r:
            continue
        # Only validated nonnegative integers enter the generated Lean source.
        if any(type(n) is not int or n < 0 for k, n in r.items() if k not in ("mode", "decision")):
            raise ValueError("invalid replay observation")
        name = r["mode"]
        stamp, scan = r["stamp"], r["scan"]
        mark, before = r["mark"], r["candidate"]
        replay.append(f"def age_{name} := elapsed {stamp} {scan} {mark} {before} "
                      "(by decide) (by decide) (by decide)")
        if name == "stale":
            replay.append(f"def fresh := stale {stamp} {scan} {r['observed']} (by decide) (by decide)")
        elif "eof" in r and before <= r["eof"] <= r["send"] + 99 * MS:
            replay.append(f"def prior_{name} := previousWait {mark} {before} {r['send']} {r['eof']} "
                          f"age_{name} (by decide) (by decide)")
    (work / "Replay.lean").write_text("\n".join(replay) + "\n")
    for name in ("BusyTimeline", "Replay"):
        proc = subprocess.run(["lean", "-o", name + ".olean", name + ".lean"], cwd=work,
                              env=dict(os.environ, LEAN_PATH=str(work)), text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=120)
        if proc.returncode or "sorryAx" in proc.stdout:
            raise RuntimeError(proc.stdout)
    print("Lean checked", ", ".join(line.split()[1] for line in replay[2:]), flush=True)


def replay(folder, *, controls_only=False):
    results = []
    # #115 records predate the split control. Keep them replayable.
    record = json.loads((folder / "stale.json").read_text())
    policy = record.get("policy")
    if policy is None:
        controls = ("stale", "race", "late")
    elif policy == "cancel-read":
        controls = CONTROLS if "controls" in record else ("stale", "race", "late", "split")
    else:
        raise ValueError("unknown idle read policy")
    for mode in (controls if controls_only else (*controls, "busy")):
        trace = json.loads((folder / f"{mode}.json").read_text())
        assert trace["mode"] == mode and trace.get("policy") == policy
        if "controls" in record:
            assert tuple(trace["controls"]) == controls
        result = inspect(trace, events(folder / f"{mode}.log"))
        print(json.dumps(result), flush=True)
        results.append(result)
    with tempfile.TemporaryDirectory() as work:
        prove(Path(work), results)
    if controls_only:
        print(f"Checked {len(controls)} controls. Busy schedule excluded.")
    elif "eof" in results[-1]:
        raise SystemExit("Busy schedule failed with EOF. Trace verified, failure retained.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--keep", type=Path, help="new capture directory")
    action.add_argument("--replay", type=Path, help="check a saved capture without sockets")
    parser.add_argument("--controls-only", action="store_true", help="check deterministic orderings separately")
    args = parser.parse_args()
    if args.replay:
        return replay(args.replay, controls_only=args.controls_only)
    args.keep.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as work:
        app = build(Path(work))
        for mode in CONTROLS:
            capture(app, args.keep, mode)
        if args.controls_only:
            return replay(args.keep, controls_only=True)
        try:
            capture(app, args.keep, "busy")
        except (AssertionError, OSError):
            replay(args.keep)
            raise
    replay(args.keep)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("run without -O")
    main()
