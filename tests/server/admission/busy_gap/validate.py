"""Check listener pressure and attribute individual failed follow-ups (#147)."""
from collections import defaultdict

from tests.library import busy_timeline as timeline, idle_slots


def pressure(trace, rows):
    """Find a positive poll bracketed by live incumbents and the waiter's accept."""
    capacity = idle_slots.SLOTS["csharp"]
    clients, waiter = trace["clients"], trace["waiter"]
    ports = {p["port"] for p in clients}
    if len(clients) != capacity or len(ports) != capacity or waiter["port"] in ports:
        raise ValueError("missing or duplicate client")
    groups = defaultdict(list)
    for row in rows:
        groups[row.port].append(row)

    waiting = groups[waiter["port"]]
    accepted = timeline.connection(waiting, capacity)
    timeline.ordered(waiter["start"], waiter["connected"], waiter["sent"], waiter["received"])
    timeline.ordered(waiter["start"], accepted.ns, timeline.one(waiting, "respond").ns,
                     waiter["received"])
    polls = [e.ns for e in groups[0] if e.name in ("queued", "handover") and e.slot == -1
             and waiter["start"] <= e.ns < accepted.ns]
    if not polls:
        raise ValueError("no positive queue observation during admission")
    poll = min(polls)
    owners = set()
    for port in ports:
        own = groups[port]
        start = timeline.connection(own, capacity)
        if start.slot in owners or start.ns >= poll:
            raise ValueError("expected distinct incumbent slots at the poll")
        owners.add(start.slot)
        # A watcher can log a stale selection. The worker itself records
        # send shutdown before releasing the slot. Require both endpoints.
        close = timeline.one(own, "close").ns
        released = timeline.one(own, "release").ns
        if not poll < close <= released:
            raise ValueError("missing live incumbent at the poll")
        if start.slot == accepted.slot:
            timeline.ordered(released, accepted.ns)
    return dict(poll_ns=poll, accept_ns=accepted.ns, slot=accepted.slot, slots=capacity)


def failure(trace, rows, failure):
    """Only a retirement of this socket's final wait can account for its EOF."""
    if trace["mode"] != "busy" or trace["policy"] != "cancel-read":
        raise ValueError("expected a busy idle-read trace")
    index = failure["index"]
    if not 0 <= index < len(trace["clients"]) or trace["clients"][index].get("failure") != failure:
        raise ValueError("failure belongs to a different client")
    rows = sorted(rows, key=lambda e: e.ns)
    try:
        result = timeline.inspect(dict(trace, first=failure), rows)
    except (AssertionError, IndexError, KeyError) as error:
        raise ValueError("incomplete busy EOF observation") from error
    own = [e for e in rows if e.port == result["port"]]
    final_wait(own, result["mark"], result["number"])
    timeline.ordered(*(result[k] for k in ("replied", "mark", "poll", "candidate", "decision_ns",
                                           "read_cancel", "shutdown", "close", "release")))
    return result


def final_wait(own, mark, completed):
    """Required even when the selection is the altered early-timer control."""
    for name in ("respond", "replied"):
        if sum(e.name == name for e in own) != completed:
            raise ValueError("dispatch count disagrees with verified replies")
    if any(e.name in ("idle", "resume") and e.ns > mark for e in own):
        raise ValueError("selected wait changed during retirement")
