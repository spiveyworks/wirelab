"""Controlled changes to the history of two occupied slots and one waiter."""
from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

from tests.library import idle_slots
from tests.library.busy_timeline import Event, MS
from tests.server.admission.busy_gap import validate


def worker(ms, name, value=0, extra=0):
    return Event(ms * MS, 0, 7100, name, value, extra)


class History(TestCase):
    def setUp(self):
        self.enterContext(patch.dict(idle_slots.SLOTS, csharp=2))
        self.miss = dict(index=0, number=1, failed=155 * MS, error="AssertionError(b'')")
        self.trace = dict(mode="busy", policy="cancel-read", clients=[
            dict(port=7100, sends=[MS, 150 * MS], sent=[151 * MS],
                 replies=[120 * MS], failure=self.miss), dict(port=7101)],
            waiter=dict(port=7102, start=10 * MS, connected=11 * MS, sent=12 * MS, received=115 * MS))
        self.rows = [
            worker(0, "accept"), worker(2, "read", 37), worker(3, "resume"),
            worker(4, "respond"), worker(5, "replied"), worker(6, "idle", 6),
            Event(105 * MS, -1, 0, "queued", 0, 0), worker(107, "candidate", 6, 106),
            worker(108, "retire", 6, 6), worker(109, "read_cancel"), worker(110, "shutdown"),
            worker(111, "close"), worker(119, "release"),
            Event(MS, 1, 7101, "accept", 0, 0), Event(110 * MS, 1, 7101, "close", 0, 0),
            Event(111 * MS, 1, 7101, "release", 0, 0),
            Event(112 * MS, 1, 7102, "accept", 0, 0), Event(113 * MS, 1, 7102, "respond", 0, 0),
        ]

    def move(self, port, name, **kw):
        return [replace(e, **kw) if e.port == port and e.name == name else e for e in self.rows]

    def test_handover_can_observe_the_waiter_before_the_watcher(self):
        rows = [replace(e, name="handover") if e.name == "queued" else e for e in self.rows]
        self.assertEqual(validate.pressure(self.trace, rows)["poll_ns"], 105 * MS)
        late = [replace(e, ns=113 * MS) if e.name == "handover" else e for e in rows]
        with self.assertRaises(ValueError):
            validate.pressure(self.trace, late)

    def test_other_slot_can_admit_the_waiter(self):
        poll = validate.pressure(self.trace, reversed(self.rows))
        self.assertEqual(poll["poll_ns"], 105 * MS)
        r = validate.failure(self.trace, reversed(self.rows), self.miss)
        self.assertLess(poll["accept_ns"], r["release"])
        self.assertEqual(r["follow"] - r["received"], 30 * MS)
        self.assertEqual(r["scan"] - r["stamp"], 100)

    def test_must_observe_pressure_before_accept(self):
        for rows in (self.move(0, "queued", ns=MS),
                     self.move(0, "queued", ns=112 * MS),
                     self.move(7101, "release", ns=104 * MS),
                     self.move(7101, "release", ns=114 * MS),
                     self.move(7100, "release", ns=106 * MS),
                     self.rows + [worker(117, "release")],
                     self.move(7101, "close", ns=104 * MS),
                     [replace(e, slot=0) if e.port == 7101 else e for e in self.rows]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                validate.pressure(self.trace, rows)

    def test_only_the_final_wait_counts(self):
        for rows in (self.rows + [worker(108, "resume")],
                     self.rows + [worker(108, "idle", 108)],
                     self.rows + [worker(108, "respond")],
                     self.rows + [worker(108, "replied")],
                     self.move(7100, "replied", ns=7 * MS),
                     self.move(7100, "shutdown", ns=121 * MS)):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                validate.failure(self.trace, rows, self.miss)

    def test_missing_or_misattributed_failure(self):
        for miss in (dict(self.miss, index=1), dict(self.miss, number=2)):
            with self.assertRaises(ValueError):
                validate.failure(self.trace, self.rows, miss)
        with self.assertRaises(ValueError):
            validate.failure(self.trace, self.move(7100, "read_cancel", slot=1), self.miss)
