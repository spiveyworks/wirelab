"""Linux loopback regression for the single-free-slot schedule in WaitingRoom.tla."""
import argparse
from contextlib import ExitStack
import csv
from pathlib import Path
import select
import socket
import sys
import time

from bench.library import memory, process_clock
from comparison.boundary.run import receive
from tests.interop import server
from tests.library.consumers import EXAMPLES, HELLO, request, response
from tests.library.isolation import CAPACITY, FINAL, TIMEOUT, connect, finish

WAITERS = 4
QUIET_SECONDS = 0.1
RECOVERY_SECONDS = 2
LARGE = bytes(range(256)) * 32768


def echo(size, fields=b""):
    return request(b"POST", b"/echo", b"Content-Length: %d\r\n" % size + fields)


def sockets(pid):
    count = 0
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            count += str(fd.readlink()).startswith("socket:[")
        except FileNotFoundError:
            pass  # A runtime can close an unrelated descriptor during the scan.
    return count


def pause_reader(stack, address):
    # Constrain the receive window before connect. Wait for the first byte
    # of an 8 MiB response, then leave it unread while the queue drains.
    peer = stack.enter_context(socket.socket())
    peer.settimeout(TIMEOUT)
    peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
    peer.connect(address)
    reader = stack.enter_context(peer.makefile("rb"))
    peer.sendall(echo(len(LARGE)) + LARGE + FINAL)
    assert peer.recv(1, socket.MSG_PEEK) == b"H"
    return peer, reader


def compete(address, capacity, pid, close_promptly, *, prefix=0):
    with ExitStack() as stack:
        slow, reader = pause_reader(stack, address)
        uploads = []
        for i in range(capacity - 2):
            peer, stream = connect(stack, address)
            data = bytes([i]) + b"\x00\xff"
            peer.sendall(echo(len(data), b"Expect: 100-continue\r\n"))
            receive(stream, 100, b"")
            peer.sendall(data[:-1])
            uploads.append((peer, stream, data))

        owner, first = connect(stack, address)
        owner.sendall(request(b"GET", b"/") + FINAL[:prefix])
        response(first, 200, HELLO)
        pending = {}
        for i in range(WAITERS):
            peer, stream = connect(stack, address)
            data = bytes([i]) + b"\r\nqueued"
            peer.sendall(echo(len(data)) + data + FINAL)
            pending[peer] = (stream, data)
        assert not select.select(list(pending), [], [], QUIET_SECONDS)[0], "served above capacity"
        full = sockets(pid)
        start = time.monotonic()
        owner.sendall(FINAL[prefix:])
        owner.shutdown(socket.SHUT_WR)
        finish(first)
        # In the control each peer returns FIN immediately after reading EOF.
        # Otherwise keep all senders open, including the last one, through
        # the follow-up probe. Admission order is unrestricted.
        while pending:
            left = RECOVERY_SECONDS - (time.monotonic() - start)
            assert left > 0, "queue stalled"
            ready = select.select(list(pending), [], [], left)[0]
            assert ready, "queue stalled"
            for peer in ready:
                peer.settimeout(left)
                stream, data = pending.pop(peer)
                response(stream, 200, data)
                finish(stream)
                if close_promptly:
                    peer.shutdown(socket.SHUT_WR)
        elapsed = time.monotonic() - start
        # A worker leaking the last slot could still have sent every reply.
        probe(address)
        reuse = time.monotonic() - start
        assert reuse < RECOVERY_SECONDS, reuse

        # Nobody was evicted to make room. Verify every byte and successor.
        response(reader, 200, LARGE)
        finish(reader)
        slow.shutdown(socket.SHUT_WR)
        for peer, stream, data in uploads:
            peer.sendall(data[-1:] + FINAL)
            response(stream, 200, data)
            finish(stream)
            peer.shutdown(socket.SHUT_WR)
    return full, round(elapsed * 1000, 3), round(reuse * 1000, 3)


def probe(address):
    with ExitStack() as stack:
        peer, reader = connect(stack, address)
        peer.sendall(FINAL)
        peer.shutdown(socket.SHUT_WR)
        finish(reader)


def measure(name, trials):
    command, port = EXAMPLES[name]
    # The C# listener may retire an idle owner after the same 100 ms that
    # we wait for the queue. Hold its closing GET at the final empty line.
    prefix = len(FINAL) - 2 if name == "csharp" else 0
    if name == "rattle":
        binary = Path(command[0])
        assert binary.read_bytes() == binary.with_suffix(".verdict").read_bytes()
    address = ("127.0.0.1", port)
    with server(command + [str(port)], port) as proc:
        pid = proc.pid
        cpu = process_clock(pid)
        probe(address)
        time.sleep(QUIET_SECONDS)
        idle = sockets(pid)
        for trial in range(1, trials + 1):
            for prompt in (trial % 2 == 0, trial % 2 != 0):
                before = memory(pid, "smaps_rollup", "Rss")
                start = cpu()
                full, elapsed, reuse = compete(address, CAPACITY[name], pid, prompt, prefix=prefix)
                probe(address)
                cost = cpu() - start
                deadline = time.monotonic() + RECOVERY_SECONDS
                while sockets(pid) != idle:
                    assert time.monotonic() < deadline, "socket count did not recover"
                    time.sleep(0.01)
                assert full - idle == CAPACITY[name], (name, full, idle)
                assert proc.poll() is None
                yield dict(server=name, trial=trial, capacity=CAPACITY[name], queued=WAITERS,
                           client_fin="prompt" if prompt else "held",
                           queue_ms=elapsed, reuse_ms=reuse, cpu_ms=round(cost / 1e6, 3),
                           idle_sockets=idle, full_sockets=full, end_sockets=sockets(pid),
                           start_kib=before, end_kib=memory(pid, "smaps_rollup", "Rss"),
                           hwm_kib=memory(pid, "status", "VmHWM"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=4)
    args = parser.parse_args()
    if not __debug__ or args.trials < 1:
        parser.error("use positive trials and run without -O")
    writer = None
    for name in EXAMPLES:
        for row in measure(name, args.trials):
            if writer is None:
                writer = csv.DictWriter(sys.stdout, fieldnames=list(row), lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)


if __name__ == "__main__":
    main()
