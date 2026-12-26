"""Compare valid HTTP/1.1 body delivery and reuse on local production HTTP engines."""
import argparse
import http.client
import io
from pathlib import Path
import socket
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from comparison.boundary.histories import histories
from comparison.boundary.sections import check_offers, check_sections, read_fields
from tests.interop import server
from tests.library.boundaries import BODY, MARKER, note_cases
from tests.library.consumers import request

PORTS = {"Kestrel": 18121, "Go": 18122, "Node": 18123, "nginx": 18124,
         "C#": 18125, "Blood": 18126, "Rattle": 18127}
PAYLOAD = b"a\r\n"
REPLACEMENT = b"\xff\x00b"
CHUNKED = b"Transfer-Encoding: chunked\r\n"
TIMEOUT = 6


def examples():
    yield "fixed", b"Content-Length: 3\r\n", PAYLOAD, b"", False
    yield "two chunks", CHUNKED, b"1\r\na\r\n2\r\n\r\n\r\n0\r\n\r\n", b"", False
    yield "extension", CHUNKED, b"3;id=1\r\na\r\n\r\n0\r\n\r\n", b"", False
    for cut in range(len(BODY) + 1):
        yield f"trailer split {cut}", CHUNKED + b"Trailer: X-Note\r\n", BODY[:cut], BODY[cut:], True
    for name, headers, trailers, expected in note_cases():
        yield name, CHUNKED + headers, b"3\r\na\r\n\r\n0\r\n" + trailers + b"\r\n", b"", expected


def read(peer):
    with http.client.HTTPResponse(peer) as reply:
        reply.begin()
        assert reply.version == 11, reply.version
        return reply.status, reply.read(), reply.getheader(MARKER)


def check_origin(engine, port, index, fields, first, last, expect_note, *, reject=False):
    # Read the PUT response first. Successful requests must reuse the socket.
    item = f"/item{index} HTTP/1.1\r\nHost: example.org\r\n".encode("ascii")
    with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer:
        peer.sendall(b"PUT " + item + fields + b"\r\n" + first)
        if last:
            peer.sendall(last)
        if reject:
            with peer.makefile("rb") as reader:
                headers = read_head(reader, 400)
                assert headers.get_all("Content-Length") == ["0"], headers
                assert "Transfer-Encoding" not in headers and MARKER not in headers, headers
                assert headers.get("Connection", "").lower() == "close", headers
                assert reader.read(1) == b"", "expected EOF after rejection"
            # A refused PUT must leave its unique key absent.
            with socket.create_connection(("127.0.0.1", port), TIMEOUT) as fresh:
                fresh.sendall(b"GET " + item + b"Connection: close\r\n\r\n")
                result = read(fresh)[:2]
                assert result == (404, b""), result
            return
        status, _, observed = read(peer)
        assert status == 201, status
        if engine != "nginx":
            expected = "yes" if expect_note else None
            assert observed == expected, (observed, expected)
        peer.sendall(b"GET " + item + b"Connection: close\r\n\r\n")
        result = read(peer)[:2]
        assert result == (200, PAYLOAD), result


def read_head(reader, status, *, last_field=None):
    # Keep one buffered stream across all responses. HTTPResponse.begin()
    # would silently skip 100, which is one of the observations here.
    line = reader.readline()
    assert line.startswith(b"HTTP/1.1 %d " % status) and line.endswith(b"\r\n"), line
    if last_field is None:
        return http.client.parse_headers(reader)
    raw = []
    while True:
        field = reader.readline()
        assert field.endswith(b"\r\n"), field
        raw.append(field)
        if field == b"\r\n":
            break
    assert raw[-2:] == [last_field, b"\r\n"], raw
    return http.client.parse_headers(io.BytesIO(b"".join(raw)))


def receive(reader, status, expected):
    fields = read_head(reader, status)
    if status in (100, 204):
        assert "Transfer-Encoding" not in fields and "Content-Length" not in fields
    elif fields.get_all("Transfer-Encoding") == ["chunked"]:
        assert "Content-Length" not in fields
        body = bytearray()
        while True:
            size_line = reader.readline()
            assert size_line.endswith(b"\r\n"), size_line
            size = int(size_line, 16)
            assert 0 <= size <= len(expected) - len(body), size
            body.extend(reader.read(size))
            assert reader.read(2) == b"\r\n"
            if not size:
                break
        assert body == expected, body
    else:
        assert "Transfer-Encoding" not in fields
        assert fields.get_all("Content-Length") == [str(len(expected))], fields
        data = reader.read(len(expected))
        assert data == expected, (data, expected)
    return fields.get_all(MARKER, [])


def check_pipeline(engine, port):
    for wait in (False, True):
        for trailer in (False, True):
            target = f"/pipeline-{int(wait)}-{int(trailer)}".encode("ascii")
            fields = CHUNKED + b"Trailer: X-Note\r\n" if trailer else b"Content-Length: 3\r\n"
            if wait:
                fields += b"Expect: 100-continue\r\n"
            head = request(b"PUT", target, fields)
            get = request(b"GET", target, b"Connection: close\r\n")
            batch = (BODY if trailer else PAYLOAD) + get
            try:
                with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
                    if wait:
                        peer.sendall(head)
                        assert receive(reader, 100, b"") == []
                        peer.sendall(batch)
                    else:
                        peer.sendall(head + batch)
                    marker = receive(reader, 201, b"")
                    if engine != "nginx":
                        assert marker == (["yes"] if trailer else []), marker
                    assert receive(reader, 200, PAYLOAD) == []
                    assert reader.read(1) == b"", "expected EOF after the second final response"
            except Exception as error:
                raise RuntimeError(f"{engine} pipeline {wait=} {trailer=}") from error
    print(engine, "4 pipelines passed, including 2 with 100 Continue", flush=True)


def check_bodyless(engine, port):
    observed = []
    for method, conditional in ((b"HEAD", False), (b"GET", True), (b"HEAD", True)):
        target = f"/metadata-{method.decode()}-{int(conditional)}".encode("ascii")
        condition = b"If-None-Match: *\r\n" if conditional else b""
        status = 304 if conditional else 200
        batch = (request(b"PUT", target, b"Content-Length: 3\r\n") + PAYLOAD +
                 request(method, target, condition) + request(b"GET", target, b"Connection: close\r\n"))
        try:
            with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
                peer.sendall(batch)
                assert receive(reader, 201, b"") == []
                fields = read_head(reader, status)
                assert MARKER not in fields
                # RFC 9110 §8.6 allows omission or the equivalent GET length.
                # None of these applications uses a transfer coding for GET.
                assert "Transfer-Encoding" not in fields
                lengths = fields.get_all("Content-Length", [])
                assert lengths in ([], [str(len(PAYLOAD))]), fields
                observed.append(lengths[0] if lengths else "absent")
                # Read the next status immediately, even with a nonzero length.
                assert receive(reader, 200, PAYLOAD) == []
                assert reader.read(1) == b""
        except Exception as error:
            raise RuntimeError(f"{engine} {method!r} {status}") from error
    print(engine, "HEAD 200 / GET 304 / HEAD 304 Content-Length", observed, flush=True)


# Cover zero and both sides of decimal width changes. Each case ends with
# an exact GET after a 205, including when the stored value is empty.
LENGTHS = (0, 1, *(n for k in range(1, 6) for n in (10**k - 1, 10**k)))
LIBRARIES = {"C#", "Blood", "Rattle"}


LINKS = (b'</a>; rel=first; title="a,b"', b'</b>; rel=last; title="c:d"')


def check_links(engine, port):
    # RFC 9110 §§5.2–5.5. A list may be combined in order, but the comma
    # in the first quoted title is data. Accept only this fixture's forms.
    observations = set()
    captures = []
    for methods in ((b"GET", b"HEAD"), (b"HEAD", b"GET")):
        batch = request(methods[0], b"/control/links") + request(
            methods[1], b"/control/links", b"Connection: close\r\n")
        with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
            peer.sendall(batch)
            wire = reader.read()
        reader = io.BytesIO(wire)
        expected = bytearray()
        for method in methods:
            assert reader.readline().startswith(b"HTTP/1.1 200 "), engine
            raw, block = read_fields(reader)
            expected.extend(block)
            links = tuple(v.strip(b" \t") for v in raw[b"link"])
            assert links in (LINKS, (b", ".join(LINKS),), (b",".join(LINKS),)), links
            [label] = raw[b"x-label"]
            assert label.strip(b" \t") == b"red:blue", label
            if engine in LIBRARIES:
                assert raw[b"link"] == [b" " + value for value in LINKS]
                assert label == b"   red:blue  "
            observations.add((len(links), label))
            assert b"transfer-encoding" not in raw
            lengths = [v.strip() for v in raw.get(b"content-length", [])]
            assert lengths == [b"3"] or (method == b"HEAD" and not lengths), lengths
            if method == b"GET":
                assert reader.read(3) == b"abc"
                expected.extend(b"200 3\nabc")
            else:
                expected.extend(b"200 0\n")
        assert reader.read(1) == b""
        captures.append(([method.decode("ascii") for method in methods], wire, bytes(expected)))
    print(engine, "2 Link pipelines passed. Occurrences and raw X-Label after colon", sorted(observations))
    return captures


def read_length(reader, engine, status, data, *, head=False):
    # Compare the exact bytes of the modeled field and terminating blank line.
    size = str(len(data))
    field = b"Content-Length: " + size.encode("ascii") + b"\r\n" if engine in LIBRARIES else None
    fields = read_head(reader, status, last_field=field)
    lengths = fields.get_all("Content-Length", [])
    codings = fields.get_all("Transfer-Encoding", [])
    if head and not lengths:
        assert not codings
        return "absent", fields.keys()
    if status == 205 and codings:
        # RFC 9112 §7.1. The zero-size chunk occupies five bytes here.
        assert not lengths and codings == ["chunked"] and not data
        assert reader.read(5) == b"0\r\n\r\n"
        return "chunked", fields.keys()
    assert not codings and lengths == [size], (codings, lengths, size)
    if not head:
        assert reader.read(len(data)) == data
    return "length", fields.keys()


def check_empty_trailers(engine, port):
    # RFC 9112 §§7.1–7.1.2. No nonempty chunks are required for a trailer.
    for present in (False, True):
        key = f"/empty-{int(present)}".encode("ascii")
        note = b"X-Note: end\r\n" if present else b""
        batch = (request(b"PUT", key, CHUNKED + b"Trailer: X-Note\r\n") +
                 b"0\r\n" + note + b"\r\n" + request(b"GET", key, b"Connection: close\r\n"))
        with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
            peer.sendall(batch)
            marker = receive(reader, 201, b"")
            if engine != "nginx":
                assert marker == (["yes"] if present else []), (engine, marker)
            read_length(reader, engine, 200, b"")
            assert reader.read(1) == b""
    print(engine, "2 empty chunked PUT pipelines passed", flush=True)


def check_lengths(engine, port):
    observed = set()
    captures = []
    for size in LENGTHS:
        key = f"/length-{size}".encode("ascii")
        data = (bytes(range(256)) * ((size + 255) // 256))[:size]
        batch = (request(b"PUT", key, b"Content-Length: %d\r\n" % size) + data +
                 request(b"HEAD", key) + request(b"GET", key) +
                 request(b"GET", b"/control/reset") +
                 request(b"GET", key, b"Connection: close\r\n"))
        try:
            with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
                peer.sendall(batch)
                assert receive(reader, 201, b"") == []
                # The last GET closes the connection. Preserve the next four
                # responses verbatim, including both sets of GET payload bytes.
                wire = reader.read()
                stream = io.BytesIO(wire)
                head, metadata = read_length(stream, engine, 200, data, head=True)
                _, first = read_length(stream, engine, 200, data)
                reset, empty = read_length(stream, engine, 205, b"")
                body_start = stream.tell() - (5 if reset == "chunked" else 0)
                _, last = read_length(stream, engine, 200, data)
                assert stream.read(1) == b""
                if size == 10:
                    # Report every occurrence. Extra fields are application and
                    # engine choices, so field counts are observations only.
                    for label, fields in zip(("HEAD", "GET", "205", "closing GET"),
                                             (metadata, first, empty, last), strict=True):
                        print(engine, label, len(fields), "fields", ", ".join(fields))
                captures.append((wire, data, body_start, reset))
                observed.add((head, reset))
        except Exception as error:
            raise RuntimeError(f"{engine} failed length {size}") from error
    print(engine, len(LENGTHS), "length pipelines passed. HEAD and 205 framing", sorted(observed), flush=True)
    return captures


def check_replacement(engine, port):
    # Both reads have status 200 and length 3. Only the bytes distinguish
    # a stale read. Swap the encodings to catch a leaked trailer as well.
    for chunked_first in (False, True):
        target = f"/replace-{int(chunked_first)}".encode("ascii")

        def put(data, chunked):
            if chunked:
                return (request(b"PUT", target, CHUNKED + b"Trailer: X-Note\r\n") +
                        b"3\r\n" + data + b"\r\n0\r\nX-Note:end\r\n\r\n")
            return request(b"PUT", target, b"Content-Length: 3\r\n") + data

        batch = (put(PAYLOAD, chunked_first) + request(b"GET", target) +
                 put(REPLACEMENT, not chunked_first) + request(b"GET", target, b"Connection: close\r\n"))
        try:
            with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
                peer.sendall(batch)
                for status, value, chunked in ((201, PAYLOAD, chunked_first), (204, REPLACEMENT, not chunked_first)):
                    marker = receive(reader, status, b"")
                    if engine != "nginx":
                        assert marker == (["yes"] if chunked else []), marker
                    assert receive(reader, 200, value) == []
                assert reader.read(1) == b""
        except Exception as error:
            raise RuntimeError(f"{engine} replacement {chunked_first=}") from error
    print(engine, "2 pipelines returned the original and replacement bytes in order", flush=True)


def check_history(port, rows):
    batch = bytearray()
    for i, (method, target, data, _, _) in enumerate(rows):
        fields = b"Content-Length: %d\r\n" % len(data) if method == b"PUT" else b""
        if i + 1 == len(rows):
            fields += b"Connection: close\r\n"
        batch.extend(request(method, target, fields) + data)

    with socket.create_connection(("127.0.0.1", port), TIMEOUT) as peer, peer.makefile("rb") as reader:
        peer.sendall(batch)
        for _, _, _, status, expected in rows:
            assert receive(reader, status, expected) == []
        assert reader.read(1) == b""


def nginx_command(binary, prefix, port):
    (prefix / "items").mkdir()
    (prefix / "logs").mkdir()
    config = prefix / "nginx.conf"
    config.write_text(f"""daemon off;
master_process off;
error_log stderr warn;
events {{}}
http {{
    access_log off;
    server {{
        listen 127.0.0.1:{port};
        root items;
        location = /control/tails/names {{
            add_header Trailer X-Zone;
            add_header Trailer X-Note;
            add_trailer X-Zone west;
            add_trailer X-Note "red, blue";
            add_trailer x-zone east;
            return 200 "abc";
        }}
        location = /control/tails/body {{
            add_header Trailer X-Note;
            add_header X-Note start;
            add_trailer X-Note end;
            return 200 "abc";
        }}
        location = /control/tails/empty {{
            add_header Trailer X-Note;
            add_header X-Note start;
            add_trailer X-Note end;
            return 200 "";
        }}
        location = /control/links {{
            add_header X-Label "  red:blue  ";
            add_header Link '</a>; rel=first; title="a,b"';
            add_header Link '</b>; rel=last; title="c:d"';
            return 200 "abc";
        }}
        location = /control/reset {{ return 205; }}
        location / {{ dav_methods PUT; }}
    }}
}}
""")
    return [str(binary.resolve()), "-p", str(prefix) + "/", "-c", str(config)]


def programs(work, go_origin=None, nginx=None, libraries=True):
    commands = {}
    if go_origin and nginx:
        commands.update({
            "Kestrel": ["dotnet", str(HERE / "kestrel/bin/Release/net11.0/Origin.dll"), str(PORTS["Kestrel"])],
            "Go": [str(go_origin.resolve()), str(PORTS["Go"])],
            "Node": ["node", str(HERE / "origin.mjs"), str(PORTS["Node"])],
            "nginx": nginx_command(nginx, work, PORTS["nginx"]),
        })
    if libraries:
        commands.update({
            "C#": ["dotnet", str(HERE / "csharp/bin/Release/net11.0/Store.dll"), str(PORTS["C#"])],
            "Blood": [str(HERE / "blood/store"), str(PORTS["Blood"])],
            "Rattle": [str(ROOT / "src/rattle/bazel-bin/store"), str(PORTS["Rattle"])],
        })
    return commands


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nginx", type=Path)
    parser.add_argument("--go-origin", type=Path)
    parser.add_argument("--replay-clients", action="store_true", help="replay captured response bytes to each native client")
    parser.add_argument("--histories", action="store_true", help="check and replay the Lean two-key pipelines")
    parser.add_argument("--offers", action="store_true", help="check and replay TLC trailer offer pairs")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--include-libraries", action="store_true", help="also exercise the three project stores")
    group.add_argument("--libraries-only", action="store_true", help="exercise only the three project stores")
    args = parser.parse_args()
    if not __debug__:
        parser.error("run without -O to enable checks")
    if not args.libraries_only and not (args.nginx and args.go_origin):
        parser.error("supply --nginx and --go-origin for the production comparison")
    with tempfile.TemporaryDirectory() as work:
        commands = programs(Path(work)) if args.libraries_only else programs(
            Path(work), args.go_origin, args.nginx, args.include_libraries)
        subprocess.run(["dotnet", "--list-runtimes"], check=True)
        if not args.libraries_only:
            for command in (["go", "version", str(args.go_origin)], ["node", "--version"], [str(args.nginx.resolve()), "-v"]):
                subprocess.run(command, check=True)
        cases = list(examples())
        sequences = histories() if args.histories else []
        if args.offers:
            from tla.offers import offer_cases
            offers = offer_cases()
        for engine, command in commands.items():
            port = PORTS[engine]
            accepted = 0
            with server(command, port):
                for index, (case, *parts) in enumerate(cases):
                    # A valid extension still violates the C# request policy (spec/EXTENSIONS.md).
                    reject = engine == "C#" and case == "extension"
                    try:
                        check_origin(engine, port, index, *parts, reject=reject)
                    except Exception as error:
                        raise RuntimeError(f"{engine} failed {case}") from error
                    if reject:
                        print(engine, case, "PUT 400 and close, then GET 404 on a fresh connection", flush=True)
                    else:
                        accepted += 1
                check_pipeline(engine, port)
                check_replacement(engine, port)
                check_bodyless(engine, port)
                captures = check_lengths(engine, port)
                check_empty_trailers(engine, port)
                links = check_links(engine, port)
                sections = check_sections(engine, port, TIMEOUT, library=engine in LIBRARIES)
                if args.offers:
                    policy = "offered" if engine in LIBRARIES else "never" if engine == "Kestrel" else "always"
                    sections.extend(check_offers(engine, port, TIMEOUT, offers, policy))
                for index, rows in enumerate(sequences):
                    try:
                        check_history(port, rows)
                    except Exception as error:
                        raise RuntimeError(f"{engine} failed history {index}") from error
                if sequences:
                    print(engine, len(sequences), "eight-request Lean histories passed", flush=True)
            if args.replay_clients:
                from comparison.boundary.replay import replay, replay_fields, replay_sections
                replay(engine, captures, TIMEOUT)
                replay_fields(engine, links, TIMEOUT)
                replay_sections(engine, sections, TIMEOUT)
            note = "trailer unobserved" if engine == "nginx" else "trailer presence and absence checked"
            print(engine, accepted, "PUT 201 then GET 200 with exact three bytes,", note, flush=True)


if __name__ == "__main__":
    main()
