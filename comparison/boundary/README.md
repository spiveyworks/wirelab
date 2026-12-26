[Specification guide](../../spec) / **Production comparison**

# Where does the next HTTP/1.1 message begin?

[Trailers](#what-we-observed) · [Pipelining](#four-pipelined-cases) · [Replacing a resource](#does-the-second-get-see-the-replacement) · [HEAD and 304](#when-a-length-does-not-count-body-bytes) · [205 and client replay](#two-ways-to-send-an-empty-205) · [Field counts](#does-closing-a-connection-cost-a-field) · [Field order and whitespace](#what-happens-to-spaces-and-repeated-fields) · [Response trailers](#can-the-server-send-response-trailers) · [Offer changes](#can-an-offer-carry-over-to-the-next-get) · [Declared names](#what-does-the-comma-separate) · [Empty PUT](#can-an-empty-put-carry-a-trailer) · [Run locally](#reproduce-the-run)

[Can a second connection finish during a paused upload?](../../spec/CONNECTIONS.md) All seven servers also passed a separate two-client schedule. It is excluded from the counts below.

**595 live cases** across seven servers. Each passed 85 cases covering 35 sequential exchanges, four two-request pipelines, two replacement pipelines, three HEAD and 304 pipelines, 12 length pipelines, two empty chunked PUTs, two repeated-field pipelines, four response trailer pipelines, four trailer offer pairs, one multi-name declaration pipeline and 16 eight-request histories. The storage tests use PUT and GET on a new URL. We check response order, framing and **which version of the bytes** comes back.

The [CPU and memory comparison](../../bench/LIBRARY.md) measures the same applications serving the repeated Link fields.

## What we observed

The table records the original comparison. The current [C# request policy](../../spec/EXTENSIONS.md) rejects chunk extensions. The C# run now checks 34 successful PUT/GET pairs and one empty 400 response followed by connection close for `3;id=1`. A GET on a fresh connection must return 404 for the rejected PUT's key.

The table isolates the first 35 cases. They check whether an application can distinguish an actual trailer from a similarly named initial field or an announcement.

| HTTP engine | Application used | Correct payload and successor | Trailer signal from the handler |
| --- | --- | ---: | --- |
| Kestrel · ASP.NET Core 11.0.1 | [ASP.NET Core handler](kestrel/Program.cs) | 35/35 | 28 present, 7 absent via `GetTrailer` |
| Go 1.27.5 · net/http | [Go handler](origin.go) | 35/35 | 28 present, 7 absent via `Request.Trailer` |
| Node v24.22.3 · node:http | [Node handler](origin.mjs) | 35/35 | 28 present, 7 absent via `request.trailers` |
| nginx 1.31.12 | [WebDAV PUT](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/modules/ngx_http_dav_module.c#L173-L179) and static GET | 35/35 | Unobserved through this fixture |
| Project C# · .NET 11 | [C# store](csharp/Program.cs) | 35/35 | 28 present, 7 absent |
| Project Blood · 0.0.19 | [Blood store](blood/main.blood) | 35/35 | 28 present, 7 absent |
| Project native Rattle | [Rattle store](../../src/rattle/examples/store.rs) | 35/35 | 28 present, 7 absent |

Six handlers checked for an `X-Note` trailer with the exact value `end` **after reading the body to completion**. Each returned `X-Observed-Note: yes` for all 28 matches and omitted it for all seven other cases. The WebDAV fixture gives us no way to observe the trailer. A successful GET only demonstrates that nginx stored the right bytes and could read another request.

## What went over the wire

Each of these 35 cases uses a fresh TCP connection and two HTTP/1.1 exchanges. The [driver](run.py) waits for the first response before sending GET. It has no connection pool or reconnect logic.

| Body encoding | Cases | Why include it? |
| --- | ---: | --- |
| `Content-Length: 3` | 1 | Establish the expected content without chunk framing. |
| Two chunks containing `a` and `\r\n` | 1 | The entire second chunk looks like a delimiter. |
| One chunk with a valid `;id=1` extension | 1 | Metadata must stay out of the content. |
| [The guide's 25 bytes](../../spec/README.md#follow-the-bytes), with `Trailer: X-Note` declared | 26 | Put the write boundary at each possible position, including before and after the body. |
| [Header and trailer controls](../../tests/library/boundaries.py) | 6 | Two matches and four nonmatches isolate the section, name and value. |

The most revealing pair swaps `end` and `begin` between a header and a trailer with the same name. The payload and next response stay identical. Only the trailer should determine the signal. The [six examples](../../spec/TRAILERS.md#what-the-handler-sees) explain why the original Blood reader missed a match.

Each server must return 201 for PUT, then 200 with exactly the three content bytes for GET. Earlier runs used a POST echo for the project libraries. [The echo tests](../../tests/library/boundaries.py) still check truncated input and immediate reuse separately.

These observations concern valid requests in a local configuration. They say nothing about the relative speed, security, handling of malformed input or production capacity of these servers. Two writes can become one TCP read.

## Four pipelined cases

The 35 cases above wait for the first response. We ran four additional cases per engine. The client sends the GET immediately after the upload bytes in the same write. In the last two it withholds the upload until it reads 100 Continue.

| Upload | Wait for 100? | Statuses on all seven |
| --- | --- | --- |
| Fixed length | No | 201, 200 |
| Chunked with trailer | No | 201, 200 |
| Fixed length | Yes | 100, 201, 200 |
| Chunked with trailer | Yes | 100, 201, 200 |

All seven passed after we fixed a race in our Node application. The [driver](run.py) keeps one buffered reader for the entire conversation so it can observe the interim response, both final bodies and EOF. [RFC 9112 §9.3.2](https://www.rfc-editor.org/rfc/rfc9112#section-9.3.2) explains when to pipeline. PUT is idempotent.

## Does the second GET see the replacement?

For each engine we send four requests in a single write. The first PUT creates a resource, the next replaces it. Both GETs have the same status and body length.

| Request | Required final status | Required content in hex |
| --- | ---: | --- |
| PUT /item | 201 | empty |
| GET /item | 200 | `61 0d 0a` |
| PUT /item | 204 | empty |
| GET /item | 200 | `ff 00 62` |

We run this twice, swapping which PUT uses a fixed length and which uses chunks with a trailer. A 204 cannot carry Content-Length or Transfer-Encoding. Reading even one extra body byte there would consume the start of the last response.

The final 16 cases send **eight requests on one connection**. PUT creates two keys, then two PUT/GET pairs independently select either key for each operation. A GET for each key finishes the pipeline. Four binary choices give 16 histories. Every stored version has a distinct first byte and ends in CRLF.

[Lean](../../lean/EmitPipeline.lean) generates the requests and expected replies. An [independent Python check](histories.py) reconstructs all 16 inputs and outcomes before sending any traffic. The [proof and TLA+ replay](../../spec/PIPELINING.md#when-both-gets-return-200) show why matching status and length is insufficient.

## When a length does not count body bytes

All seven applications stored three bytes. On a fresh connection for each case, the client sent PUT, a request expecting no response body, then an ordinary GET in a single write. The test reads the next status line immediately after the middle response head. Every final GET returned the original bytes.

| Application | HEAD 200 length | GET 304 length | HEAD 304 length |
| --- | --- | --- | --- |
| ASP.NET Core on Kestrel, Go and nginx | 3 | absent | absent |
| Node | absent | absent | absent |
| Project C#, Blood and native Rattle | 3 | absent | absent |

These are Content-Length fields. The middle response carried **zero content bytes** in all 21 cases. [RFC 9110 §8.6](https://www.rfc-editor.org/rfc/rfc9110#section-8.6) permits both observed HEAD responses. [Go's ServeContent](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/fs.go#L426-L433) sets the representation length before deciding whether to copy data. [Node marks HEAD as bodyless](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/server.js#L233-L240), and its [output logic](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/outgoing.js#L631-L646) skips automatic length generation in that case.

The conditional requests use `If-None-Match: *` on an existing key. ASP.NET Core file results, Go's ServeContent and [nginx's conditional filter](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/modules/ngx_http_not_modified_filter_module.c#L86-L100) select 304. The Node and project comparison handlers recognize that literal wildcard themselves. This comparison isolates response framing. It does not exercise the full precondition grammar.

[How the project selects a response and checks the exact boundary](../../spec/OUTBOUND.md)

## Two ways to send an empty 205

We gave each HTTP engine an empty 205 after GET and let it choose the framing. The client sent **PUT → HEAD → GET → GET /control/reset → GET** in one write. Both ordinary GETs had to return the exact bytes stored by PUT. We repeated this with zero bytes, one byte, and both sides of the decimal boundaries from 9/10 to 99,999/100,000.

| Application | Field on 205 | Bytes after the blank line before the next status | Results |
| --- | --- | --- | --- |
| Kestrel, Go, nginx | `Content-Length: 0` | None | 12/12 each |
| Node with `writeHead(205)` then `end()` | `Transfer-Encoding: chunked` | `0\r\n\r\n` | 12/12 |
| Project C#, Blood, native Rattle | `Content-Length: 0` | None | 12/12 each |

Both choices preserve the next response. [Kestrel](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Servers/Kestrel/Core/src/Internal/Http/HttpProtocol.cs#L1225-L1231) can add a zero length when the application finishes. [Go](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/server.go#L1461-L1477) can calculate the length at handler completion. Our nginx location uses `return 205`, which [sets the length from the supplied text](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/ngx_http_core_module.c#L1857-L1868). In the Node application, committing headers before calling `end()` leaves the length unknown. [Node selects chunked framing](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/outgoing.js#L631-L646) and [writes the terminator](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/outgoing.js#L1436-L1443). These results describe the specific handlers and versions above.

For each project writer we also checked the exact final field, including capitalization, decimal digits, space, CRLF and the blank line. The [Lean proof](../../spec/OUTBOUND.md#from-decimal-digits-to-the-next-response) starts there. Other servers may choose a different field order or spelling.

### What did the three clients read?

We captured the four responses after each PUT, then [replayed those bytes](replay.py) to the three project clients. Each had to report the ordered statuses 200, 200, 205, 200 and exactly the expected content for each. Our client fixtures use their own numbered targets, so the harness waits for all four requests and plays back the original response stream unchanged. This isolates the response reader from request generation and routing.

All **21 pairings** passed. Each client read 84 streams, plus six two-write schedules around Node’s five-byte terminator for the ten-byte resource. That gives **270 successful replays**. TCP may coalesce writes. [The model and EOF tests](../../spec/OUTBOUND.md#when-can-the-client-report-success) check a different claim about partial input.

## Does closing a connection cost a field?

For a ten-byte resource the client sent HEAD, GET, a GET for the empty 205, then a final GET for the original resource with `Connection: close`. The [driver](run.py) prints the field names of all four responses, counting each occurrence. Compare the two GETs for the same bytes.

| Application | HEAD | GET | 205 | Closing GET | Change from GET |
| --- | ---: | ---: | ---: | ---: | --- |
| ASP.NET Core on Kestrel | 5 | 5 | 3 | 6 | Adds Connection |
| Go | 4 | 4 | 2 | 5 | Adds Connection |
| Node | 3 | 4 | 4 | 3 | Drops Keep-Alive, retains Connection |
| nginx | 8 | 8 | 5 | 8 | Retains Connection |
| Project C#, Blood and native Rattle | 2 | 2 | 2 | 3 | Adds Connection |

The counts include application and engine fields. For example, the ASP.NET Core result sets an ETag, while the Go handler uses ServeContent. This is a comparison of specific configurations. It does not measure header limits, wire efficiency or speed.

[Node](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/outgoing.js#L604-L627) can send both `Connection` and `Keep-Alive` on a persistent response. [nginx](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/ngx_http_header_filter_module.c#L562-L578) writes a Connection field on either path. [Kestrel](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Servers/Kestrel/Core/src/Internal/Http/HttpProtocol.cs#L1268-L1296) and [Go](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/server.go#L1656-L1671) can leave persistence implicit under [RFC 9112 §9.3](https://www.rfc-editor.org/rfc/rfc9112#section-9.3).

The difference matters at the limit. Our buffered writers add Connection only on close. A handler that fills the last available slot on the first GET may exceed our local policy on the last one. [See the calculation, proofs and exact wire tests](../../spec/SECTIONS.md#how-many-fields-can-a-handler-return).

## What happens to spaces and repeated fields?

We requested `/control/links` twice on one connection, first GET then HEAD. On a fresh connection we reversed the methods. The handler supplies two Link entries and a label padded with two spaces on either side. Each response has to preserve both links in order, including the quoted comma in `title="a,b"`. Only GET carries the three bytes `abc`.

| Servers | Link lines per response | Raw X-Label after the colon, with · for space | Extracted value |
| --- | ---: | --- | --- |
| Go | 2 | `·red:blue` | `red:blue` |
| Kestrel, Node, nginx | 2 | `···red:blue··` | `red:blue` |
| C#, Blood, native Rattle | 2 | `···red:blue··` | `red:blue` |

The [Go handler](origin.go) passed the same padded label as the other applications. Go’s [Header.writeSubset](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/header.go#L196-L214) iterates over each value and calls `textproto.TrimString` before writing. The four-byte difference is expected.

The [driver](run.py) splits a line at its first colon. For production engines it accepts the two ordered Link entries or their exact comma-joined forms with or without a space. It checks the stricter raw spelling and separate occurrences for our libraries. This is a comparison of one list-valued fixture. The [field guide](../../spec/RESPONSE-FIELDS.md) explains why a proof of size alone accepts reversing the entries.

### Did the clients get the same fields?

With `--replay-clients`, we captured both pipelines from each engine and replayed each byte stream unchanged to the three project clients. The [harness](replay.py) requires every field occurrence in order, including generated fields. Its reference calculation lowercases the name, splits at the first colon and removes only outer spaces and tabs from the value. It also checks the status and content for each method.

**42 of 42 field replays passed** across 21 pairings. Each reader returned the same label value from both wire spellings and preserved the two links. With the 270 length replays above and 189 response trailer replays below, that gives **501 complete client replays**. They measure response parsing on loopback. The client fixtures use numbered targets, so this does not exercise routing on the original servers.

[Follow a field into the client](../../spec/RESPONSE-FIELDS.md#what-did-the-clients-publish) for the 103, trailer and incomplete-response controls.

## Can the server send response trailers?

The [driver](sections.py) sends a GET with `TE: trailers` and `Connection: TE` followed by a second GET on the same connection. The first response carries an initial `X-Note: start`. We ask the handler to send `X-Note: end` after the content. We repeat this with an empty body, then repeat both cases without TE or its Connection option. The table shows whether the trailing note arrived. For each column the result was the same with three bytes and with zero.

| Engine | Peer offers trailers | No offer | What the application did |
| --- | --- | --- | --- |
| Kestrel | Fixed length | Fixed length | [SupportsTrailers](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Http/Http.Abstractions/src/Extensions/ResponseTrailerExtensions.cs#L26-L51) returned false for HTTP/1.1. Our [handler](kestrel/Program.cs) explicitly selected a fixed length. |
| Go | Chunked with trailer | Chunked with trailer | The [handler](origin.go) declared the field, committed the initial value and changed the value. [finalTrailers](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/server.go#L538-L556) retrieves the later occurrence. |
| Node | Chunked with trailer | Chunked with trailer | [addTrailers](origin.mjs) supplies the trailing value. [Node's final write](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/outgoing.js#L1436-L1443) puts it between the zero line and the last CRLF. |
| nginx | Chunked with trailer | Chunked with trailer | [add_trailer](run.py) requests the [chunked output filter](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/modules/ngx_http_chunked_filter_module.c#L72-L95) even when the response length is known. |
| [C#](csharp/Program.cs), [Blood](blood/main.blood), [Rattle](../../src/rattle/examples/store.rs) | Chunked with trailer | Fixed length | The handler always supplies both values. [The writer](../../spec/RESPONSE-TRAILERS.md#when-does-a-handler-send-trailers) checks the offer and chooses framing. |

Six writers sent the same 18 bytes for the empty case with an offer, `0\r\nX-Note: end\r\n\r\n`. Without the offer only Go, Node and nginx sent them. [RFC 9112 §7.4](https://www.rfc-editor.org/rfc/rfc9112#section-7.4) always allows chunked coding in HTTP/1.1. An offer communicates willingness to preserve trailers. Our handlers attach dispensable metadata, which makes both delivery policies useful comparisons. Kestrel's request trailer API worked in the PUT experiments above. Support depends on direction and protocol.

All three readers preserved the sections and successor in **84 complete replays**. The 28 captures included 18 chunked responses and 10 fixed-length controls. Removing the final LF of each chunked response withheld all output in **54 more checks**. The [proof walkthrough](../../spec/RESPONSE-TRAILERS.md) shows how a merged list can pass the other checks.

## Can an offer carry over to the next GET?

A single GET cannot tell us if the server remembers the last offer. We sent two GETs together on the same socket. Both handlers supply the same optional `X-Note`. The first selects `abc`, the second selects empty content and closes. We vary the offer on each request independently.

| First and second offer | Go, Node, nginx | Kestrel handler | Project C#, Blood, Rattle |
| --- | --- | --- | --- |
| Neither | Both notes | Neither | Neither |
| Second only | Both notes | Neither | Second only |
| First only | Both notes | Neither | First only |
| Both | Both notes | Neither | Both notes |

The cells report **trailing** notes. Every response still carried the initial note. These policies describe the applications above. The [TLA+ experiment](../../tla#can-the-second-get-inherit-the-first-offer) produced the pairs by modeling two requests through a relay. We replayed its origin-facing requests directly against each server. A real proxy could choose different offers on its outgoing connections.

All **28 pipelines** preserved the content and field sections. Each captured stream was then replayed to three clients for **84 additional complete replays**. In 18 pipelines the first response was chunked, which gave **54 additional early EOF checks**. The two trailer experiments together account for 168 complete replays and 108 early EOF checks.

## What does the comma separate?

On `GET /control/tails/names` the handler supplies three trailer occurrences, in this order.

```text
X-Zone: west
X-Note: red, blue
x-zone: east
```

The peer offers trailers and pipelines a second GET. We define X-Zone and X-Note as optional lists of labels permitted in trailers. The application interprets those labels. The HTTP library preserves each received value, including the comma in `red, blue`.

| Sender | Trailer declaration on the wire | Trailing field names in wire order |
| --- | --- | --- |
| [Kestrel handler](kestrel/Program.cs) | None, fixed length | None |
| [Go](origin.go) | Two lines, X-Zone then X-Note | X-Note, X-Zone, X-Zone |
| [Node](origin.mjs), [nginx](run.py) | Two lines, X-Zone then X-Note | X-Zone, X-Note, x-zone |
| [C#](csharp/Program.cs), [Blood](blood/main.blood), [Rattle](../../src/rattle/examples/store.rs) | One line, `X-Zone, X-Note` | X-Zone, X-Note, x-zone |

The production fixtures explicitly requested two declaration lines when the API allowed them. The project writers generated one line from the trailer collection. All six senders declared the same two names and delivered `west` before `east`. Their choices of interleaving differed.

Go [collects values by key](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/server.go#L538-L556) and [writes sorted keys, preserving the value list for each](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/header.go#L189-L212). [Node walks the supplied array](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/lib/internal/http/outgoing.js#L1273-L1318) and [nginx traverses the configured trailer list](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/modules/ngx_http_chunked_filter_module.c#L297-L324). [RFC 9110 §5.3](https://www.rfc-editor.org/rfc/rfc9110#section-5.3) makes order within a name significant. Our library additionally preserves cross-name order.

The [driver](sections.py) checks the declaration and actual occurrences independently. It checks each server's observed order separately from the common rule. The three project readers reproduced all seven streams, including the next response, giving **21 complete replays**. Cutting the final LF on each of the six chunked responses gave **18 early EOF checks**. Combined with the two experiments above, that makes 189 complete trailer replays and 126 early EOF checks. The [proof walkthrough](../../spec/DECLARATIONS.md) explains why earlier checks could miss an incorrect separator.

## Can an empty PUT carry a trailer?

The first fixed-length PUT with `Content-Length: 0` returned 500 in our Kestrel application. We copied the entire body, called `SupportsTrailers()` and then used `GetTrailer()`. The latter threw `InvalidOperationException`. Kestrel has [a separate path for zero length](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Servers/Kestrel/Core/src/Internal/Http/Http1MessageBody.cs#L210-L219). The [API distinguishes feature support from availability](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Http/Http.Abstractions/src/Extensions/RequestTrailerExtensions.cs#L25-L53). We fixed [our handler](kestrel/Program.cs) to call `CheckTrailersAvailable()` before reading a trailer.

Skipping the check whenever the payload is empty would lose a valid trailer. We added two more PUTs with `Transfer-Encoding: chunked` and `Trailer: X-Note`.

| Bytes after the head | Stored bytes | Handler saw `X-Note: end` |
| --- | ---: | --- |
| `0\r\n\r\n` | 0 | No |
| `0\r\nX-Note: end\r\n\r\n` | 0 | Yes |

All seven served the empty resource on the same connection. All six observable handlers distinguished the two cases. [TrailerObservation.signaled](../../lean/TrailerObservation.lean) covers the model with an empty list of writes and an independent list of trailer fields. The ASP.NET Core feature state is outside that theorem.

## How upstream tests shaped the experiment

* [Go's trailer tests](https://github.com/golang/go/blob/e580d345730fd53d8e8a2c660a9b8b91a781632a/src/net/http/transfer_test.go#L19-L43) distinguish reading data from completing the body. This motivated our [incomplete-prefix checks](../../tests/library/boundaries.py).
* [Kestrel's field and completion callbacks](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Servers/Kestrel/Core/src/Internal/Http/HttpProtocol.cs#L564-L590) motivated checking what a handler can observe after completion.
* [nginx's chunked output filter](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/modules/ngx_http_chunked_filter_module.c#L231-L324) writes trailers at the end of output. This led to a separate [round-trip obligation](../../spec/TRAILERS.md) for a sender.
* [Node's keep-alive test](https://github.com/nodejs/node/blob/1083142e4894beb5806100513770aabcba93f52b/test/parallel/test-http-server-headers-timeout-keepalive.js#L45-L99) asks what happens on a later request. We varied timing in a [separate experiment](../../spec/TEARDOWN.md#one-budget-across-many-reads).

The source links identify the revisions we read. The version column identifies the executables used in the local run.

## Where production code takes different approaches

A useful comparison also shows where we should expect differences. Consider a request line ending in `HTTP/1.2`. [Kestrel’s test](https://github.com/dotnet/aspnetcore/blob/68976ed62489d225a03ed0e267f56ad306d1e267/src/Servers/Kestrel/Core/test/HttpParserTests.cs#L640-L649) expects 505. [nginx’s request parser](https://github.com/nginx/nginx/blob/52f869bc2629281372a8cf5756881d467afec23b/src/http/ngx_http_parse.c#L749-L822) checks the major digit and accumulates the minor number. A parser reaching that state alone cannot tell us the response the server will send.

We follow [RFC 9110 §6.2](https://www.rfc-editor.org/rfc/rfc9110#section-6.2) by interpreting a higher single-digit minor in the same major version under HTTP/1.1 semantics. Our [start-line chapter](../../spec/START-LINES.md) records the local choice and its limits. This comparison comes from source and upstream tests. All live cases above use HTTP/1.1.

## Reproduce the run

Use Linux with Python 3.10 or newer, Git, a C toolchain, PCRE2 development headers, Make, Go, Node and the [pinned .NET SDK](../../global.json). From the repository root, point the build script at a local nginx Git checkout containing commit `52f869bc2629281372a8cf5756881d467afec23b`. It exports that revision into a new build directory. The checkout stays unchanged.

```sh
out=$(mktemp -d)
dotnet build comparison/boundary/kestrel -c Release
go build -o "$out/origin" comparison/boundary/origin.go
git submodule update --init --depth 1 -- comparison/sources/nginx
bash comparison/boundary/build-nginx.sh comparison/sources/nginx "$out/nginx"
python comparison/boundary/run.py --go-origin "$out/origin" --nginx "$out/nginx/objs/nginx"
```

The command above runs 65 cases per production engine. For all 595 cases, keep the same shell and use the [project toolchains](../../docs/guide.md#toolchains). The [TLA+ model](../../tla#can-the-second-get-inherit-the-first-offer) requires Java and the pinned TLC jar. The first Python command below provisions the jar and checks the base models.

```sh
source env.sh
python tla/check.py
dotnet build comparison/boundary/csharp -c Release
(cd comparison/boundary/blood && blood check && blood lint && blood build -o store)
(cd src/rattle && bazel --output_user_root="$XDG_CACHE_HOME/bazel" --batch build :store)
python comparison/boundary/run.py --go-origin "$out/origin" --nginx "$out/nginx/objs/nginx" --include-libraries --histories --offers
```

To include the three client readers, build the protocol fixtures and add `--replay-clients`. The replays reserve loopback port 18093. Use a fresh nginx build with the rewrite module for the 205 location.

```sh
dotnet build src/csharp -c Release
(cd src/blood && blood build -o wire)
(cd src/rattle && bazel --output_user_root="$XDG_CACHE_HOME/bazel" --batch build :wire)
python comparison/boundary/run.py --go-origin "$out/origin" --nginx "$out/nginx/objs/nginx" --include-libraries --histories --offers --replay-clients
```

For the project libraries alone, use `python comparison/boundary/run.py --libraries-only --histories --offers` after building the three stores. The runner uses ports 18121–18124 for production engines and 18125–18127 for the libraries. It creates a temporary nginx document root and stops each listener. The in-memory applications retain test keys for the life of the process. They are loopback fixtures with no persistence or eviction policy.

## Replay a delayed GET

Use the binaries built above and the [three client check programs](../../tests/library#blocked-pipeline-writes) on Linux. Omit both flags for the three project stores alone.

```sh
python comparison/boundary/pressure.py --go-origin "$out/origin" --nginx "$out/nginx/objs/nginx" > delayed.jsonl
```

The [driver](pressure.py) needs a particular witness. At recovery only HEAD is complete. After draining, GET /0 is complete as well. If the kernel delivers a different prefix the comparison stops. The general [pressure check](../../conformance#exercise-a-blocked-tcp-write) permits other outcomes.

The first three records give the Host bytes, split offset, received length and SHA-256 of each captured prefix. Reconstruct it with `conformance.pipeline_pressure.batch(row["host"].encode("ascii"))[:row["received"]]`. The next 21 records give the read result before and after replacement for each client and store. The [42 replays](../../spec/DELAYED-DELIVERY.md) keep the bytes and split fixed while changing the order of a PUT on a separate connection.
