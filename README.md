# blood_websocket

RFC 6455 WebSocket library for the [Blood](https://github.com/anomalyco/blood) language, ported
from [`tungstenite-rs`](vendor/tungstenite-rs) 0.30 and consumable by Blood's `pkg/http` HTTP
server.

Blood 0.0.30's `pkg/http` ships low-level frame helpers (`http.ws_decode_frame`,
`http.ws_encode_frame_into`, `http.websocket_accept_key`) and a client-side
`http.WsClient`, but no server-side WebSocket library. `blood_websocket` fills that gap with a
tungstenite-style protocol core and an `http` upgrade/session adapter:

- **Sans-I/O protocol core** — frames, streaming UTF-8, messages, fragmentation, close handshake,
  ping/pong auto-replies, limits, masking, and the active/closing state machine.
- **Server handshake** — validates an `http.Request` (`GET`, HTTP/1.1, `Connection: Upgrade`,
  `Upgrade: websocket`, `Sec-WebSocket-Version: 13`, canonical 24-char key), negotiates
  subprotocols, and builds a `101` `ResponseHead` for `http.Outcome.Upgrade` (or a plain
  `http.Response` rejection with the right status, including `426` + `Sec-WebSocket-Version: 13`).
- **Client handshake helpers** — key generation, request generation, and RFC 6455 §4.1 response
  verification (accept key + subprotocol rules).
- **Live server connection** — `ServerConnection` wraps an `http.DetachedConn` (raw descriptor +
  trailing bytes) as a non-blocking WebSocket: `read_message`, `write_message`, `flush`, `close`.

> **Warning — experimental:** Blood and `pkg/http`'s TLS/crypto are pre-1.0 and unaudited.
> `pkg/http` rejects HTTP upgrades over TLS (`Outcome.Upgrade` returns `501`), so this library
> currently serves cleartext `ws://` upgrades through that server.

## Quick start

```sh
make check          # blood check
make test           # 105 unit tests
make build          # ./echo (HTTP server + WebSocket echo on /ws)
make e2e            # tests/e2e.py live checks
make bench          # Blood microbenchmarks (blood bench)
make bench-e2e      # Blood vs Rust tungstenite echo benchmarks
./echo 8080         # ws://127.0.0.1:8080/ws
```

Requires Blood `0.0.30` (pinned in `workspace.blood`). The workspace depends on `pkg/http`
from the Blood release tag (locked in `package.lock`). Rust benchmarks additionally need
`cargo`/`rustc` (the vendored tungstenite crate is built offline).

## Layout

```
workspace.blood                 workspace root (members: src, examples/echo, bench)
src/package.blood               blood_websocket package (depends on pkg/http 0.0.30)
src/error.blood                 Error, ProtocolError, CapacityError, SubProtocolError
src/coding.blood                OpCode/Data/Control, CloseCode classification
src/mask.blood                  4-byte frame masking (SIMD word loop + scalar tail)
src/frame.blood                 FrameHeader/Frame parse & encode, close payloads
src/utf8.blood                  streaming UTF-8 validation across fragmented text frames
src/codec.blood                 incremental FrameCodec (cursor + out cap)
src/message.blood               Message + IncompleteMessage reassembly
src/protocol.blood              Role, WebSocketConfig, WebSocket state machine (sans I/O)
src/handshake.blood             server accept, 101 head, rejection mapping
src/client_handshake.blood      client request generation + response verification
src/server.blood                ServerConnection over a detached pkg/http socket
src/*_tests.blood               unit tests (105)
examples/echo/                  HTTP server echo example (Exchange + dedicated poller thread)
bench/                          Blood microbenchmarks; bench/rust/ tungstenite counterparts
tests/e2e.py                    live socket checks (stdlib Python only)
scripts/bench_*.sh              repeatable benchmark scripts
vendor/tungstenite-rs/          vendored upstream source for reference/benchmarks
```

## Protocol core

The core owns buffers, not sockets:

```blood
let ws = blood_websocket.WebSocket.new(.Server, blood_websocket.WebSocketConfig.new())
ws.feed(received_bytes)
let msg: Option<blood_websocket.Message> =
    blood_websocket.WebSocket.poll_message(mut ws, Option.None) ?? Option.None
// drain blood_websocket.WebSocket.out_view(ws); then drop sent bytes with consume_out(n)
```

- **Receive:** `feed(bytes)` buffers input; `poll_message` returns the next complete `Message`
  (`Text`, `Binary`, `Ping`, `Pong`, `Close`) or `None` when more bytes are needed. It performs
  fragmentation reassembly, streaming UTF-8 validation, control-frame checks, auto-Pong/Close
  replies, `max_frame_size`/`max_message_size` limits, and close-code validation.
- **Send:** `queue(message, mask)` frames data/ping messages, masks client frames, and returns
  `.WriteBufferFull { message }` unchanged when `max_write_buffer_size` would be exceeded. Queued
  bytes are exposed via `out_view` / `out_len` / `consume_out`.
- **Close:** `close(code, mask)` queues a Close frame (state → `ClosedByUs`). `poll_message`
  answers a peer Close, maps a disallowed status code to `1002 "Protocol violation"`, and reports
  `Error.ConnectionClosed` once the handshake finishes (server side immediately, client side after
  transport EOF).
- **Client masking:** the live layer supplies a fresh key per message/reply. `WebSocket.queue`
  fails `ProtocolError.MissingMask` if a client queues without a mask, so a client shell must draw
  keys from `std.sys.Random` (see `generate_mask`).

Config (`WebSocketConfig`) mirrors tungstenite: `read_buffer_size`, `write_buffer_size`,
`max_write_buffer_size`, `max_message_size` (default 64 MiB), `max_frame_size` (default 16 MiB),
`accept_unmasked_frames` (default `false`).

## Consuming it from the `pkg/http` server

`examples/echo/src/exchange.blood` shows the reference integration with `http.Exchange` — the
same seam used by `http.serve_exchange`, `http.BoundServer.run`, and the `BoundServer` API:

```blood
pub layer EchoExchange: http.Exchange {
    fn routes(mut b: http.RouterBuilder) fails { http.RouteConflict } {
        b.add(http.Method.Get, "/ws", 1u32)?
    }

    fn handle(meta: http.RequestMeta, mut req: http.Request, _body: http.CompletedBody) -> http.Outcome {
        match http.unmatched_response(req) {
            .Some(answer) => return http.Outcome.Reply(answer),
            .None => (),
        }
        match blood_websocket.accept_request(req, blood_websocket.AcceptOptions.new()) {
            blood_websocket.AcceptOutcome.Accepted { head, .. } => {
                http.Outcome.Upgrade { head, flight: http.FlightId.new(meta.route_id.to_u64()) }
            },
            blood_websocket.AcceptOutcome.Rejected { error, .. } => {
                http.Outcome.Reply(blood_websocket.rejection_response(error))
            },
        }
    }

    fn on_upgrade(_meta: http.RequestMeta, _flight: http.FlightId, move detached: http.DetachedConn) -> Option<http.DetachedConn> {
        // Take ownership of detached (http.Outcome.Upgrade already flushed 101).
        // Hand it to your driver: either ServerConnection.from_detached(...) or
        // http.Duplex.from_detached(...). Returning Option.None means you consumed it.
        Option.None
    }
}
```

Notes on the server seam:

- `Outcome.Upgrade` writes `head` (status `101`) and hands the socket + any pipelined trailing
  bytes to `on_upgrade` as a linear `http.DetachedConn`. The reactor has already unregistered it;
  **do not block in `on_upgrade`**. Register it with your own poll loop, or with a `Ticker` layer
  as the example does.
- **Event-driven driver (recommended).** `examples/echo` starts one dedicated poller thread at
  startup (before any stateful HTTP service layers exist) that owns a single `std.sys.Poller` for
  all upgraded sockets plus a wake token. `EchoExchange.on_upgrade` only builds a `ServerConnection`
  via `ServerConnection.from_detached` (which prepends buffered trailing bytes, so pipelined
  frames work), pushes it into a `Shared<Mutex<Inbox>>`, and calls `Waker.wake` — it never blocks
  the HTTP reactor. The poller adds new sessions and services them immediately (so a frame
  pipelined with the handshake is not left waiting on a readability edge), updates
  `.Readable`/`.Writable` interest via `wants_read`/`wants_write`, and drops closing connections
  whose Close reply cannot drain within 5 s. The reactor `Ticker` is `Ticker.None` (tick disabled);
  there is no 1 ms polling floor. The example caps messages at 1 MiB (`EXAMPLE_MAX_MESSAGE`) and
  queued output at 16 MiB.
- Avoid driving detached WebSocket sockets from an `http.Ticker` at `tick_ms = 1`: every request
  then waits up to a full tick, which caps closed-loop RTT at ~1 ms and throughput at one client
  window per tick. The earlier implementation did this and was ~70× slower in latency; the
  poller thread closes that gap to parity (see benchmarks below).
- `http.write_websocket_upgrade(mut tx, key, extra_headers, date)` remains available for a
  `http.StreamApp` that writes the `101` itself.
- The server rejects unknown routes with `404`, wrong methods with `405`, bad upgrade headers with
  `400`, and unsupported/missing `Sec-WebSocket-Version` with `426` plus
  `Sec-WebSocket-Version: 13`.
- On a fatal protocol error (`Error.Protocol`, `Error.Utf8`, `Error.Capacity`), `ServerConnection`
  queues a Close frame (`1002`/`1007`/`1009`) behind output it already accepted, drains it,
  half-closes the socket, and discards input until the peer hangs up; only then does it report
  `ReadFlow.Failed`. Closing earlier would make TCP reset the connection and could destroy the
  Close frame. A clean close initiated by the peer ends the same way before `ReadFlow.Closed`.
  **Drivers must bound this**: `needs_drain` is true throughout (and then exactly one of
  `wants_read`/`wants_write` is), and the example drops the connection after 5 s.
- Repeated `Connection` / `Upgrade` / `Sec-WebSocket-Protocol` header lines are combined into one list; a
  repeated `Sec-WebSocket-Key` or `Sec-WebSocket-Version` is rejected.

## Client support

The protocol core works in both `Role.Client` and `Role.Server`, and the client handshake is
ported as pure helpers:

- `generate_key()` — 16 random bytes, base64 (24 chars), needs `std.sys.Random`.
- `generate_client_request(key, host, target, protocols)` — builds the HTTP/1.1 upgrade request.
- `verify_client_response(status, upgrade, connection, accept, protocol, extensions, expected_accept, requested)`
  — checks `101`, `Upgrade: websocket`, `Connection: Upgrade`, `Sec-WebSocket-Accept`, and
  `Sec-WebSocket-Protocol` rules.

A live client dialer is intentionally not included: `pkg/http` already ships a full live client
(`http.WsClient`/`http.WsConn`, including TLS), and this package targets the server seam. The
pure client helpers are tested and can be paired with any socket layer.

## Port scope and differences from tungstenite-rs

Ported: `error` types and messages; `protocol/frame/coding` (`OpCode`, `CloseCode` including IANA
`1014` and `is_allowed`); `frame::mask::apply_mask` (SIMD 32-byte blocks + scalar tail);
`FrameHeader`/`Frame` parse/format/close; `FrameCodec` incremental header/payload parsing with an
out-buffer cap; `utf8` streaming decoder; `IncompleteMessage`/`Message`; `WebSocketConfig`,
`Role`, `WebSocketContext` state machine (Active / ClosedByUs / ClosedByPeer /
CloseAcknowledged / Terminated), auto-Pong coalescing, close-code replacement, limits;
`handshake::server` validation and response construction; `handshake::client` request/response
checks.

Deliberate differences:

- **Sans-I/O core.** The tungstenite `WebSocket<S: Read + Write>` blocking API is split into
  buffer operations plus a live `ServerConnection` shell over a raw non-blocking descriptor (the
  `pkg/http` upgrade seam). No `Read`/`Write` trait is required.
- **Stricter frame length parsing.** Non-minimal 16/64-bit lengths and a 64-bit length with the
  top bit set fail `ProtocolError.InvalidLength` per RFC 6455 §5.2 (tungstenite leaves these to
  downstream checks).
- **No TLS or extensions.** `permessage-deflate` and other `Sec-WebSocket-Extensions` are not
  negotiated; the server ignores unknown extension offers (as tungstenite's server does) and never
  sends one. `verify_client_response(..., extensions, ...)` rejects any unsolicited extension in a
  server response per RFC 6455 §4.1.
- **No URL parser/dialer** (`UrlError` exists for API parity only). The `Sec-WebSocket-Protocol`
  server option selection is server-preference order; the returned protocol must have been offered
  by the client. On the client side, an omitted `Sec-WebSocket-Protocol` response is accepted even
  when protocols were offered (RFC 6455 §4.2.2 lets the server decline all of them; tungstenite
  rejects this), and `Connection` is checked as a token list containing `Upgrade` (RFC 6455 §4.1;
  tungstenite requires the whole field to equal `Upgrade`).
- **Outbound control-frame validation.** Ping/Pong payloads over 125 bytes and Close frames with a
  status + reason over 125 bytes or a disallowed status code are rejected before queuing
  (`ProtocolError.ControlFrameTooBig` / `InvalidCloseSequence`), per RFC 6455 §5.5/§7.4.
- **`QueueOutcome.WriteBufferFull { message }`** returns the unqueued message instead of
  tungstenite's `Error::WriteBufferFull(Box<Message>)`, preserving ownership on retry.
- **Stricter outbound and drain semantics.** Automatic Pong/Close replies must precede queued
  application data and are never lost on a missing/blocked mask; clients must flush pending
  replies with a fresh key before queueing data/Close (the second call returns
  `WriteBufferFull`). Explicit user Pongs buffer as ordinary frames so an inbound Ping cannot
  overwrite them. Raw `Message.Frame` validates RSV/opcode/control size/Close payload, forces
  server frames unmasked and client frames masked, and tracks outbound fragmentation ordering.
  Servers and clients wait for Close replies/out-buffer bytes to drain before reporting clean
  termination. Like tungstenite, nothing is sent after our own Close, so a Ping that crosses it
  stays unanswered (RFC 6455 §5.5.2 read literally asks for a Pong, but peers that stop at Close,
  tungstenite included, treat one as a protocol error).
- **426 hint headers.** The rejection helpers add `Sec-WebSocket-Version: 13`,
  `Upgrade: websocket`, and `Connection: Upgrade` per RFC 9110 §15.5.22. Note `pkg/http`'s normal
  `Outcome.Reply` serializer strips hop-by-hop `Upgrade`/`Connection` headers from the wire; the
  headers are present on the `ResponseHead`/`Response` values for transports that allow them.
- **No `HandshakeMachine`/raw accept loop.** `pkg/http` already provides the HTTP/1.1 parser,
  limits, and `100-continue` handling; handshake validation runs on its parsed request. The
  tungstenite attack-check counters are therefore not duplicated here.

## Tests

- `blood test` — 105 unit tests: opcode/close-code classification, masking reference vectors,
  frame header parse/format edge cases (minimal lengths, reserved opcodes, close payloads),
  streaming UTF-8 (split codepoints, overlong/surrogate/out-of-range), frame codec fragmentation
  and limits, message reassembly, full protocol sequence from tungstenite's `receive_messages`
  test, size limits, all protocol-error paths, close handshake both roles (including draining
  Close replies before termination, silence after sending Close, and validating disallowed
  close codes when we initiated close), queueing/masking/limits (pending-reply preservation,
  fresh client keys, non-overwritable explicit Pong, raw-frame wire/fragmentation checks,
  retryable Close on full buffer), handshake acceptance/rejection/subprotocols, duplicate and
  invalid client targets, unsolicited-extension rejection, 426 hint headers, and a parsed
  `pkg/http` `Request` integration test.
- `tests/e2e.py` — 12 live groups against `./echo`: handshake variants, a frame pipelined in the
  same TCP write as the handshake, rejections (`400`/`405`/`426`/`404`), text/binary/large
  (>64 KiB)/fragmented echo, ping/pong and interleaved control frames (Pong before data when
  sent together), clean close handshake (then EOF), protocol-error Close frames (`1002`
  unmasked/malformed/oversized control/disallowed close status, `1007` invalid UTF-8 including
  across fragments, `1009` message over the example's 1 MiB cap) followed by EOF, 400 pipelined
  messages in one write (exercises buffered batch rescanning), paused-reader backpressure, Close
  delivery after errors (earlier echoes kept, no TCP reset, drop deadline), an error under 40 MiB
  of backpressure, clean close with trailing bytes and prompt EOF, and 8 concurrent clients.

## Benchmarks and comparisons

All numbers below are from one machine (Apple silicon macOS, Blood 0.0.30 `-O3`, `rustc 1.101.0`
release with `overflow-checks = true`, matching Blood's release overflow checks). Nothing is
CPU-pinned; run-to-run noise is large (often 10-30%+, and absolute values shifted between runs as
the machine state changed), so compare ratios and rerun before drawing conclusions. Each table
below is a fresh run after the harness fixes; reproduce with `make bench` /
`./scripts/bench_micro.sh` and `make bench-e2e` / `./scripts/bench_e2e.sh`.

### 1. Protocol microbenchmarks — Blood vs Rust tungstenite

Same payloads and comparison layer on one machine. Blood uses `blood_ws_bench`
(`bench/src/benches.blood`); Rust uses tungstenite's public `FrameSocket`/`WebSocket` APIs
(`bench/rust/src/bin/microbench.rs`).

- Encode: header + payload into a reused output buffer (Blood `encode_frame_into`; Rust
  `FrameSocket::send` to a counting `Write` sink, which runs tungstenite's in-place masking).
- Decode: full protocol read path (Blood `WebSocket.feed` + `poll_message`; Rust `WebSocket::read`
  over an in-memory stream), not the bare frame codec.
- Fragmented text: one 4 KiB text message as 16 × 256-byte masked fragments, 16-byte UTF-8.
- Binary/text echo: message round-trip between two protocol cores, both in `Server` role with
  `accept_unmasked_frames = true` and a prebuilt payload template cloned per iteration — this
  excludes client RNG/masking cost on both sides and measures protocol/framing/allocations only.
  `64b` and `8k` are binary; `text` is a 64-byte UTF-8 text message.

Medians of one fresh `blood bench --samples 15` run (Blood 0.0.30 `-O3`) and one 7-sample Rust
run after warmup. `MB/s = 10^6 bytes/s` (Blood's `blood bench` convention).

| Operation | Payload | Blood (ns/iter) | Blood (MB/s) | Rust tungstenite (ns/iter) | Rust tungstenite (MB/s) | Blood / Rust throughput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Frame encode, unmasked | 32 KiB | 280.9 | 116,645 | 338.4 | 96,832 | **1.20×** |
| Frame encode, masked | 32 KiB | 709.9 | 46,156 | 743.7 | 44,060 | **1.05×** |
| Frame decode, unmasked (full read path) | 32 KiB | 655.2 | 50,015 | 933.2 | 35,113 | **1.42×** |
| Frame decode, masked (server unmask) | 32 KiB | 1,156.4 | 28,337 | 1,096.8 | 29,876 | **0.95×** |
| Fragmented text read (16 × 256 B) | 4 KiB | 657.5 | 6,230 | 818.6 | 5,004 | **1.25×** |
| Binary echo round-trip (protocol core) | 8 KiB | 613.5 | 13,352 | 1,010.5 | 8,107 | **1.65×** |
| Binary echo round-trip (protocol core) | 64 B | 68.41 | 936 | 112.1 | 571 | **1.64×** |
| Text echo round-trip (protocol core) | 64 B | 67.03 | 955 | 122.0 | 525 | **1.82×** |

> **How to read this table:** `Blood / Rust throughput` > 1 means Blood moves more bytes per
> second; < 1 means Rust is faster. Lower ns/iter is better. Single-run medians are noisy on this
> machine (especially masked encode/decode: across repeated runs Blood masked encode ranged
> ~39,000-64,000 MB/s and masked decode ~23,000-33,000 MB/s, while Rust was ~40,000-44,000 and
> ~29,000-30,000 respectively). The latest 0.0.30 run has masked parity (1.05× and 0.95×), while
> earlier runs had Rust ahead on masked decode; do not claim a reliable Blood win on masked rows,
> and do not over-read rows under ~1.2×. Correctness of every operation is covered by the unit
> and e2e suites, not inferred from these checksums.

**Correction.** Earlier versions of this table claimed 15× on 64 B echoes and 3× on 8 KiB. That was
mostly a harness artifact: tungstenite zero-fills its default 128 KiB read buffer before every
read, and the Rust harness dropped its output `Vec` each iteration. The Rust side now uses a read
buffer sized to the workload and reuses its allocations; the Blood side also returns the first
payload byte in its checksum (matching the Rust side) so both measure equivalent work. (An
application running tungstenite with default settings still pays that zero-fill cost, which is
why both sides are called out explicitly.)

**In-language `pkg/http` baseline** (same Blood run, not a Rust comparison):

| Existing helper | Time (ns/iter) | Throughput (MB/s) | Why it differs from this library |
| --- | ---: | ---: | --- |
| `http.ws_encode_frame_into` unmasked 32 KiB | 274.2 | 119,484 | Same framing approach as our encoder |
| `http.ws_decode_frame` unmasked 32 KiB | 359.7 | 91,090 | Parses a caller-owned slice directly; no stream buffer copy or owned payload |
| `blood_websocket.apply_mask` (copy + mask) 32 KiB | 541.8 | 60,484 | SIMD 32-byte blocks + scalar tail |

**Interpretation.** Blood leads clearly on unmasked encode/decode, fragmented text, and protocol
echo rows; masked encode/decode are noisy and have not been a reliable Blood win (Rust led masked
decode in the latest runs). The gains came from fused masked copy/XOR (`xor_key_into`, one pass
with a 256-byte key pad) instead of copy then second-pass masking; SIMD whole-chunk UTF-8 fast
path in the streaming validator; stack-buffer frame headers (one `push_bytes` instead of several
`push_byte`s); direct text encode without an intermediate `Bytes` copy; and a cursor-based frame
codec that keeps its input buffer. The benchmark functions now trap on any queue/poll error instead
of silently defaulting, and both sides include the payload's first byte in the checksum.

### 2. End-to-end echo — Blood HTTP-server example vs Rust tungstenite server

Driven by the same Rust tungstenite client (`bench/rust/src/bin/loadgen.rs`), which now checks
every reply's opcode, length, and payload byte-for-byte; warmup before each timed phase; 9
throughput and 9 latency rounds (4000 RTT each) with alternating Blood/Rust order, medians reported
(`./scripts/bench_e2e.py`; defaults are `ROUNDS=9`, `LATENCY_ROUNDS=9`, `TOTAL_MB=256` for large
rows, 64 MB for 1 KiB rows and 16 MB for 64 B rows). Blood server: `./echo` (`pkg/http` Exchange +
one dedicated poller thread for upgraded sockets; `Ticker.None`, 256 KiB reads, batched echo
output). Rust server: stock thread-per-connection tungstenite (`bench/rust/src/bin/echo_server.rs`:
default `accept` config and `send()`, which flushes each reply). **This is an application-level
comparison of a tuned Blood example against a straightforward Rust tungstenite server, not a
library-only comparison;** see the microbenchmark table for protocol-core work. `MB/s = 10^6
echoed payload bytes/s`.

| Metric | Workload | Blood HTTP echo | Rust tungstenite echo | Blood / Rust |
| --- | --- | ---: | ---: | ---: |
| Latency median | 64 B × 4000 sequential RTT | 15.2 µs | 15.0 µs | **1.008× slower** |
| Latency p99 | 64 B × 4000 sequential RTT | 22.6 µs | 22.8 µs | **0.99×** |
| Throughput, 1 conn | 32 KiB × window 32 | 4,188 MB/s | 4,227 MB/s | **0.99×** |
| Throughput, 1 conn | 4 KiB × window 32 | 1,704 MB/s | 1,428 MB/s | **1.19×** |
| Throughput, 1 conn | 1 KiB × window 128 | 461 MB/s | 424 MB/s | **1.09×** |
| Throughput, 1 conn | 64 B × window 256 | 36.2 MB/s | 33.9 MB/s | **1.07×** |
| Throughput, 8 conns | 16 KiB × window 16 | 4,999 MB/s | 2,960 MB/s | **1.69×** |
| Throughput, 8 conns | 32 KiB × window 32 | 5,957 MB/s | 4,368 MB/s | **1.36×** |

> **How to read this table:** “Blood / Rust” is Blood ÷ Rust (latency: lower is better;
> throughput: higher is better). Leads under ~10–15% are within run-to-run noise here: the 32 KiB
> single-connection row has ranged from 0.92× to 1.07× across runs and latency medians vary with
> machine load. The numbers above are one fresh run after the loadgen/harness fixes; rerun with
> `./scripts/bench_e2e.py` for current values.

**Timeline of the e2e fix (historical single-run values on this box; not directly comparable to
the fresh table above because of machine-state drift):**

| Version | 64 B latency median | 32 KiB single-conn | 4 KiB single-conn | 8 conns × 16 KiB |
| --- | ---: | ---: | ---: | ---: |
| Old `Exchange + 1 ms Ticker` driver | 1.16 ms | 720 MB/s | 93 MB/s | 1,812 MB/s |
| Dedicated poller thread (no batching) | 15.7 µs | 3,845 MB/s | 1,414 MB/s | 2,823 MB/s |
| Poller + direct recv + batched echo + fused mask/UTF-8/header fast paths | **10.8 µs** | **2,481 MB/s** | **1,266 MB/s** | **4,480 MB/s** |

The old Ticker design polled detached sockets only once per ~1 ms tick (detached from `pkg/http`'s
reactor poller), capping closed-loop RTT and throughput. The new driver keeps the HTTP handshake on
`http.serve_exchange` and moves each upgraded fd into one shared poller thread with a wake token
and write-interest tracking. Per-message hot paths were then tightened: `recv` appends directly
into the codec's input buffer (no scratch copy), 256 KiB reads pull several frames per syscall,
echo output is queued and flushed once per batch (up to 256 messages or 256 KiB), text/binary
encoding writes directly from the decoded payload instead of through an intermediate `Bytes`, and
control replies are flushed in order before batched data (verified by e2e). For latency, the hot
path now sends the contiguous out buffer with a single `send_from` instead of `writev`, admits
new upgrades on their wake event instead of locking the inbox every loop, blocks indefinitely
while idle instead of waking on a 100 ms slice, and avoids clock calls/drain scans when no
connection is draining.

## License

Ported from `tungstenite-rs` (MIT OR Apache-2.0); the vendored upstream copy and its licenses are
under `vendor/tungstenite-rs/`.
