# pi-env over iroh (experimental)

Status: an experiment on the `b5/pi` fork, behind the cargo feature `iroh` (off by default). It serves pi-env sessions
over iroh with a QUIC stream per request, next to the multiplexed WebSocket that pi-env uses through Radius today.

## What changes

The application protocol ([protocol.md](protocol.md)) is unchanged: the same frames, operations, codes and semantics.
Only the mapping of frames onto the network changes.

### Stream mapping

One QUIC connection per session. On it:

- **The control stream**, the first bi stream the client opens. It carries the sync line, `hello`, `ping`, `cancel`
  frames for requests without a stream of their own, and the operations that [Scheduling](protocol.md#scheduling)
  answers in arrival order on the reading thread: `ptyWrite`, `ptyResize`, `ptyForeground`, `processWrite`,
  `processCloseStdin`, `forwards*`. Their global order stays as it is today.
- **A request stream** for every other request. The client opens a bi stream and writes the request frame first; its
  `result`/`error` and every `event` come back on that stream, which then finishes. `cancel` for the request is sent
  as a frame on its own stream; if the stream was reset or the peer stopped reading, it is cancelled as on a lost
  connection.
- Ids stay unique per session. Handles stay valid per session, across streams.
- Liveness: QUIC keep-alive and idle timeout replace the 5 s/30 s ping rule on request streams. The control stream
  still carries `ping`, so the daemon's timeout logic is untouched.

The daemon's `Output` priority queue gains a `Route`: over iroh, a request's frames go to its own stream, each with
the same control-before-bulk order and backpressure limit as the shared queue, and the control stream has a higher
QUIC priority than request streams. A `mux` mode carries the unchanged frame stream on the control stream alone, as
stdio does, for comparison.

### Components

- `pi-env iroh-connect <endpoint-id> [--relay URL]... [--addr IP:PORT]... [--mode streams|mux] [--key FILE]
  [--relay-ca DER] [--stats FILE] serve --token <hex>` (client bridge): speaks stdio exactly as `pi-env serve` does,
  parses frames, opens a request stream per request id, and merges the replies back into stdout whole frames at a
  time. The TypeScript `Connection` does not change: it runs the bridge as its daemon command. `pi-env iroh-key FILE`
  prints the endpoint id of a client key (creating it if missing).
- `pi-env agent` runs an iroh endpoint next to its Radius relay host when built with the cargo feature `iroh`. The
  secret key lives in the state directory (`iroh.key`, mode 0600). Sessions are served by the same `serve_session`.
- Runtime: a tokio runtime that exists only in the `iroh` module; streams bridge into the threaded server through
  blocking channels. Without the feature, the binary is unchanged.

### Trust

Radius stays the root of trust. Over an authenticated Radius env session, the owner's client sends
`irohAllow { endpointId }`, and the agent answers with its own `{ endpointId, relays, addrs }`. The agent accepts iroh
connections only from EndpointIds on its allowlist (`iroh-allow.json`). Sessions still open with the token sync, as
on every other transport.

### Relay

`iroh.json` in the agent's state directory: `{ "relays"?: [url], "bind"?: "ip:port", "relayCa"?: "der file" }`. Without
`relays`, n0's public relays; an empty list disables relaying (direct addresses only). `relayCa` adds a root for a
self-hosted relay's certificate. The client takes the same with `--relay` and `--relay-ca`.

## Benchmarks

`packages/env/bench/`. Cells: {TCP+WebSocket, QUIC/iroh} × {one multiplexed stream, a stream per request}, plus ssh
stdio as a reference. iroh cells run both direct (hole punched through simulated NAT) and relayed.

- WS, mux: today's Radius v5 env channel, through the fake relay (`test/fixtures/agent-relay.ts`).
- WS, per request: bench-only (`bench` feature, `agent/bench_streams.rs`, `bench/ws-streams-bridge.ts`): the same
  control/request split over Radius env channels. Request channels come from a warm pool and are reused once their
  request finished, as HTTP/1.1 reuses connections, so the cell measures a stream per request rather than the cost of
  opening a WebSocket (TCP, TLS and two relay hops) for each. This is a hypothetical, not something Radius offers.
- QUIC, mux: the whole frame stream on a single iroh bi stream.
- QUIC, per request: the design above.

Network profiles (Linux `tc netem`, Docker): LAN (1 ms, 0 %), WAN (40 ms RTT, 0.1 %, 100 Mbit), lossy Wi-Fi (20 ms, 2 %,
30 Mbit, jitter), cellular (80 ms, 1 %, 10 Mbit, jitter). Three runs per cell with 5 s load windows, with 95 %
confidence intervals (Student's t); the report calls two cells "not distinguishable" when their intervals overlap.

Metrics:

1. Latency under load: p50/p99 of `lstat`, of the time until a new terminal accepts a write, and of `ptyWrite` echo,
   while two bulk `pread` loops fill the link.
2. Throughput (bulk read/write MiB/s) and setup time (cold and warm time to `hello`).
3. Recovery: time until requests succeed again after re-addressing an interface, and after a 10 s blackhole.
4. Cost: CPU time per MiB on both ends, client peak RSS, the agent container's peak anonymous memory, bytes on the
   wire per payload byte, and the size of the daemon binary with and without `iroh`.

Results: raw JSON per run in `bench/results/<date>/`, plus a generated report (`bench/report.ts`).

Running: `bench/docker/up.sh`, then `node bench/matrix.ts` on the host, then
`node bench/report.ts bench/results/<date>`.

### Results

From `bench/results/2026-12-22-02-23/` (504 runs; every table, with intervals, in its `REPORT.md`). Means of three runs;
"≈" marks cells the report cannot tell apart from the best of the row.

**Latency under load.** `lstat` p50 while two bulk reads run (ms):

| cell | LAN | WAN | Wi-Fi | cellular |
|---|---:|---:|---:|---:|
| QUIC, per request, direct | 2.0 | 71 | 36 | 111 ≈ |
| WS, per request (bench-only) | 16 | 62 ≈ | 27 | 100 |
| QUIC, per request, relayed | 2.5 | 433 | 1025 | 792 |
| QUIC, mux, direct | 8.4 | 884 | 2123 | 9151 |
| WS, mux (Radius today) | 27 | 2264 | 8149 | 16389 |
| ssh | 5.8 | 2053 | 8112 | 18322 |

Terminal echo under the same load follows the same order. On Wi-Fi and cellular, the single-stream cells mostly did not
get a terminal started or echoed within the 5 s window: ws-mux in none of its six runs there, ssh started terminals but
echoed in none. The report lists those runs instead of dropping them.

- What separates the cells is whether a request has its own stream, not TCP versus QUIC. QUIC with one multiplexed
  stream blocks nearly as badly as WebSocket with one (both queue every response behind the bulk data on one ordered
  stream), and a pool of WebSockets with a request each does as well as QUIC streams.
- The difference between the two per-request designs is small and mixed: QUIC is ahead on LAN (2 vs 16 ms, where the
  WS cell pays for the Node relay hop and bridge), the WS pool slightly ahead on Wi-Fi and cellular p50. The WS pool
  needs eight TCP+TLS connections through the relay and a channel protocol Radius does not offer; QUIC gets the same
  isolation from one connection.
- Relayed, QUIC streams lose most of the gain (433–1025 ms against 36–111 direct): the iroh relay carries every stream
  of a peer over one TCP connection, which brings head-of-line blocking back. Still 2–20× better than ws-mux.

**Recovery.** Longest gap in `lstat` every 50 ms (ms):

| cell | IP change: LAN | WAN | Wi-Fi | cellular | 10 s blackhole: LAN | cellular |
|---|---:|---:|---:|---:|---:|---:|
| QUIC, per request, direct | 64 | 105 | 194 | 341 | 10247 | 11071 |
| QUIC, per request, relayed | 64 | 363 | 306 | 423 | 13922 | 16347 |
| WS, mux (Radius today) | 167 | 632 | 705 | 793 | 14157 | 17224 |
| WS, per request (bench-only) | 1178 | 1606 | 1753 | 2062 | 10145 | 10475 |
| ssh | 309 | 1042 | 878 | 2124 | 14675 | 16655 |

QUIC migrates the connection to the new address; the WebSocket cells reconnect (the pooled cell reconnects every
channel, hence its slow IP-change recovery). After a blackhole, a TCP connection waits out its exponentially backed-off
retransmission timer: ws-mux, ssh and the relayed iroh path (TCP to the relay) come back 3–7 s after the network
does, direct QUIC within about a second, and the WS pool at once because it opens fresh connections.

**Throughput.** On LAN the QUIC cells move 330–380 MiB/s on one stream and 630–910 on four, the WebSocket cells 156–167
and 211–224, ssh 301 and 744; the WS numbers include the fake relay, a Node process, so they bound the fixture more than
Radius. On WAN, Wi-Fi and cellular every cell is bound by loss, not the link rate, and most single-stream differences
are inside the intervals. The WS pool wins four parallel downloads there (9.3 MiB/s on WAN against 3.1–4.5) because
its eight TCP flows take a larger share of the bottleneck than one congestion controller, not because it is more
efficient.

**Setup.** Cold connect to `hello`: QUIC 30 ms against 52–56 ms for WebSocket on LAN; indistinguishable on WAN (250–267
ms) and Wi-Fi (165–176 ms); WebSocket about 10 % faster on cellular (462 against 513–528 ms). Idle `lstat` is RTT-bound
everywhere; QUIC is 0.3 ms faster on LAN.

**Cost.**

- Agent CPU per MiB moved is lower for WebSocket on every profile: 1.21–1.26 against 1.44–1.74 ms/MiB on LAN, 4.0–6.0
  against 10.6–12.3 on WAN, 24.5–36 against 49–93 on cellular. User-space QUIC (with its own encryption and
  acknowledgement processing) costs 1.2–1.4× (LAN) and 2–3× (WAN, cellular) the CPU of kernel TCP plus TLS here.
- Wire bytes per payload byte: WebSocket 1.00–1.04, QUIC direct 1.03–1.08, QUIC relayed 1.04–1.12.
- The release binary grows from 5.5 MB to 12.7 MB with `iroh`.
- The agent container's peak anonymous memory is within 265–374 MiB on LAN for every cell (ssh highest), with no
  consistent ordering between transports.

**Summary.** Per byte, TCP with WebSocket is the more efficient transport: less CPU, fewer bytes. Under contention, a
stream per request is far more responsive than one multiplexed stream, on either transport, by one to two orders of
magnitude on lossy links; QUIC provides that on one connection, WebSocket only with a pool of connections. Direct QUIC
also recovers from an address change and from an outage fastest. Through a relay, iroh keeps the recovery from address
changes but loses most of the latency gain and recovers from outages like TCP.

### Threats to validity

- The Radius cells go through the test fixture's relay (`test/fixtures/agent-relay.ts`, Node), not production Radius.
  Its relay hop costs what that fixture costs; production may be faster or slower.
- The client side of the WebSocket cells is a Node bridge process; of the iroh cells a Rust one (`iroh-connect`).
  Client CPU and memory therefore compare bridges, not transports alone. p2 itself speaks Radius from Node.
- Every container shares one colima VM: CPU-heavy cells can slow the others' peers. Runs are sequential, never
  concurrent.
- netem shapes egress on the NAT routers' wan interfaces, half the RTT each way. It is not a real network: no
  cross-traffic, no bufferbloat beyond netem's queue, loss is independent per packet unless a profile says otherwise.
- The relayed iroh cell uses a local stock `iroh-relay` (`iroh.json` points the agent at it); n0's public relays add
  their own distance.
- Hole punching always succeeded in this topology (two cone NATs). On real networks some pairs only get the relayed
  path, whose numbers are much closer to the WebSocket cells.
- Three runs per cell: intervals under load on the lossy profiles are wide, and the report's "not distinguishable"
  is conservative (overlapping 95 % intervals).
- The WS pool (eight connections) gets more than a fair share of a congested link, which flatters its parallel
  throughput and, slightly, its latency under load.
- "Bulk read beside interactive load" counts whole 4 MiB reads, so below about 10 MiB/s it is coarse.
- Terminal start and echo samples stop at the end of the 5 s window, so on the slow profiles a single-stream cell's
  value is censored (listed as missing), and the report's means for those cells are over the runs that got one.
- Agent memory is the container's anonymous memory, which includes sshd and every pi-env process there, not pi-env's
  alone.
- The host interfered once: for ten minutes every LAN run of one batch was throttled identically (bulk exactly
  4.8 MiB/s in every cell). Those runs were discarded and rerun; the matrix was also restarted after the laptop slept.
  Both are visible in the commit history of `bench/`.
