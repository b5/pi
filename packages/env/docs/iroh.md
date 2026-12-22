# pi-env over iroh (experimental)

Status: design for an experiment on the `b5/pi` fork. The goal is to measure, not to advocate: does a QUIC stream per
request over iroh beat the multiplexed WebSocket that pi-env uses through Radius today, and by how much on each metric?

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

The daemon's `Output` priority queue is split per stream. Priority across streams becomes QUIC stream priority:
control > results > events/bulk.

### Components

- `pi-env iroh-connect <endpoint-id> [--relay URL]` (client bridge): speaks stdio to Node exactly as `pi-env serve`
  does, parses frames, opens a request stream per request id, and merges the replies back into stdout. The TypeScript
  `Connection` does not change; `irohConnection()` in `src/iroh.ts` only starts the bridge.
- `pi-env agent` runs an iroh endpoint next to its Radius relay host when built with the cargo feature `iroh`. The
  secret key lives in the state directory (`iroh.key`, mode 0600). Sessions are served by the same `serve_session`.
- Runtime: a tokio runtime that exists only in the `iroh` module; streams bridge into the threaded server through
  blocking channels. Without the feature, the binary is unchanged.

### Trust

Radius stays the root of trust. Over an authenticated Radius env session, the owner's client sends
`irohAllow { endpointId }`, and the agent answers with its own `{ endpointId, relays }`. The agent accepts iroh
connections only from EndpointIds on its allowlist (`iroh-allow.json`). Sessions still open with the token sync, as
on every other transport.

### Relay

Configurable in `agent.json` (`iroh.relays`); default: n0's public relays. Benchmarks use a local stock `iroh-relay`.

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

Network profiles (Linux `tc netem`, Docker): LAN (1 ms, 0 %), WAN (40 ms RTT, 0.1 %, 100 Mbit), lossy Wi-Fi
(20 ms, 2 %, 30 Mbit, jitter), cellular (80 ms, 1 %, 10 Mbit, jitter). Five runs per cell, with 95 % confidence
intervals.

Metrics:

1. Latency under load: p50/p99/p99.9 of `lstat` and of `ptyWrite` echo while a bulk `pread` and an `exec` output
   flood run.
2. Throughput (bulk read/write MiB/s) and setup time (cold and warm time to `hello`).
3. Recovery: time until requests succeed again after re-addressing an interface, and after a 10 s blackhole.
4. Cost: CPU time and peak RSS on both ends, bytes on the wire per payload byte, and the size of the daemon binary
   with and without `iroh`.

Results: raw JSON per run in `bench/results/<date>/`, plus a generated report (`bench/report.ts`).

Running: `bench/docker/up.sh`, then `node bench/matrix.ts` on the host, then `node bench/report.ts bench/results/<date>`.

### Threats to validity

- The Radius cells go through the test fixture's relay (`test/fixtures/agent-relay.ts`, Node), not production Radius.
  Its relay hop costs what that fixture costs; production may be faster or slower.
- The client side of the WebSocket cells is a Node bridge process; of the iroh cells a Rust one (`iroh-connect`).
  Client CPU and memory therefore compare bridges, not transports alone. p2 itself speaks Radius from Node.
- Every container shares one colima VM: CPU-heavy cells can slow the others' peers. Runs are sequential, never
  concurrent.
- netem shapes egress on the NAT routers' wan interfaces, half the RTT each way. It is not a real network: no
  cross-traffic, no bufferbloat beyond netem's queue, loss is independent per packet unless a profile says otherwise.
- The relayed iroh cell uses a local stock `iroh-relay`; n0's public relays add their own distance.
