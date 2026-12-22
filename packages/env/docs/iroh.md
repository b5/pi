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
