//! The agent's iroh endpoint: accepts sessions from allowed endpoints and serves them as `serve` serves stdio.
//!
//! Files in the agent's data directory: `iroh.key` (the endpoint's secret key, hex, private), `iroh-allow.json` (the
//! endpoint ids allowed to connect, `{ "allow": [...] }`), and the optional `iroh.json` (`{ relays?, bind? }`: relay
//! URLs instead of n0's, a fixed UDP address to bind, and `relayCa`, the path of a DER certificate that relays' TLS may
//! chain to: for self-hosting and the benchmarks).

use super::wire::{self, BlockingRecv, BlockingSend, Frames};
use super::{ALPN, Mode};
use crate::errors::Failure;
use crate::exec;
use crate::frame::{CANCEL, ERROR, Frame, REQUEST, RESULT};
use crate::output::Route;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use iroh::{Endpoint, EndpointId, RelayMode, RelayUrl, SecretKey};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::mpsc;

/// How long a client may take to send its head.
const HEAD_TIMEOUT: Duration = Duration::from_secs(30);
const HEAD_LIMIT: usize = 1024;
/// Application close codes.
const CLOSE_DONE: u32 = 0;
const CLOSE_REFUSED: u32 = 1;
const CLOSE_SILENT: u32 = 2;
/// Request streams send below the control stream (docs/iroh.md).
const CONTROL_PRIORITY: i32 = 1;

/// Called with a session's groups when it starts (`true`) and ends (`false`).
pub type Register = Box<dyn Fn(&exec::Groups, bool) + Send + Sync>;

/// What the agent lends iroh sessions: its forwards, and a register of sessions' commands for its exit.
pub struct Host {
    pub forwards: Option<Arc<crate::agent::Forwards>>,
    pub sessions: Register,
}

/// The running endpoint, as sessions see it: the `irohAllow` operation.
pub struct IrohAgent {
    endpoint: Endpoint,
    allow: Mutex<HashSet<EndpointId>>,
    allow_path: PathBuf,
}

impl IrohAgent {
    /// `irohAllow { endpointId }` → `{ endpointId, relays, addrs }`: allow a client's endpoint (over a session the
    /// owner opened through Radius) and describe this one.
    pub fn handle(&self, op: &str, json: &Value) -> Result<Value, Failure> {
        debug_assert_eq!(op, "irohAllow");
        if let Some(id) = json.get("endpointId") {
            let id = id
                .as_str()
                .and_then(|id| EndpointId::from_str(id).ok())
                .ok_or_else(|| Failure::new("EINVAL", "endpointId is no iroh endpoint id"))?;
            let mut allow = self.allow.lock().unwrap();
            if allow.insert(id) {
                let ids: Vec<String> = allow.iter().map(|id| id.to_string()).collect();
                crate::agent::write_private_json(&self.allow_path, &json!({ "allow": ids }))
                    .map_err(|error| Failure::new("EIO", error))?;
            }
        }
        Ok(self.describe())
    }

    pub fn describe(&self) -> Value {
        let addr = self.endpoint.addr();
        json!({
            "endpointId": self.endpoint.id().to_string(),
            "relays": addr.relay_urls().map(|url| url.to_string()).collect::<Vec<_>>(),
            "addrs": addr.ip_addrs().map(|addr| addr.to_string()).collect::<Vec<_>>(),
        })
    }
}

/// Start the endpoint on a runtime of its own and accept sessions until the process ends.
pub fn start(data: &Path, host: Host) -> Result<Arc<IrohAgent>, String> {
    let secret = load_or_create_key(&data.join("iroh.key"))?;
    let config = read_json(&data.join("iroh.json"))?.unwrap_or(json!({}));
    let allow_path = data.join("iroh-allow.json");
    let allow: HashSet<EndpointId> = read_json(&allow_path)?
        .and_then(|value| value["allow"].as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|id| id.as_str().and_then(|id| EndpointId::from_str(id).ok()))
        .collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("pi-env-iroh")
        .enable_all()
        .build()
        .map_err(|error| format!("iroh runtime: {error}"))?;
    let endpoint = runtime.block_on(bind(secret, &config))?;
    let agent = Arc::new(IrohAgent {
        endpoint,
        allow: Mutex::new(allow),
        allow_path,
    });
    let host = Arc::new(host);
    {
        let agent = agent.clone();
        std::thread::Builder::new()
            .name("pi-env-iroh".into())
            .spawn(move || runtime.block_on(accept(agent, host)))
            .map_err(|error| format!("iroh thread: {error}"))?;
    }
    Ok(agent)
}

async fn bind(secret: SecretKey, config: &Value) -> Result<Endpoint, String> {
    // Listed relays mean a self-hosted setup, without n0's address lookup either; an empty list, no relay at all
    // (direct addresses only, as in tests). Without the field, n0's defaults.
    let mut builder = match config["relays"].as_array() {
        None => Endpoint::builder(iroh::endpoint::presets::N0),
        Some(urls) => {
            let relays: Vec<RelayUrl> = urls
                .iter()
                .filter_map(|url| url.as_str().and_then(|url| url.parse().ok()))
                .collect();
            Endpoint::builder(iroh::endpoint::presets::Minimal).relay_mode(if relays.is_empty() {
                RelayMode::Disabled
            } else {
                RelayMode::Custom(relays.into_iter().collect())
            })
        }
    };
    builder = builder
        .secret_key(secret)
        .alpns(vec![ALPN.to_vec()])
        .transport_config(super::transport_config());
    if let Some(addr) = config["bind"].as_str() {
        builder = builder
            .bind_addr(addr)
            .map_err(|error| format!("iroh bind address {addr}: {error}"))?;
    }
    if let Some(ca) = config["relayCa"].as_str() {
        builder = builder.ca_tls_config(super::relay_tls(Path::new(ca))?);
    }
    builder
        .bind()
        .await
        .map_err(|error| format!("iroh endpoint: {error}"))
}

async fn accept(agent: Arc<IrohAgent>, host: Arc<Host>) {
    while let Some(incoming) = agent.endpoint.accept().await {
        let agent = agent.clone();
        let host = host.clone();
        tokio::spawn(async move {
            let Ok(connection) = async { incoming.accept()?.await }.await else {
                return;
            };
            let remote = connection.remote_id();
            if !agent.allow.lock().unwrap().contains(&remote) {
                crate::agent::log_line(&format!("iroh: refused {remote}: not allowed"));
                connection.close(CLOSE_REFUSED.into(), b"not allowed");
                return;
            }
            if let Err(error) = session(connection.clone(), agent, host).await {
                crate::agent::log_line(&format!("iroh session {remote}: {error}"));
            }
            connection.close(CLOSE_DONE.into(), b"");
        });
    }
}

/// Serve one connection's session: read the head on the control stream, answer the sync line, then serve frames as
/// the head's mode maps them.
async fn session(connection: Connection, agent: Arc<IrohAgent>, host: Arc<Host>) -> io::Result<()> {
    let (mut control_send, mut control_recv) =
        connection.accept_bi().await.map_err(io::Error::other)?;
    let head = tokio::time::timeout(HEAD_TIMEOUT, wire::read_line(&mut control_recv, HEAD_LIMIT))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no head"))??;
    let (token, mode) = parse_head(&head)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid head"))?;
    control_send
        .write_all(format!("PI-ENV {token}\n").as_bytes())
        .await
        .map_err(io::Error::other)?;
    let _ = control_send.set_priority(CONTROL_PRIORITY);
    let groups: exec::Groups = Arc::new(Mutex::new(Default::default()));
    (host.sessions)(&groups, true);
    let session = crate::Session {
        groups: groups.clone(),
        forwards: host.forwards.clone(),
        iroh: Some(agent),
    };
    let handle = Handle::current();
    let silent = {
        let connection = connection.clone();
        move || connection.close(CLOSE_SILENT.into(), b"silent")
    };
    let writer = {
        let handle = handle.clone();
        move || {
            BufWriter::with_capacity(
                1 << 16,
                BlockingSend {
                    handle,
                    send: control_send,
                },
            )
        }
    };
    let served = match mode {
        Mode::Mux => {
            let input = BlockingRecv {
                handle: handle.clone(),
                recv: control_recv,
            };
            tokio::task::spawn_blocking(move || crate::run_session(input, writer, session, silent))
                .await
        }
        Mode::Streams => {
            let (frames, receiver) = mpsc::channel(256);
            let router = Arc::new(Router::default());
            tokio::spawn(control_reader(
                control_recv,
                frames.clone(),
                connection.clone(),
            ));
            tokio::spawn(accept_requests(connection.clone(), router.clone(), frames));
            let input = Frames {
                receiver,
                pending: Vec::new(),
                position: 0,
            };
            tokio::task::spawn_blocking(move || {
                crate::run_routed_session(input, writer, session, silent, router)
            })
            .await
        }
    };
    (host.sessions)(&groups, false);
    served.map_err(io::Error::other)?
}

/// The client's head `{"type":"pi-env","token":"<hex>","mode":"streams"|"mux"}`: its token and mode.
fn parse_head(line: &str) -> Option<(String, Mode)> {
    let head: Value = serde_json::from_str(line).ok()?;
    let token = head["token"].as_str()?;
    let valid = head["type"] == "pi-env"
        && (1..=64).contains(&token.len())
        && token
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    let mode = Mode::parse(head["mode"].as_str().unwrap_or("streams"))?;
    valid.then(|| (token.to_string(), mode))
}

/// Frames of the control stream into the merged input. The control stream's end is the session's end.
async fn control_reader(
    mut recv: RecvStream,
    frames: mpsc::Sender<Vec<u8>>,
    connection: Connection,
) {
    while let Ok(Some(raw)) = wire::read_raw(&mut recv).await {
        if frames.send(raw).await.is_err() {
            break;
        }
    }
    connection.close(CLOSE_DONE.into(), b"");
}

async fn accept_requests(
    connection: Connection,
    router: Arc<Router>,
    frames: mpsc::Sender<Vec<u8>>,
) {
    while let Ok((send, recv)) = connection.accept_bi().await {
        tokio::spawn(request_stream(send, recv, router.clone(), frames.clone()));
    }
}

/// One request's stream: its request frame first (registered with the router before the server sees it, so no reply
/// can miss the stream), then its cancel, if any. A stream the client reset or stopped cancels the request.
async fn request_stream(
    send: SendStream,
    mut recv: RecvStream,
    router: Arc<Router>,
    frames: mpsc::Sender<Vec<u8>>,
) {
    let Ok(Some(first)) = wire::read_raw(&mut recv).await else {
        return;
    };
    let (kind, id) = wire::kind_and_id(&first);
    if kind != REQUEST || id == 0 {
        return;
    }
    let (sink, outgoing) = mpsc::unbounded_channel();
    let room = Arc::new(Room::default());
    router.streams.lock().unwrap().insert(
        id,
        Sink {
            sink,
            room: room.clone(),
        },
    );
    if frames.send(first).await.is_err() {
        return;
    }
    tokio::spawn(request_writer(send, outgoing, room, id, frames.clone()));
    loop {
        match wire::read_raw(&mut recv).await {
            Ok(Some(raw)) if wire::kind_and_id(&raw) == (CANCEL, id) => {
                if frames.send(raw).await.is_err() {
                    return;
                }
            }
            // Nothing else belongs on a request stream; the client finishing its side is normal.
            Ok(Some(_)) | Ok(None) => return,
            Err(_) => {
                let _ = frames.send(cancel(id)).await;
                return;
            }
        }
    }
}

fn cancel(id: u32) -> Vec<u8> {
    wire::encode(&Frame::new(CANCEL, id, json!({}))).expect("a cancel encodes")
}

struct Out {
    frame: Frame,
    bulk: bool,
    unsent: Option<Arc<AtomicUsize>>,
}

/// Write one request's frames to its stream, control before bulk as the shared writer does, and finish the stream once
/// the request's result or error and everything queued before it went out.
async fn request_writer(
    mut send: SendStream,
    mut outgoing: mpsc::UnboundedReceiver<Out>,
    room: Arc<Room>,
    id: u32,
    frames: mpsc::Sender<Vec<u8>>,
) {
    let mut control = VecDeque::new();
    let mut bulk = VecDeque::new();
    let mut finished = false;
    loop {
        if control.is_empty() && bulk.is_empty() {
            if finished {
                break;
            }
            match outgoing.recv().await {
                Some(out) => queue(&mut control, &mut bulk, out),
                None => break,
            }
        }
        while let Ok(out) = outgoing.try_recv() {
            queue(&mut control, &mut bulk, out);
        }
        let Some(out) = control.pop_front().or_else(|| bulk.pop_front()) else {
            continue;
        };
        finished |= matches!(out.frame.kind, RESULT | ERROR);
        let written = match wire::encode(&out.frame) {
            Ok(raw) => send.write_all(&raw).await.is_ok(),
            Err(_) => false,
        };
        if out.bulk {
            room.release(out.frame.payload.len());
        }
        if let Some(unsent) = &out.unsent {
            unsent.fetch_sub(1, Ordering::SeqCst);
        }
        if !written {
            // The client stopped reading: as for a reset, the request is cancelled.
            room.close();
            let _ = frames.send(cancel(id)).await;
            for out in control.drain(..).chain(bulk.drain(..)) {
                drop_out(&room, out);
            }
            while let Ok(out) = outgoing.try_recv() {
                drop_out(&room, out);
            }
            return;
        }
    }
    room.close();
    let _ = send.finish();
}

fn queue(control: &mut VecDeque<Out>, bulk: &mut VecDeque<Out>, out: Out) {
    if out.bulk {
        bulk.push_back(out)
    } else {
        control.push_back(out)
    }
}

fn drop_out(room: &Room, out: Out) {
    if out.bulk {
        room.release(out.frame.payload.len());
    }
    if let Some(unsent) = &out.unsent {
        unsent.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Sink {
    sink: mpsc::UnboundedSender<Out>,
    room: Arc<Room>,
}

/// The request streams of a `streams` session by request id.
#[derive(Default)]
struct Router {
    streams: Mutex<HashMap<u32, Sink>>,
}

impl Route for Router {
    fn send(
        &self,
        frame: Frame,
        bulk: bool,
        unsent: Option<Arc<AtomicUsize>>,
    ) -> Result<(), (Frame, Option<Arc<AtomicUsize>>)> {
        let mut streams = self.streams.lock().unwrap();
        let Some(stream) = streams.get(&frame.id) else {
            return Err((frame, unsent));
        };
        let id = frame.id;
        let done = matches!(frame.kind, RESULT | ERROR);
        if bulk {
            stream.room.take(frame.payload.len());
        }
        if let Some(unsent) = &unsent {
            unsent.fetch_add(1, Ordering::SeqCst);
        }
        if let Err(mpsc::error::SendError(out)) = stream.sink.send(Out {
            frame,
            bulk,
            unsent,
        }) {
            // The stream is gone (the client stopped it): what it would have carried is dropped.
            drop_out(&stream.room, out);
        }
        if done {
            streams.remove(&id);
        }
        Ok(())
    }

    fn wait_for_room(&self, id: u32, limit: usize, stop: &AtomicBool) -> bool {
        let room = self
            .streams
            .lock()
            .unwrap()
            .get(&id)
            .map(|stream| stream.room.clone());
        match room {
            Some(room) => {
                room.wait(limit, stop);
                true
            }
            None => false,
        }
    }
}

/// Unsent bulk bytes of one request stream.
#[derive(Default)]
struct Room {
    state: Mutex<(usize, bool)>,
    drained: Condvar,
}

impl Room {
    fn take(&self, bytes: usize) {
        self.state.lock().unwrap().0 += bytes;
    }

    fn release(&self, bytes: usize) {
        let mut state = self.state.lock().unwrap();
        state.0 = state.0.saturating_sub(bytes);
        self.drained.notify_all();
    }

    fn close(&self) {
        self.state.lock().unwrap().1 = true;
        self.drained.notify_all();
    }

    fn wait(&self, limit: usize, stop: &AtomicBool) {
        let mut state = self.state.lock().unwrap();
        while state.0 > limit && !state.1 && !stop.load(Ordering::SeqCst) {
            state = self
                .drained
                .wait_timeout(state, Duration::from_millis(100))
                .unwrap()
                .0;
        }
    }
}

fn load_or_create_key(path: &Path) -> Result<SecretKey, String> {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let bytes =
                decode_hex(text.trim()).ok_or(format!("{}: not a hex key", path.display()))?;
            Ok(SecretKey::from_bytes(&bytes))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let secret = SecretKey::generate();
            let hex: String = secret
                .to_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            crate::agent::write_private(path, hex.as_bytes())
                .map_err(|error| format!("{}: {error}", path.display()))?;
            Ok(secret)
        }
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}

pub fn decode_hex(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}

fn read_json(path: &Path) -> Result<Option<Value>, String> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| format!("{}: {error}", path.display())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_heads() {
        assert_eq!(
            parse_head(r#"{"type":"pi-env","token":"ab12","mode":"mux"}"#),
            Some(("ab12".into(), Mode::Mux))
        );
        assert_eq!(
            parse_head(r#"{"type":"pi-env","token":"ab12"}"#),
            Some(("ab12".into(), Mode::Streams))
        );
        assert_eq!(parse_head(r#"{"type":"pi-env","token":"XY"}"#), None);
        assert_eq!(
            parse_head(r#"{"type":"pi-env","token":"ab","mode":"udp"}"#),
            None
        );
    }
}
