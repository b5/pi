//! `pi-env iroh-connect`: the client's bridge. It speaks stdio exactly as `pi-env serve` does, so the TypeScript
//! `Connection` runs it like any daemon command, and maps the frames onto an iroh connection to an agent.
//!
//! ```text
//! pi-env iroh-connect <endpoint-id> [--relay URL]... [--addr IP:PORT]... [--mode streams|mux] [--key FILE]
//!                     [--relay-ca DER] [--stats FILE] serve --token <hex>
//! ```
//!
//! Requests go out in arrival order. In `streams` mode a request opens its own stream, unless its operation belongs on
//! the control stream (`CONTROL_OPS`); a cancel follows its request; pings and everything else take the control
//! stream. Replies are merged into stdout whole frames at a time.

use super::wire::{self, kind_and_id};
use super::{ALPN, CONTROL_OPS, Mode};
use crate::frame::{CANCEL, ERROR, MAX_FRAME, REQUEST, RESULT};
use iroh::endpoint::{Connection, RecvStream, SendStream};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey};
use serde_json::json;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Instant;
use tokio::sync::mpsc;

struct Options {
    id: EndpointId,
    relays: Vec<RelayUrl>,
    addrs: Vec<SocketAddr>,
    mode: Mode,
    key: Option<PathBuf>,
    relay_ca: Option<PathBuf>,
    stats: Option<PathBuf>,
    token: String,
}

pub const USAGE: &str = "pi-env iroh-connect <endpoint-id> [--relay URL]... [--addr IP:PORT]... [--mode streams|mux] \
[--key FILE] [--relay-ca DER] [--stats FILE] serve --token <hex>";

fn parse(args: &[String]) -> Result<Options, String> {
    let mut args = args.iter();
    let id = args
        .next()
        .and_then(|id| EndpointId::from_str(id).ok())
        .ok_or("the first argument is the agent's endpoint id")?;
    let mut options = Options {
        id,
        relays: Vec::new(),
        addrs: Vec::new(),
        mode: Mode::Streams,
        key: None,
        relay_ca: None,
        stats: None,
        token: String::new(),
    };
    while let Some(arg) = args.next() {
        let mut value = |name: &str| args.next().cloned().ok_or(format!("{name} needs a value"));
        match arg.as_str() {
            "--relay" => options.relays.push(
                value("--relay")?
                    .parse()
                    .map_err(|_| "invalid --relay URL")?,
            ),
            "--addr" => options
                .addrs
                .push(value("--addr")?.parse().map_err(|_| "invalid --addr")?),
            "--mode" => {
                options.mode = Mode::parse(&value("--mode")?).ok_or("--mode is streams or mux")?
            }
            "--key" => options.key = Some(value("--key")?.into()),
            "--stats" => options.stats = Some(value("--stats")?.into()),
            "--relay-ca" => options.relay_ca = Some(value("--relay-ca")?.into()),
            // What `Connection` appends to its command: `serve --token <hex>`.
            "serve" => {}
            "--token" => options.token = value("--token")?,
            other => return Err(format!("unknown option {other}")),
        }
    }
    if options.token.is_empty() {
        return Err("missing serve --token <hex>".into());
    }
    Ok(options)
}

/// Run the bridge until stdin or the connection ends; returns the exit code.
pub fn main(args: &[String]) -> i32 {
    let options = match parse(args) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("pi-env iroh-connect: {error}");
            eprintln!("usage: {USAGE}");
            return 2;
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a tokio runtime");
    match runtime.block_on(run(options)) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("pi-env iroh-connect: {error}");
            1
        }
    }
}

async fn run(options: Options) -> io::Result<()> {
    let started = Instant::now();
    let secret = match &options.key {
        Some(path) => client_key(path)?,
        None => SecretKey::generate(),
    };
    let mut builder = if options.relays.is_empty() && options.addrs.is_empty() {
        Endpoint::builder(iroh::endpoint::presets::N0)
    } else {
        Endpoint::builder(iroh::endpoint::presets::Minimal).relay_mode(
            if options.relays.is_empty() {
                RelayMode::Disabled
            } else {
                RelayMode::Custom(options.relays.iter().cloned().collect())
            },
        )
    };
    builder = builder
        .secret_key(secret)
        .transport_config(super::transport_config());
    if let Some(ca) = &options.relay_ca {
        builder = builder.ca_tls_config(super::relay_tls(ca).map_err(io::Error::other)?);
    }
    let endpoint = builder.bind().await.map_err(io::Error::other)?;
    let mut addr = EndpointAddr::new(options.id);
    for relay in &options.relays {
        addr = addr.with_relay_url(relay.clone());
    }
    for ip in &options.addrs {
        addr = addr.with_ip_addr(*ip);
    }
    let connection = endpoint
        .connect(addr, ALPN)
        .await
        .map_err(io::Error::other)?;
    let connected = started.elapsed();
    let (mut control_send, mut control_recv) =
        connection.open_bi().await.map_err(io::Error::other)?;
    let head = json!({ "type": "pi-env", "token": options.token, "mode": options.mode.name() });
    control_send
        .write_all(format!("{head}\n").as_bytes())
        .await
        .map_err(io::Error::other)?;
    let sync = wire::read_line(&mut control_recv, 1024).await?;
    if sync != format!("PI-ENV {}", options.token) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected sync line",
        ));
    }

    let (stdout, stdout_frames) = mpsc::channel::<Vec<u8>>(256);
    let writer = std::thread::spawn(move || write_stdout(format!("{sync}\n"), stdout_frames));
    let (stdin_frames, mut stdin) = mpsc::channel::<Vec<u8>>(64);
    std::thread::spawn(move || read_stdin(stdin_frames));

    tokio::spawn(read_frames(control_recv, stdout.clone(), None));
    let control = spawn_writer(control_send);
    let mut streams: HashMap<u32, mpsc::UnboundedSender<Vec<u8>>> = HashMap::new();
    let (finished, mut finished_ids) = mpsc::unbounded_channel::<u32>();
    // `Connection.close` ends a daemon with SIGTERM: like stdin's end, close the connection cleanly.
    let terminated = terminated();
    tokio::pin!(terminated);
    loop {
        tokio::select! {
            () = &mut terminated => break,
            raw = stdin.recv() => {
                let Some(raw) = raw else { break };
                let (kind, id) = kind_and_id(&raw);
                let own_stream = options.mode == Mode::Streams
                    && kind == REQUEST
                    && !wire::op(&raw).is_some_and(|op| CONTROL_OPS.contains(&op.as_str()));
                if own_stream {
                    let (sink, frames) = mpsc::unbounded_channel();
                    let _ = sink.send(raw);
                    streams.insert(id, sink);
                    tokio::spawn(request(connection.clone(), frames, stdout.clone(), id, finished.clone()));
                } else if let (CANCEL, Some(stream)) = (kind, streams.get(&id)) {
                    let _ = stream.send(raw);
                } else {
                    let _ = control.send(raw);
                }
            }
            Some(id) = finished_ids.recv() => {
                // Dropping the sink finishes the stream's send side.
                streams.remove(&id);
            }
            reason = connection.closed() => {
                drop(stdout);
                let _ = writer.join();
                write_stats(&options, &connection, connected);
                return Err(io::Error::other(format!("connection lost: {reason}")));
            }
        }
    }
    // stdin ended: the client is done, as when `serve`'s stdin ends.
    write_stats(&options, &connection, connected);
    connection.close(0u32.into(), b"");
    endpoint.close().await;
    drop(stdout);
    let _ = writer.join();
    Ok(())
}

/// Resolves on SIGTERM (never elsewhere).
async fn terminated() {
    #[cfg(unix)]
    if let Ok(mut signal) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        signal.recv().await;
        return;
    }
    std::future::pending::<()>().await
}

/// A request's stream: open it, write its frames (the request, then a cancel) as they come, and merge its replies.
async fn request(
    connection: Connection,
    mut frames: mpsc::UnboundedReceiver<Vec<u8>>,
    stdout: mpsc::Sender<Vec<u8>>,
    id: u32,
    finished: mpsc::UnboundedSender<u32>,
) {
    let Ok((mut send, recv)) = connection.open_bi().await else {
        return;
    };
    tokio::spawn(read_frames(recv, stdout, Some((id, finished))));
    while let Some(raw) = frames.recv().await {
        if send.write_all(&raw).await.is_err() {
            return;
        }
    }
    let _ = send.finish();
}

fn spawn_writer(mut send: SendStream) -> mpsc::UnboundedSender<Vec<u8>> {
    let (sink, mut frames) = mpsc::unbounded_channel::<Vec<u8>>();
    tokio::spawn(async move {
        while let Some(raw) = frames.recv().await {
            if send.write_all(&raw).await.is_err() {
                return;
            }
        }
        let _ = send.finish();
    });
    sink
}

/// Frames of a stream to stdout; for a request stream, report its id once its result or error arrived.
async fn read_frames(
    mut recv: RecvStream,
    stdout: mpsc::Sender<Vec<u8>>,
    request: Option<(u32, mpsc::UnboundedSender<u32>)>,
) {
    while let Ok(Some(raw)) = wire::read_raw(&mut recv).await {
        let (kind, id) = kind_and_id(&raw);
        if stdout.send(raw).await.is_err() {
            return;
        }
        if let Some((request, finished)) = &request
            && id == *request
            && matches!(kind, RESULT | ERROR)
        {
            let _ = finished.send(id);
        }
    }
}

fn read_stdin(frames: mpsc::Sender<Vec<u8>>) {
    let mut stdin = io::stdin().lock();
    loop {
        let mut length = [0u8; 4];
        if stdin.read_exact(&mut length).is_err() {
            return;
        }
        let body = u32::from_be_bytes(length) as usize;
        if !(9..=MAX_FRAME).contains(&body) {
            eprintln!("pi-env iroh-connect: frame length out of range");
            return;
        }
        let mut raw = vec![0u8; 4 + body];
        raw[..4].copy_from_slice(&length);
        if stdin.read_exact(&mut raw[4..]).is_err() || frames.blocking_send(raw).is_err() {
            return;
        }
    }
}

fn write_stdout(sync: String, mut frames: mpsc::Receiver<Vec<u8>>) {
    let mut stdout = io::BufWriter::with_capacity(1 << 20, io::stdout().lock());
    if stdout
        .write_all(sync.as_bytes())
        .and_then(|()| stdout.flush())
        .is_err()
    {
        return;
    }
    while let Some(raw) = frames.blocking_recv() {
        if stdout.write_all(&raw).is_err() {
            return;
        }
        while let Ok(raw) = frames.try_recv() {
            if stdout.write_all(&raw).is_err() {
                return;
            }
        }
        if stdout.flush().is_err() {
            return;
        }
    }
}

/// `pi-env iroh-key <file>`: print the endpoint id of the client key in `file`, creating the key on first use, so the
/// owner can allow it (`irohAllow`) before connecting.
pub fn key_main(args: &[String]) -> i32 {
    let Some(path) = args.first() else {
        eprintln!("usage: pi-env iroh-key <file>");
        return 2;
    };
    match client_key(std::path::Path::new(path)) {
        Ok(secret) => {
            println!("{}", secret.public());
            0
        }
        Err(error) => {
            eprintln!("pi-env iroh-key: {error}");
            1
        }
    }
}

/// The client's endpoint key in `path` (hex), created on first use.
fn client_key(path: &std::path::Path) -> io::Result<SecretKey> {
    match std::fs::read_to_string(path) {
        Ok(text) => super::serve::decode_hex(text.trim())
            .map(|bytes| SecretKey::from_bytes(&bytes))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "not a hex key")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let secret = SecretKey::generate();
            let hex: String = secret
                .to_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            crate::agent::write_private(path, hex.as_bytes())?;
            Ok(secret)
        }
        Err(error) => Err(error),
    }
}

/// For the benchmarks: the connection's setup time, path and transport counters, as JSON in `--stats`.
fn write_stats(options: &Options, connection: &Connection, connected: std::time::Duration) {
    let Some(path) = &options.stats else { return };
    let stats = connection.stats();
    let relayed = connection
        .paths()
        .iter()
        .any(|path| path.is_selected() && path.is_relay());
    let report = json!({
        "mode": options.mode.name(),
        "connectMs": connected.as_secs_f64() * 1000.0,
        "relayed": relayed,
        "udpTxBytes": stats.udp_tx.bytes,
        "udpRxBytes": stats.udp_rx.bytes,
        "sentPackets": stats.sent_packets,
        "lostPackets": stats.lost_packets,
    });
    let _ = std::fs::write(path, report.to_string());
}
