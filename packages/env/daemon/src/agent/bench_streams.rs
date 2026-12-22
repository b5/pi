//! Benchmarks only (cargo feature `bench`, docs/iroh.md "Benchmarks"): a pi-env session over Radius env channels with
//! a channel per request, the WebSocket counterpart of iroh's stream per request. Radius offers nothing like it; it
//! exists to separate the cost of the transport from the cost of mapping requests onto streams.
//!
//! The control channel's head is `{"type":"pi-env","token":"<hex>","mode":"streams"}`; after the sync line the agent
//! sends a text message `{"session":"<id>"}`. Request channels start with `{"type":"pi-env-request","session":"<id>"}`
//! and then carry requests one after another, each a request frame (and maybe its cancel) out and that request's
//! frames back, every frame its own binary message. A client keeps a pool of them, as HTTP/1.1 keeps connections:
//! a channel is reused once its request finished. Closing a channel cancels its unfinished requests.

use super::channel::{Input, Output};
use super::ws::{Socket, WsMessage};
use crate::exec;
use crate::frame::{CANCEL, REQUEST};
use crate::iroh::route::{self, Pending, Router};
use crate::iroh::wire::{self, Frames};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread;
use tokio::sync::mpsc;

struct Shared {
    router: Arc<Router>,
    frames: mpsc::Sender<Vec<u8>>,
    channels: Mutex<Vec<Arc<Socket>>>,
}

/// Sessions by id, while their control channel lasts.
static SESSIONS: LazyLock<Mutex<HashMap<String, Arc<Shared>>>> = LazyLock::new(Default::default);

/// Serve a control channel: the session, its in-order operations and pings. Its end ends the session.
pub fn serve_control(socket: &Arc<Socket>, session: crate::Session, groups: exec::Groups) {
    let id: String = (0..16)
        .map(|_| format!("{:x}", fastrand_nibble()))
        .collect();
    if socket
        .send(WsMessage::text(format!(r#"{{"session":"{id}"}}"#)))
        .is_err()
    {
        return;
    }
    let (frames, receiver) = mpsc::channel(256);
    let shared = Arc::new(Shared {
        router: Arc::new(Router::default()),
        frames,
        channels: Mutex::new(Vec::new()),
    });
    SESSIONS.lock().unwrap().insert(id.clone(), shared.clone());
    {
        let socket = socket.clone();
        let shared = shared.clone();
        let id = id.clone();
        thread::spawn(move || {
            let mut input = Input::new(socket);
            while let Ok(Some(raw)) = wire::read_raw_blocking(&mut input) {
                if shared.frames.blocking_send(raw).is_err() {
                    break;
                }
            }
            // The control channel ended: so does the session, and every request channel with it.
            SESSIONS.lock().unwrap().remove(&id);
            for channel in shared.channels.lock().unwrap().drain(..) {
                channel.terminate();
            }
        });
    }
    let router = shared.router.clone();
    drop(shared);
    let output = socket.clone();
    let silent = socket.clone();
    let _ = crate::run_routed_session(
        Frames {
            receiver,
            pending: Vec::new(),
            position: 0,
        },
        move || Output::new(output),
        session,
        move || silent.terminate(),
        router,
    );
    drop(groups);
}

/// Serve a request channel of session `id` until it closes.
pub fn serve_request(socket: &Arc<Socket>, id: &str) {
    let Some(shared) = SESSIONS.lock().unwrap().get(id).cloned() else {
        return socket.close(1008, "no such session");
    };
    shared.channels.lock().unwrap().push(socket.clone());
    let active: Arc<Mutex<HashSet<u32>>> = Default::default();
    let mut input = Input::new(socket.clone());
    while let Ok(Some(raw)) = wire::read_raw_blocking(&mut input) {
        let (kind, request) = wire::kind_and_id(&raw);
        match kind {
            REQUEST if request != 0 => {
                let (outgoing, room) = shared.router.register(request);
                active.lock().unwrap().insert(request);
                if shared.frames.blocking_send(raw).is_err() {
                    break;
                }
                let socket = socket.clone();
                let active = active.clone();
                thread::spawn(move || {
                    write_request(&socket, outgoing, &room);
                    active.lock().unwrap().remove(&request);
                });
            }
            CANCEL if shared.frames.blocking_send(raw).is_err() => break,
            _ => {}
        }
    }
    for request in active.lock().unwrap().drain() {
        let _ = shared.frames.blocking_send(route::cancel(request));
    }
    shared
        .channels
        .lock()
        .unwrap()
        .retain(|channel| !Arc::ptr_eq(channel, socket));
}

/// Write one request's frames, each a binary message, until its result or error went out.
fn write_request(
    socket: &Socket,
    mut outgoing: mpsc::UnboundedReceiver<route::Out>,
    room: &route::Room,
) {
    let mut pending = Pending::default();
    loop {
        if pending.is_empty() {
            if pending.finished {
                break;
            }
            match outgoing.blocking_recv() {
                Some(out) => pending.push(out),
                None => break,
            }
        }
        while let Ok(out) = outgoing.try_recv() {
            pending.push(out);
        }
        let Some(out) = pending.pop() else { continue };
        let sent = wire::encode(&out.frame)
            .ok()
            .is_some_and(|raw| socket.send(WsMessage::binary(raw)).is_ok());
        route::settle(room, &out);
        if !sent {
            return pending.abandon(room, &mut outgoing);
        }
    }
    room.close();
}

/// A random nibble for session ids: the per-process RandomState is seeded from the OS.
fn fastrand_nibble() -> u64 {
    use std::hash::{BuildHasher, RandomState};
    RandomState::new().hash_one(std::time::SystemTime::now()) & 0xf
}
