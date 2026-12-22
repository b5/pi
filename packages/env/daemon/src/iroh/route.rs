//! A session's request streams by request id, for transports with a stream per request (docs/iroh.md): QUIC streams
//! over iroh, and the benchmarks' WebSocket channels. The server's `Output` hands a request's frames to its stream's
//! queue; the transport's writer for that stream drains it with `Pending`, control frames before bulk, as the shared
//! writer does, and the stream's own bulk limit holds back only that request's readers.

use super::wire;
use crate::frame::{CANCEL, ERROR, Frame, RESULT};
use crate::output::Route;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

/// A frame on its way to a request's stream.
pub struct Out {
    pub frame: Frame,
    bulk: bool,
    unsent: Option<Arc<AtomicUsize>>,
}

/// The request streams of a session.
#[derive(Default)]
pub struct Router {
    streams: Mutex<HashMap<u32, Sink>>,
}

struct Sink {
    sink: mpsc::UnboundedSender<Out>,
    room: Arc<Room>,
}

impl Router {
    /// Give request `id` a stream from now on: its frames arrive on the receiver; `Room` counts what is unsent.
    /// Register before the server sees the request, so no reply can miss the stream.
    pub fn register(&self, id: u32) -> (mpsc::UnboundedReceiver<Out>, Arc<Room>) {
        let (sink, outgoing) = mpsc::unbounded_channel();
        let room = Arc::new(Room::default());
        self.streams.lock().unwrap().insert(
            id,
            Sink {
                sink,
                room: room.clone(),
            },
        );
        (outgoing, room)
    }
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
            settle(&stream.room, &out);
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

/// What a stream's writer has taken from its queue and not written yet: control frames go first.
#[derive(Default)]
pub struct Pending {
    control: VecDeque<Out>,
    bulk: VecDeque<Out>,
    /// The request's result or error was taken: the stream ends once the rest is written.
    pub finished: bool,
}

impl Pending {
    pub fn push(&mut self, out: Out) {
        if out.bulk {
            self.bulk.push_back(out)
        } else {
            self.control.push_back(out)
        }
    }

    pub fn is_empty(&self) -> bool {
        self.control.is_empty() && self.bulk.is_empty()
    }

    /// The next frame to write.
    pub fn pop(&mut self) -> Option<Out> {
        let out = self.control.pop_front().or_else(|| self.bulk.pop_front())?;
        self.finished |= matches!(out.frame.kind, RESULT | ERROR);
        Some(out)
    }

    /// The stream failed: drop everything still queued, so no reader waits for room that never comes.
    pub fn abandon(&mut self, room: &Room, outgoing: &mut mpsc::UnboundedReceiver<Out>) {
        room.close();
        for out in self.control.drain(..).chain(self.bulk.drain(..)) {
            settle(room, &out);
        }
        while let Ok(out) = outgoing.try_recv() {
            settle(room, &out);
        }
    }
}

/// `out` was written (or dropped): release its room and its sender's count.
pub fn settle(room: &Room, out: &Out) {
    if out.bulk {
        room.release(out.frame.payload.len());
    }
    if let Some(unsent) = &out.unsent {
        unsent.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A cancel of request `id` as on the wire: what a stream that failed or was reset tells the server.
pub fn cancel(id: u32) -> Vec<u8> {
    wire::encode(&Frame::new(CANCEL, id, json!({}))).expect("a cancel encodes")
}

/// Unsent bulk bytes of one request stream.
#[derive(Default)]
pub struct Room {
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

    /// The stream ended: readers stop waiting for it.
    pub fn close(&self) {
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
