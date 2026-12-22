//! The single writer of stdout. Control frames (results, errors, pings, watch events) always go before bulk command
//! output, so a slow link delays output but never a cancel's result or a ping. Bulk output is bounded: readers of
//! commands without an output window wait while too much of it is unsent, which slows the command down like a full
//! pipe would.
//!
//! A transport with a stream per request (docs/iroh.md) installs a `Route`: frames of a request it carries go to that
//! request's stream, with the same control-before-bulk order and the same bulk limit per stream, so a slow stream
//! holds up only its own request.

use crate::frame::{self, Frame};
use std::collections::VecDeque;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

/// Unsent bulk bytes above which unwindowed command output waits.
const BULK_LIMIT: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct Queues {
    control: VecDeque<Frame>,
    bulk: VecDeque<(Frame, Option<Arc<AtomicUsize>>)>,
    bulk_bytes: usize,
    closed: bool,
}

/// Where frames of requests with streams of their own go (docs/iroh.md).
pub trait Route: Send + Sync {
    /// Take `frame` for its request's stream, or hand it back when the request has none (it goes to the shared queue).
    fn send(
        &self,
        frame: Frame,
        bulk: bool,
        unsent: Option<Arc<AtomicUsize>>,
    ) -> Result<(), (Frame, Option<Arc<AtomicUsize>>)>;
    /// Wait while request `id`'s stream has more than `limit` bulk bytes unsent, unless `stop` is set; false when
    /// the request has no stream of its own.
    fn wait_for_room(&self, id: u32, limit: usize, stop: &AtomicBool) -> bool;
}

#[derive(Default)]
pub struct Output {
    route: OnceLock<Arc<dyn Route>>,
    queues: Mutex<Queues>,
    /// Signalled when a frame is queued or the writer stops.
    queued: Condvar,
    /// Signalled when bulk bytes were written.
    drained: Condvar,
}

impl Output {
    /// Send frames of requests with streams of their own through `route` from now on; set once, before serving.
    #[cfg(feature = "iroh")]
    pub fn set_route(&self, route: Arc<dyn Route>) {
        let _ = self.route.set(route);
    }

    pub fn control(&self, frame: Frame) {
        let frame = match self.route.get() {
            Some(route) => match route.send(frame, false, None) {
                Ok(()) => return,
                Err((frame, _)) => frame,
            },
            None => frame,
        };
        let mut queues = self.queues.lock().unwrap();
        queues.control.push_back(frame);
        self.queued.notify_one();
    }

    /// Queue bulk output; `unsent` counts this sender's frames until they are written.
    pub fn bulk(&self, frame: Frame, unsent: Option<Arc<AtomicUsize>>) {
        let (frame, unsent) = match self.route.get() {
            Some(route) => match route.send(frame, true, unsent) {
                Ok(()) => return,
                Err(back) => back,
            },
            None => (frame, unsent),
        };
        let mut queues = self.queues.lock().unwrap();
        queues.bulk_bytes += frame.payload.len();
        if let Some(counter) = &unsent {
            counter.fetch_add(1, Ordering::SeqCst);
        }
        queues.bulk.push_back((frame, unsent));
        self.queued.notify_one();
    }

    /// Wait while more than the bulk limit is unsent (on request `id`'s own stream, if it has one), unless `stop` is set.
    fn wait_for_room(&self, id: u32, stop: &AtomicBool) {
        if let Some(route) = self.route.get()
            && route.wait_for_room(id, BULK_LIMIT, stop)
        {
            return;
        }
        let mut queues = self.queues.lock().unwrap();
        while queues.bulk_bytes > BULK_LIMIT && !queues.closed && !stop.load(Ordering::SeqCst) {
            queues = self
                .drained
                .wait_timeout(queues, Duration::from_millis(100))
                .unwrap()
                .0;
        }
    }

    pub fn close(&self) {
        let mut queues = self.queues.lock().unwrap();
        queues.closed = true;
        self.queued.notify_all();
        self.drained.notify_all();
    }

    /// Write frames to `writer` until closed or a write fails.
    pub fn run(&self, writer: &mut impl Write) {
        loop {
            let (frame, unsent) = {
                let mut queues = self.queues.lock().unwrap();
                loop {
                    if let Some(frame) = queues.control.pop_front() {
                        break (frame, None);
                    }
                    if let Some((frame, unsent)) = queues.bulk.pop_front() {
                        queues.bulk_bytes -= frame.payload.len();
                        break (frame, unsent);
                    }
                    if queues.closed {
                        return;
                    }
                    queues = self.queued.wait(queues).unwrap();
                }
            };
            let failed = frame::write_frame(writer, &frame).is_err();
            if let Some(counter) = unsent {
                counter.fetch_sub(1, Ordering::SeqCst);
            }
            self.drained.notify_all();
            if failed {
                self.close();
                return;
            }
        }
    }
}

/// Backpressure for the readers of one command: like a full pipe, a reader that read a chunk waits for room before it
/// reads the next. A reader counts as held while it hands a chunk over and waits, so the command can tell a reader the
/// link holds up from a pipe that went silent.
#[derive(Clone)]
pub struct Gate {
    output: Arc<Output>,
    id: u32,
    held: Arc<AtomicUsize>,
}

impl Gate {
    /// The gate of request `id`'s readers.
    pub fn new(output: &Arc<Output>, id: u32) -> Gate {
        Gate {
            output: output.clone(),
            id,
            held: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Run `deliver` for a chunk just read, then wait for room unless `stop` is set; returns what `deliver` returned.
    pub fn pass(&self, stop: &AtomicBool, deliver: impl FnOnce() -> bool) -> bool {
        self.held.fetch_add(1, Ordering::SeqCst);
        let delivered = deliver();
        self.output.wait_for_room(self.id, stop);
        self.held.fetch_sub(1, Ordering::SeqCst);
        delivered
    }

    /// Whether a reader is handing over a chunk or waiting for room: its silence is not the end of the output.
    pub fn held(&self) -> bool {
        self.held.load(Ordering::SeqCst) > 0
    }
}
