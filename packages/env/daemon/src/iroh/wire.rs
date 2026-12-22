//! Frames on QUIC streams, and the blocking adapters that let the threaded server read and write them.

use crate::frame::{self, Frame, MAX_FRAME};
use iroh::endpoint::{RecvStream, SendStream};
use std::io::{self, Read, Write};
use tokio::runtime::Handle;
use tokio::sync::mpsc;

/// The head of a raw frame: its type and request id.
pub fn kind_and_id(raw: &[u8]) -> (u8, u32) {
    (raw[4], u32::from_be_bytes([raw[5], raw[6], raw[7], raw[8]]))
}

/// The `op` of a raw request frame, if its JSON has one.
pub fn op(raw: &[u8]) -> Option<String> {
    let json_length = u32::from_be_bytes([raw[9], raw[10], raw[11], raw[12]]) as usize;
    let json = raw.get(13..13 + json_length)?;
    let value: serde_json::Value = serde_json::from_slice(json).ok()?;
    value["op"].as_str().map(str::to_string)
}

/// One whole frame from `recv`, length prefix included; `None` at a clean end of the stream.
pub async fn read_raw(recv: &mut RecvStream) -> io::Result<Option<Vec<u8>>> {
    let mut length = [0u8; 4];
    match recv.read_exact(&mut length).await {
        Ok(()) => {}
        Err(iroh::endpoint::ReadExactError::FinishedEarly(0)) => return Ok(None),
        Err(error) => return Err(io::Error::other(error)),
    }
    let body = u32::from_be_bytes(length) as usize;
    if !(9..=MAX_FRAME).contains(&body) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame length out of range",
        ));
    }
    let mut raw = vec![0u8; 4 + body];
    raw[..4].copy_from_slice(&length);
    recv.read_exact(&mut raw[4..])
        .await
        .map_err(io::Error::other)?;
    Ok(Some(raw))
}

/// One whole frame from a blocking reader, length prefix included; `None` at a clean end.
#[cfg(feature = "bench")]
pub fn read_raw_blocking(input: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut length = [0u8; 4];
    match input.read_exact(&mut length) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let body = u32::from_be_bytes(length) as usize;
    if !(9..=MAX_FRAME).contains(&body) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame length out of range",
        ));
    }
    let mut raw = vec![0u8; 4 + body];
    raw[..4].copy_from_slice(&length);
    input.read_exact(&mut raw[4..])?;
    Ok(Some(raw))
}

/// `frame` encoded as on the wire.
pub fn encode(frame: &Frame) -> io::Result<Vec<u8>> {
    let mut raw = Vec::with_capacity(13 + frame.payload.len() + 64);
    frame::write_frame(&mut raw, frame)?;
    Ok(raw)
}

/// Read a head line (up to `limit` bytes, without its `\n`) from `recv`.
pub async fn read_line(recv: &mut RecvStream, limit: usize) -> io::Result<String> {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        recv.read_exact(&mut byte).await.map_err(io::Error::other)?;
        if byte[0] == b'\n' {
            return String::from_utf8(line)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "head is not UTF-8"));
        }
        if line.len() == limit {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "head too long"));
        }
        line.push(byte[0]);
    }
}

/// A blocking reader of whole frames handed over by stream tasks: the merged input of a `streams` session.
pub struct Frames {
    pub receiver: mpsc::Receiver<Vec<u8>>,
    pub pending: Vec<u8>,
    pub position: usize,
}

impl Read for Frames {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while self.position == self.pending.len() {
            match self.receiver.blocking_recv() {
                Some(raw) => {
                    self.pending = raw;
                    self.position = 0;
                }
                None => return Ok(0),
            }
        }
        let count = buffer.len().min(self.pending.len() - self.position);
        buffer[..count].copy_from_slice(&self.pending[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

/// A blocking reader of a QUIC stream, for threads outside the runtime.
pub struct BlockingRecv {
    pub handle: Handle,
    pub recv: RecvStream,
}

impl Read for BlockingRecv {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self.handle.block_on(self.recv.read(buffer)) {
            Ok(Some(count)) => Ok(count),
            Ok(None) => Ok(0),
            // A reset or a lost connection ends the input, as stdin's end does.
            Err(_) => Ok(0),
        }
    }
}

/// A blocking writer of a QUIC stream, for threads outside the runtime. Writes go out as they come: the server's
/// writer already writes whole frames.
pub struct BlockingSend {
    pub handle: Handle,
    pub send: SendStream,
}

impl Write for BlockingSend {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.handle
            .block_on(self.send.write_all(buffer))
            .map_err(io::Error::other)?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
