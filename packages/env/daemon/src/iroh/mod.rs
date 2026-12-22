//! Experimental: pi-env sessions over iroh QUIC connections (docs/iroh.md). Built only with the cargo feature `iroh`.
//!
//! The wire protocol is unchanged (docs/protocol.md); only the mapping of its frames onto the network differs. A
//! session is one QUIC connection. Its first bi stream is the control stream: the client's head line, the daemon's sync
//! line, then `hello`, pings and the operations Scheduling answers in arrival order. In `streams` mode every other
//! request has a bi stream of its own, which carries the request frame, its cancel, and everything the daemon sends for
//! it. In `mux` mode the control stream carries all frames, exactly as stdio does: a baseline for the benchmarks.

pub mod connect;
pub mod route;
pub mod serve;
pub mod wire;

/// The ALPN of pi-env sessions over iroh.
pub const ALPN: &[u8] = b"pi-env/1";

/// Operations that stay on the control stream: `hello` and what Scheduling answers in arrival order on the reading
/// thread (docs/protocol.md), whose global order must not depend on stream scheduling.
pub const CONTROL_OPS: &[&str] = &[
    "hello",
    "ptyWrite",
    "ptyResize",
    "ptyForeground",
    "processWrite",
    "processCloseStdin",
    "forwards",
    "forwardSet",
    "forwardRemove",
    "irohAllow",
];

/// How a session maps frames onto streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// A stream per request beside the control stream (the design).
    Streams,
    /// Every frame on the control stream (the baseline).
    Mux,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Mode::Streams => "streams",
            Mode::Mux => "mux",
        }
    }

    pub fn parse(name: &str) -> Option<Mode> {
        match name {
            "streams" => Some(Mode::Streams),
            "mux" => Some(Mode::Mux),
            _ => None,
        }
    }
}

/// TLS roots for relays: the system's and webpki's, plus the DER certificate at `ca` (a self-hosted relay's own CA,
/// as the benchmarks run one).
pub fn relay_tls(ca: &std::path::Path) -> Result<iroh::tls::CaTlsConfig, String> {
    let der = std::fs::read(ca).map_err(|error| format!("{}: {error}", ca.display()))?;
    Ok(iroh::tls::CaTlsConfig::default()
        .with_extra_roots([rustls::pki_types::CertificateDer::from(der)]))
}

/// The QUIC transport settings both ends use: room for many concurrent requests, and keep-alive well inside the idle
/// timeout so a quiet session survives NAT rebinding.
pub fn transport_config() -> iroh::endpoint::QuicTransportConfig {
    iroh::endpoint::QuicTransportConfig::builder()
        .max_concurrent_bidi_streams(4096u32.into())
        .keep_alive_interval(std::time::Duration::from_secs(5))
        .max_idle_timeout(Some(
            std::time::Duration::from_secs(30)
                .try_into()
                .expect("30 s is a valid idle timeout"),
        ))
        .build()
}
