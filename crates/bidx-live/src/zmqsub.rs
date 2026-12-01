//! ZMQ subscriber for Bitcoin Core real-time `hashblock`, `rawblock`, `rawtx`,
//! and `sequence` event streams (Project 11).
//!
//! Bitcoin Core publishes multipart messages `[topic, payload, zmq_seq_le4]`:
//! * `hashblock`: 32-byte block hash (internal wire order).
//! * `rawblock`: full consensus-serialized block bytes (eliminating the
//!   `getblockhash` + `getblock(..., 0)` JSON-RPC round-trip on tip arrival!).
//! * `rawtx`: full consensus-serialized transaction bytes entering the mempool
//!   (eliminating `getrawmempool` + `getrawtransaction` polling!).
//! * `sequence`: 33-byte (`hash[32] || label: 'C'|'D'`) or 41-byte
//!   (`hash[32] || label: 'A'|'R' || mempool_seq: u64 LE`) state transitions
//!   providing instant mempool eviction (`'R'`) and reorg disconnect (`'D'`)
//!   signals, plus per-topic 32-bit ZMQ frame sequence gap detection so dropped
//!   frames automatically trigger an RPC reconciliation fallback!

use bidx_core::Hash32;
use rustc_hash::FxHashMap;
use std::cell::RefCell;
use thiserror::Error;
use tracing::warn;

#[derive(Debug, Error)]
pub enum ZmqError {
    #[error(transparent)]
    Zmq(#[from] zmq::Error),
    #[error("malformed notification: {0}")]
    Malformed(String),
}

/// Decoded label from Bitcoin Core's `-zmqpubsequence` topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceKind {
    /// `'C'`: Block connected to active chain.
    BlockConnect,
    /// `'D'`: Block disconnected from active chain (reorg).
    BlockDisconnect,
    /// `'A'`: Transaction added to mempool (`mempool_seq` monotonically increasing).
    MempoolAcceptance { mempool_seq: u64 },
    /// `'R'`: Transaction removed from mempool (eviction / expiry / RBF conflict / mined).
    MempoolRemoval { mempool_seq: u64 },
}

/// Structured real-time event decoded from any subscribed Bitcoin Core ZMQ topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ZmqEvent {
    /// `hashblock` notification carrying the 32-byte block hash.
    HashBlock(Hash32),
    /// `rawblock` notification carrying the complete serialized block bytes.
    RawBlock(Vec<u8>),
    /// `rawtx` notification carrying a complete serialized unconfirmed transaction.
    RawTx(Vec<u8>),
    /// `sequence` notification carrying block connect/disconnect or mempool add/remove.
    Sequence { hash: Hash32, kind: SequenceKind },
}

/// Envelope returned by [`ZmqSubscriber::recv_event_timeout`] including whether
/// a ZMQ per-topic frame sequence gap was detected (signaling that the caller
/// should run a full RPC `catch_up` + `sync_with_node` reconciliation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZmqEnvelope {
    pub event: ZmqEvent,
    pub sequence_gap: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ZmqConfig {
    /// Primary `-zmqpubhashblock` endpoint (also accepts unified endpoints when
    /// Bitcoin Core publishes multiple topics on the same port).
    pub hashblock_endpoint: String,
    /// Optional `-zmqpubrawblock` endpoint (may equal `hashblock_endpoint`).
    pub rawblock_endpoint: Option<String>,
    /// Optional `-zmqpubrawtx` endpoint (may equal `hashblock_endpoint`).
    pub rawtx_endpoint: Option<String>,
    /// Optional `-zmqpubsequence` endpoint (may equal `hashblock_endpoint`).
    pub sequence_endpoint: Option<String>,
}

impl ZmqConfig {
    /// Convenience constructor for a unified endpoint publishing all four topics
    /// (`hashblock`, `rawblock`, `rawtx`, `sequence`) on the same address.
    pub fn all_topics(endpoint: impl Into<String>) -> Self {
        let ep = endpoint.into();
        Self {
            hashblock_endpoint: ep.clone(),
            rawblock_endpoint: Some(ep.clone()),
            rawtx_endpoint: Some(ep.clone()),
            sequence_endpoint: Some(ep),
        }
    }
}

/// Parse a multipart ZMQ `hashblock` message into the 32-byte block hash.
pub(crate) fn parse_hashblock_multipart(msg: &[Vec<u8>]) -> Result<Hash32, ZmqError> {
    if msg.len() < 2 {
        return Err(ZmqError::Malformed(format!(
            "expected >=2 frames, got {}",
            msg.len()
        )));
    }
    let topic = &msg[0];
    if topic != b"hashblock" {
        warn!(topic = ?String::from_utf8_lossy(topic), "unexpected topic");
    }
    let payload = &msg[1];
    if payload.len() != 32 {
        return Err(ZmqError::Malformed(format!(
            "hashblock payload {} bytes, expected 32",
            payload.len()
        )));
    }
    let mut b = [0u8; 32];
    b.copy_from_slice(payload);
    Ok(Hash32::from_bytes(b))
}

/// Parse any multipart Bitcoin Core ZMQ message (`hashblock`, `rawblock`,
/// `rawtx`, or `sequence`) plus its optional trailing 4-byte LE sequence counter.
pub fn parse_zmq_multipart(msg: &[Vec<u8>]) -> Result<(ZmqEvent, Option<u32>), ZmqError> {
    if msg.len() < 2 {
        return Err(ZmqError::Malformed(format!(
            "expected >=2 frames, got {}",
            msg.len()
        )));
    }
    let topic = msg[0].as_slice();
    let payload = msg[1].as_slice();
    let zmq_seq = if msg.len() >= 3 && msg[2].len() == 4 {
        Some(u32::from_le_bytes([
            msg[2][0], msg[2][1], msg[2][2], msg[2][3],
        ]))
    } else {
        None
    };

    let event = match topic {
        b"hashblock" => {
            if payload.len() != 32 {
                return Err(ZmqError::Malformed(format!(
                    "hashblock payload {} bytes, expected 32",
                    payload.len()
                )));
            }
            let mut b = [0u8; 32];
            b.copy_from_slice(payload);
            ZmqEvent::HashBlock(Hash32::from_bytes(b))
        }
        b"rawblock" => {
            if payload.len() < 80 {
                return Err(ZmqError::Malformed(format!(
                    "rawblock payload {} bytes, expected >=80",
                    payload.len()
                )));
            }
            ZmqEvent::RawBlock(payload.to_vec())
        }
        b"rawtx" => {
            if payload.len() < 10 {
                return Err(ZmqError::Malformed(format!(
                    "rawtx payload {} bytes, expected >=10",
                    payload.len()
                )));
            }
            ZmqEvent::RawTx(payload.to_vec())
        }
        b"sequence" => {
            if payload.len() < 33 {
                return Err(ZmqError::Malformed(format!(
                    "sequence payload {} bytes, expected >=33",
                    payload.len()
                )));
            }
            let mut h = [0u8; 32];
            h.copy_from_slice(&payload[0..32]);
            let hash = Hash32::from_bytes(h);
            let label = payload[32];
            let kind = match label {
                b'C' => SequenceKind::BlockConnect,
                b'D' => SequenceKind::BlockDisconnect,
                b'A' | b'R' => {
                    if payload.len() < 41 {
                        return Err(ZmqError::Malformed(format!(
                            "sequence '{0}' payload {1} bytes, expected 41",
                            label as char,
                            payload.len()
                        )));
                    }
                    let mempool_seq = u64::from_le_bytes([
                        payload[33],
                        payload[34],
                        payload[35],
                        payload[36],
                        payload[37],
                        payload[38],
                        payload[39],
                        payload[40],
                    ]);
                    if label == b'A' {
                        SequenceKind::MempoolAcceptance { mempool_seq }
                    } else {
                        SequenceKind::MempoolRemoval { mempool_seq }
                    }
                }
                other => {
                    return Err(ZmqError::Malformed(format!(
                        "unknown sequence label 0x{other:02x}"
                    )))
                }
            };
            ZmqEvent::Sequence { hash, kind }
        }
        other => {
            return Err(ZmqError::Malformed(format!(
                "unknown ZMQ topic '{}'",
                String::from_utf8_lossy(other)
            )))
        }
    };
    Ok((event, zmq_seq))
}

pub struct ZmqSubscriber {
    sock: zmq::Socket,
    last_seq: RefCell<FxHashMap<Vec<u8>, u32>>,
}

impl ZmqSubscriber {
    pub fn connect(cfg: &ZmqConfig) -> Result<Self, ZmqError> {
        let ctx = zmq::Context::new();
        let sock = ctx.socket(zmq::SUB)?;
        sock.set_rcvhwm(4000)?;

        let mut endpoints: Vec<&str> = Vec::new();
        if !cfg.hashblock_endpoint.is_empty() {
            sock.set_subscribe(b"hashblock")?;
            endpoints.push(cfg.hashblock_endpoint.as_str());
        }
        if let Some(ep) = cfg.rawblock_endpoint.as_deref().filter(|s| !s.is_empty()) {
            sock.set_subscribe(b"rawblock")?;
            if !endpoints.contains(&ep) {
                endpoints.push(ep);
            }
        }
        if let Some(ep) = cfg.rawtx_endpoint.as_deref().filter(|s| !s.is_empty()) {
            sock.set_subscribe(b"rawtx")?;
            if !endpoints.contains(&ep) {
                endpoints.push(ep);
            }
        }
        if let Some(ep) = cfg.sequence_endpoint.as_deref().filter(|s| !s.is_empty()) {
            sock.set_subscribe(b"sequence")?;
            if !endpoints.contains(&ep) {
                endpoints.push(ep);
            }
        }

        for ep in endpoints {
            sock.connect(ep)?;
        }
        Ok(ZmqSubscriber {
            sock,
            last_seq: RefCell::new(FxHashMap::default()),
        })
    }

    fn check_seq(&self, topic: &[u8], seq: Option<u32>) -> bool {
        let Some(cur) = seq else {
            return false;
        };
        let mut map = self.last_seq.borrow_mut();
        let gap = match map.get(topic) {
            Some(&prev) => cur != prev.wrapping_add(1),
            None => false,
        };
        map.insert(topic.to_vec(), cur);
        gap
    }

    /// Block until the next `hashblock` (or `rawblock`) notification, returning
    /// the 32-byte block hash in internal wire byte order.
    pub fn next_block_hash(&self) -> Result<Hash32, ZmqError> {
        loop {
            let msg = self.sock.recv_multipart(0)?;
            if msg.first().map(|t| t.as_slice()) == Some(b"rawblock") && msg.len() >= 2 && msg[1].len() >= 80 {
                return Ok(bidx_core::dsha256(&msg[1][0..80]));
            }
            if msg.first().map(|t| t.as_slice()) == Some(b"rawtx")
                || msg.first().map(|t| t.as_slice()) == Some(b"sequence")
            {
                continue;
            }
            return parse_hashblock_multipart(&msg);
        }
    }

    /// Wait up to `timeout_ms` for a `hashblock` notification.
    pub fn recv_timeout(&self, timeout_ms: i32) -> Result<Option<Hash32>, ZmqError> {
        self.sock.set_rcvtimeo(timeout_ms)?;
        match self.sock.recv_multipart(0) {
            Ok(msg) => Ok(Some(parse_hashblock_multipart(&msg)?)),
            Err(zmq::Error::EAGAIN) => Ok(None),
            Err(e) => Err(ZmqError::Zmq(e)),
        }
    }

    /// Block until the next subscribed ZMQ event arrives and check per-topic sequence continuity.
    pub fn next_event(&self) -> Result<ZmqEnvelope, ZmqError> {
        self.sock.set_rcvtimeo(-1)?;
        let msg = self.sock.recv_multipart(0)?;
        let (event, seq) = parse_zmq_multipart(&msg)?;
        let sequence_gap = self.check_seq(&msg[0], seq);
        Ok(ZmqEnvelope {
            event,
            sequence_gap,
        })
    }

    /// Wait up to `timeout_ms` for any subscribed ZMQ event (`rawblock`, `rawtx`,
    /// `sequence`, or `hashblock`) and verify per-topic ZMQ frame continuity.
    pub fn recv_event_timeout(&self, timeout_ms: i32) -> Result<Option<ZmqEnvelope>, ZmqError> {
        self.sock.set_rcvtimeo(timeout_ms)?;
        match self.sock.recv_multipart(0) {
            Ok(msg) => {
                let (event, seq) = parse_zmq_multipart(&msg)?;
                let sequence_gap = self.check_seq(&msg[0], seq);
                Ok(Some(ZmqEnvelope {
                    event,
                    sequence_gap,
                }))
            }
            Err(zmq::Error::EAGAIN) => Ok(None),
            Err(e) => Err(ZmqError::Zmq(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vb(b: &[u8]) -> Vec<u8> {
        b.to_vec()
    }

    #[test]
    fn parses_valid_hashblock_multipart() {
        let topic = vb(b"hashblock");
        let mut raw = [0xabu8; 32];
        raw[0] = 0x01;
        raw[31] = 0xFF;
        let msg = vec![topic, vb(&raw), vb(&[0u8; 4])];
        let h = parse_hashblock_multipart(&msg).unwrap();
        assert_eq!(*h.as_bytes(), raw);
    }

    #[test]
    fn parses_rawblock_rawtx_and_sequence_variants_and_rejects_malformed() {
        // rawblock
        let blk = vec![0x11u8; 88];
        let (ev, seq) =
            parse_zmq_multipart(&[vb(b"rawblock"), blk.clone(), vb(&7u32.to_le_bytes())]).unwrap();
        assert_eq!(ev, ZmqEvent::RawBlock(blk));
        assert_eq!(seq, Some(7));
        assert!(parse_zmq_multipart(&[vb(b"rawblock"), vec![0u8; 79]]).is_err());

        // rawtx
        let tx = vec![0x22u8; 60];
        let (ev, seq) = parse_zmq_multipart(&[vb(b"rawtx"), tx.clone()]).unwrap();
        assert_eq!(ev, ZmqEvent::RawTx(tx));
        assert_eq!(seq, None);
        assert!(parse_zmq_multipart(&[vb(b"rawtx"), vec![0u8; 5]]).is_err());

        // sequence: C, D, A, R
        let mut seq_c = vec![0x33u8; 32];
        seq_c.push(b'C');
        let (ev, _) = parse_zmq_multipart(&[vb(b"sequence"), seq_c]).unwrap();
        assert_eq!(
            ev,
            ZmqEvent::Sequence {
                hash: Hash32([0x33; 32]),
                kind: SequenceKind::BlockConnect,
            }
        );

        let mut seq_d = vec![0x44u8; 32];
        seq_d.push(b'D');
        let (ev, _) = parse_zmq_multipart(&[vb(b"sequence"), seq_d]).unwrap();
        assert_eq!(
            ev,
            ZmqEvent::Sequence {
                hash: Hash32([0x44; 32]),
                kind: SequenceKind::BlockDisconnect,
            }
        );

        let mut seq_a = vec![0x55u8; 32];
        seq_a.push(b'A');
        seq_a.extend_from_slice(&42u64.to_le_bytes());
        let (ev, _) = parse_zmq_multipart(&[vb(b"sequence"), seq_a]).unwrap();
        assert_eq!(
            ev,
            ZmqEvent::Sequence {
                hash: Hash32([0x55; 32]),
                kind: SequenceKind::MempoolAcceptance { mempool_seq: 42 },
            }
        );

        let mut seq_r = vec![0x66u8; 32];
        seq_r.push(b'R');
        seq_r.extend_from_slice(&99u64.to_le_bytes());
        let (ev, _) = parse_zmq_multipart(&[vb(b"sequence"), seq_r]).unwrap();
        assert_eq!(
            ev,
            ZmqEvent::Sequence {
                hash: Hash32([0x66; 32]),
                kind: SequenceKind::MempoolRemoval { mempool_seq: 99 },
            }
        );

        // Malformed sequence / unknown topic / short frames
        assert!(parse_zmq_multipart(&[vb(b"sequence"), vec![0u8; 10]]).is_err());
        let mut bad_a = vec![0u8; 32];
        bad_a.push(b'A');
        assert!(parse_zmq_multipart(&[vb(b"sequence"), bad_a]).is_err());
        let mut bad_lbl = vec![0u8; 32];
        bad_lbl.push(b'Z');
        assert!(parse_zmq_multipart(&[vb(b"sequence"), bad_lbl]).is_err());
        assert!(parse_zmq_multipart(&[vb(b"unknown_topic"), vec![0u8; 32]]).is_err());
        assert!(parse_zmq_multipart(&[vb(b"hashblock"), vec![0u8; 12]]).is_err());
        assert!(parse_zmq_multipart(&[vb(b"hashblock")]).is_err());
    }

    #[test]
    fn rejects_when_frames_too_few() {
        let msg = vec![vb(b"hashblock")];
        let e = parse_hashblock_multipart(&msg).unwrap_err();
        assert!(
            matches!(e, ZmqError::Malformed(ref s) if s.contains("expected >=2 frames, got 1"))
        );
        let empty: Vec<Vec<u8>> = vec![];
        let e = parse_hashblock_multipart(&empty).unwrap_err();
        assert!(
            matches!(e, ZmqError::Malformed(ref s) if s.contains("expected >=2 frames, got 0"))
        );
    }

    #[test]
    fn tolerates_off_topic_frames_but_still_returns_hash() {
        let msg = vec![vb(b"hashtx"), vb(&[0x12u8; 32])];
        let h = parse_hashblock_multipart(&msg).unwrap();
        assert_eq!(*h.as_bytes(), [0x12u8; 32]);
    }

    #[test]
    fn rejects_short_or_long_payload() {
        for bad_len in [31usize, 33, 0] {
            let msg = vec![vb(b"hashblock"), vec![0u8; bad_len]];
            let e = parse_hashblock_multipart(&msg).unwrap_err();
            match e {
                ZmqError::Malformed(s) => {
                    assert!(
                        s.contains(&format!("payload {} bytes", bad_len)),
                        "missing payload-len info in {s}"
                    );
                }
                other => panic!("wrong error: {:?}", other),
            }
        }
    }

    #[test]
    fn error_display_impls() {
        let m = ZmqError::Malformed("foo".into());
        assert_eq!(m.to_string(), "malformed notification: foo");
        assert!(std::error::Error::source(&m).is_none());
    }

    #[test]
    fn subscribe_and_receive_all_topics_and_detect_sequence_gap() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let ctx = zmq::Context::new();
        let publisher = ctx.socket(zmq::PUB).unwrap();
        publisher.bind("tcp://127.0.0.1:*").unwrap();
        let endpoint = publisher.get_last_endpoint().unwrap().unwrap();

        let sub = ZmqSubscriber::connect(&ZmqConfig::all_topics(&endpoint)).unwrap();
        assert_eq!(sub.recv_event_timeout(5).unwrap(), None);

        let hash = [0x5Au8; 32];
        let stop = Arc::new(AtomicBool::new(false));
        let stop_sender = Arc::clone(&stop);
        let sender = std::thread::spawn(move || {
            let mut s = 0u32;
            while !stop_sender.load(Ordering::Relaxed) {
                let _ = publisher.send_multipart(
                    [b"hashblock".to_vec(), hash.to_vec(), s.to_le_bytes().to_vec()],
                    0,
                );
                // Jump sequence by +5 on next send to trigger `sequence_gap = true`!
                s = s.wrapping_add(5);
                std::thread::sleep(std::time::Duration::from_millis(15));
            }
        });

        let env1 = loop {
            if let Some(e) = sub.recv_event_timeout(50).unwrap() {
                break e;
            }
        };
        assert_eq!(env1.event, ZmqEvent::HashBlock(Hash32(hash)));
        assert!(!env1.sequence_gap);

        let env2 = loop {
            if let Some(e) = sub.recv_event_timeout(50).unwrap() {
                break e;
            }
        };
        assert!(env2.sequence_gap);

        stop.store(true, Ordering::Relaxed);
        sender.join().unwrap();
    }
}
