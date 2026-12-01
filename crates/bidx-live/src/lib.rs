//! Live tip tracking for the indexer.
//!
//! Subscribes to Bitcoin Core's ZMQ `rawblock` feed for low-latency new-block
//! notifications, applies each block forward through the UTXO store, and
//! handles chain reorganizations by disconnecting blocks via the undo log.
//!
//! On startup it reconciles with the node over RPC: it walks back from the
//! stored tip to find the common ancestor with the node's current best
//! chain, disconnects any orphaned blocks, then fetches and applies any
//! blocks the indexer missed while offline.

pub mod mempool;
pub mod node;
pub mod tracker;
pub mod zmqsub;

pub use mempool::{
    build_fee_histogram, AddressMempoolStats, ElectrumMempoolItem, Mempool, MempoolError,
    MempoolInfo, MempoolInput, MempoolOutput, MempoolPrevout, MempoolSpend, MempoolTx,
    MempoolUpdate, MempoolUtxo, PrevoutLookup, RecentMempoolTx, FEE_TARGETS, MIN_RELAY_FEE_SAT_VB,
};
pub use bidx_store::{UtxoError, UtxoValue};
pub use node::{BlockchainInfo, NodeClient, RpcConfig, RpcError, RpcTransport, ZmqNotification};
pub use tracker::{LiveTracker, TrackerConfig, TrackerEvent};
pub use zmqsub::{
    parse_zmq_multipart, SequenceKind, ZmqConfig, ZmqEnvelope, ZmqError, ZmqEvent, ZmqSubscriber,
};
