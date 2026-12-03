//! Liveness and readiness state for the serving API.
//!
//! `/healthz` answers "is the process alive" and is always 200 once the
//! server is up. `/readyz` answers "should I send it traffic" and returns 503
//! until every dependency check passes:
//!
//! - ClickHouse is reachable and answers queries.
//! - The index has a non-zero tip.
//! - The applied schema version matches the binary's expected version (when
//!   the caller configured one).
//! - The index is not too far behind its upstream node (when both heights
//!   are known and a lag budget is configured).
//! - The process is not draining.
//!
//! Splitting liveness from readiness keeps a process restart loop from
//! flapping while ClickHouse is unavailable or a migration is pending.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

/// Shared readiness state, updated by the serving loop.
#[derive(Debug, Default)]
pub struct Health {
    ch_ok: AtomicBool,
    has_tip: AtomicBool,
    indexed_height: AtomicU32,
    node_height: AtomicU32,
    draining: AtomicBool,
    /// Expected schema version, or `0` when the check is disabled.
    schema_expected: AtomicU32,
    /// Last observed applied schema version.
    schema_actual: AtomicU32,
    /// Whether a schema version has been observed at all.
    schema_known: AtomicBool,
    /// Maximum tolerated lag in blocks, or `0` when the check is disabled.
    max_lag_blocks: AtomicU32,
}

impl Health {
    pub fn new() -> Self {
        Health::default()
    }

    /// Mark whether the ClickHouse connection is verified.
    pub fn set_clickhouse_ok(&self, ok: bool) {
        self.ch_ok.store(ok, Ordering::Relaxed);
    }

    /// Record the index tip height. A height of `None` (no tip yet) clears the
    /// has-tip flag so readiness reports not-ready on an empty database.
    pub fn set_indexed_height(&self, height: Option<u32>) {
        match height {
            Some(h) => {
                self.indexed_height.store(h, Ordering::Relaxed);
                self.has_tip.store(true, Ordering::Relaxed);
            }
            None => {
                self.indexed_height.store(0, Ordering::Relaxed);
                self.has_tip.store(false, Ordering::Relaxed);
            }
        }
    }

    pub fn set_node_height(&self, height: u32) {
        self.node_height.store(height, Ordering::Relaxed);
    }

    pub fn clickhouse_ok(&self) -> bool {
        self.ch_ok.load(Ordering::Relaxed)
    }

    /// Configure the expected schema version. `0` disables the check.
    pub fn set_schema_expected(&self, version: u32) {
        self.schema_expected.store(version, Ordering::Relaxed);
    }

    /// Record the schema version observed in ClickHouse.
    pub fn set_schema_actual(&self, version: u32) {
        self.schema_actual.store(version, Ordering::Relaxed);
        self.schema_known.store(true, Ordering::Relaxed);
    }

    /// Configure the maximum tolerated lag behind the configured node.
    /// `0` disables the check.
    pub fn set_max_lag_blocks(&self, blocks: u32) {
        self.max_lag_blocks.store(blocks, Ordering::Relaxed);
    }

    pub fn schema_expected(&self) -> u32 {
        self.schema_expected.load(Ordering::Relaxed)
    }

    pub fn schema_actual(&self) -> u32 {
        self.schema_actual.load(Ordering::Relaxed)
    }

    /// Whether the observed schema matches the expected version (or the check
    /// is disabled / no observation has been made yet).
    pub fn schema_ok(&self) -> bool {
        let expected = self.schema_expected();
        if expected == 0 || !self.schema_known.load(Ordering::Relaxed) {
            return true;
        }
        self.schema_actual() == expected
    }

    /// Whether the index is within the configured lag budget of the node.
    /// Unknown node height (0) never fails this check.
    pub fn lag_ok(&self) -> bool {
        let max_lag = self.max_lag_blocks.load(Ordering::Relaxed);
        if max_lag == 0 {
            return true;
        }
        let node = self.node_height.load(Ordering::Relaxed);
        if node == 0 {
            return true;
        }
        self.lag() <= max_lag
    }

    /// Liveness: the process is up and serving. Deliberately independent of
    /// every dependency so orchestrators do not restart a healthy process
    /// while a dependency is down.
    pub fn live(&self) -> bool {
        true
    }

    /// Mark the process as shutting down: readiness flips to false so load
    /// balancers stop routing new traffic while in-flight work finishes.
    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::Relaxed);
    }

    pub fn draining(&self) -> bool {
        self.draining.load(Ordering::Relaxed)
    }

    /// Readiness: all dependency checks pass and we are not draining.
    pub fn ready(&self) -> bool {
        self.ch_ok.load(Ordering::Relaxed)
            && self.has_tip.load(Ordering::Relaxed)
            && self.schema_ok()
            && self.lag_ok()
            && !self.draining()
    }

    pub fn indexed_height(&self) -> u32 {
        self.indexed_height.load(Ordering::Relaxed)
    }

    pub fn node_height(&self) -> u32 {
        self.node_height.load(Ordering::Relaxed)
    }

    /// Blocks behind the node tip (0 when caught up or when the node height is
    /// unknown).
    pub fn lag(&self) -> u32 {
        let node = self.node_height.load(Ordering::Relaxed);
        let idx = self.indexed_height.load(Ordering::Relaxed);
        node.saturating_sub(idx)
    }

    /// JSON body for `/readyz`, with per-check detail.
    pub fn ready_json(&self) -> String {
        let ready = self.ready();
        format!(
            "{{\"ready\":{ready},\"checks\":{{\"clickhouse\":{},\"index_has_tip\":{},\"indexed_height\":{},\"node_height\":{},\"lag_blocks\":{},\"lag_ok\":{},\"schema_ok\":{},\"schema_expected\":{},\"schema_actual\":{},\"draining\":{}}}}}",
            self.ch_ok.load(Ordering::Relaxed),
            self.has_tip.load(Ordering::Relaxed),
            self.indexed_height(),
            self.node_height(),
            self.lag(),
            self.lag_ok(),
            self.schema_ok(),
            self.schema_expected(),
            self.schema_actual(),
            self.draining(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_not_ready_and_becomes_ready() {
        let h = Health::new();
        assert!(h.live());
        assert!(!h.ready(), "no ClickHouse, no tip → not ready");
        h.set_clickhouse_ok(true);
        assert!(!h.ready(), "still no tip");
        h.set_indexed_height(Some(1));
        assert!(h.ready());
    }

    #[test]
    fn empty_database_is_not_ready() {
        let h = Health::new();
        h.set_clickhouse_ok(true);
        h.set_indexed_height(None);
        assert!(!h.ready(), "empty index must not report ready");
        assert_eq!(h.indexed_height(), 0);
    }

    #[test]
    fn losing_clickhouse_makes_it_unready_again() {
        let h = Health::new();
        h.set_clickhouse_ok(true);
        h.set_indexed_height(Some(100));
        assert!(h.ready());
        h.set_clickhouse_ok(false);
        assert!(!h.ready());
    }

    #[test]
    fn lag_is_saturating_and_tracks_both_heights() {
        let h = Health::new();
        h.set_indexed_height(Some(100));
        h.set_node_height(130);
        assert_eq!(h.lag(), 30);
        // Indexed ahead of node (or node unknown) → 0, never underflow.
        h.set_node_height(50);
        assert_eq!(h.lag(), 0);
    }

    #[test]
    fn draining_overrides_readiness_and_is_reported() {
        let h = Health::new();
        h.set_clickhouse_ok(true);
        h.set_indexed_height(Some(1));
        assert!(h.ready() && !h.draining());
        h.set_draining(true);
        assert!(!h.ready() && h.draining());
        let v: serde_json::Value = serde_json::from_str(&h.ready_json()).unwrap();
        assert_eq!(v["ready"], false);
        assert_eq!(v["checks"]["draining"], true);
        h.set_draining(false);
        assert!(h.ready());
    }

    #[test]
    fn schema_and_lag_gates_are_opt_in_and_reported() {
        let h = Health::new();
        h.set_clickhouse_ok(true);
        h.set_indexed_height(Some(100));
        h.set_node_height(110);
        // Disabled by default.
        assert!(h.schema_ok() && h.lag_ok());

        h.set_max_lag_blocks(5);
        assert!(!h.lag_ok());
        assert!(!h.ready());
        h.set_max_lag_blocks(10);
        assert!(h.lag_ok() && h.ready());

        h.set_schema_expected(5);
        assert!(h.schema_ok(), "unobserved schema must not block startup");
        h.set_schema_actual(4);
        assert!(!h.schema_ok() && !h.ready());
        h.set_schema_actual(5);
        assert!(h.schema_ok() && h.ready());

        let v: serde_json::Value = serde_json::from_str(&h.ready_json()).unwrap();
        assert_eq!(v["checks"]["schema_expected"], 5);
        assert_eq!(v["checks"]["schema_actual"], 5);
        assert_eq!(v["checks"]["lag_ok"], true);
    }

    #[test]
    fn unknown_node_height_never_fails_lag_gate() {
        let h = Health::new();
        h.set_clickhouse_ok(true);
        h.set_indexed_height(Some(1));
        h.set_max_lag_blocks(1);
        assert_eq!(h.node_height(), 0);
        assert!(h.lag_ok());
    }

    #[test]
    fn ready_json_reports_each_check() {
        let h = Health::new();
        h.set_clickhouse_ok(true);
        h.set_indexed_height(Some(840_000));
        h.set_node_height(840_005);
        let json = h.ready_json();
        assert!(json.contains("\"ready\":true"));
        assert!(json.contains("\"clickhouse\":true"));
        assert!(json.contains("\"index_has_tip\":true"));
        assert!(json.contains("\"indexed_height\":840000"));
        assert!(json.contains("\"node_height\":840005"));
        assert!(json.contains("\"lag_blocks\":5"));
        assert!(json.contains("\"schema_ok\":true"));
        assert!(json.contains("\"lag_ok\":true"));
        // Must be valid JSON.
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["ready"], true);
    }
}
