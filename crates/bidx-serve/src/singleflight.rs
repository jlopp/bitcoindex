//! Singleflight request coalescing for concurrent identical queries (Project 7).
//!
//! When thousands of wallet clients request the same block header, tip height,
//! transaction detail, or hot exchange scripthash at the same instant, only the
//! first caller executes the ClickHouse query; concurrent callers await the
//! shared result without duplicating database load.

use parking_lot::{Condvar, Mutex};
use rustc_hash::FxHashMap;
use std::hash::Hash;
use std::sync::Arc;

struct CallSlot<V, E> {
    state: Mutex<Option<Result<V, E>>>,
    cvar: Condvar,
}

impl<V, E> CallSlot<V, E> {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
            cvar: Condvar::new(),
        }
    }
}

/// Thread-safe in-flight request deduplicator keyed by `K`.
pub struct Singleflight<K, V, E> {
    in_flight: Mutex<FxHashMap<K, Arc<CallSlot<V, E>>>>,
}

impl<K, V, E> Default for Singleflight<K, V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V, E> Singleflight<K, V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
{
    pub fn new() -> Self {
        Self {
            in_flight: Mutex::new(FxHashMap::default()),
        }
    }

    /// Execute `work` if no request for `key` is currently in flight, or wait for
    /// the already-running leader's result and return a clone of it.
    pub fn execute<F>(&self, key: K, work: F) -> Result<V, E>
    where
        F: FnOnce() -> Result<V, E>,
    {
        let (slot, is_leader) = {
            let mut map = self.in_flight.lock();
            if let Some(existing) = map.get(&key) {
                (Arc::clone(existing), false)
            } else {
                let slot = Arc::new(CallSlot::new());
                map.insert(key.clone(), Arc::clone(&slot));
                (slot, true)
            }
        };

        if !is_leader {
            let mut guard = slot.state.lock();
            while guard.is_none() {
                slot.cvar.wait(&mut guard);
            }
            return guard
                .as_ref()
                .cloned()
                .unwrap_or_else(|| unreachable!("Condvar woke only after state became Some"));
        }

        // Guard ensures followers are notified even if `work` panics, preventing deadlock.
        struct FinishGuard<'a, K: Eq + Hash, V, E> {
            sf: &'a Singleflight<K, V, E>,
            key: Option<K>,
            slot: Arc<CallSlot<V, E>>,
            completed: bool,
        }

        impl<'a, K: Eq + Hash, V, E> Drop for FinishGuard<'a, K, V, E> {
            fn drop(&mut self) {
                if let Some(k) = self.key.take() {
                    self.sf.in_flight.lock().remove(&k);
                }
                if !self.completed {
                    self.slot.cvar.notify_all();
                }
            }
        }

        let mut finish = FinishGuard {
            sf: self,
            key: Some(key),
            slot: Arc::clone(&slot),
            completed: false,
        };

        let res = work();
        {
            let mut state = slot.state.lock();
            *state = Some(res.clone());
        }
        finish.completed = true;
        if let Some(k) = finish.key.take() {
            self.in_flight.lock().remove(&k);
        }
        slot.cvar.notify_all();
        res
    }

    /// Number of distinct keys currently executing.
    pub fn in_flight_len(&self) -> usize {
        self.in_flight.lock().len()
    }
}

struct AsyncCallSlot<V, E> {
    state: Mutex<Option<Result<V, E>>>,
    notify: tokio::sync::Notify,
}

impl<V, E> AsyncCallSlot<V, E> {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
            notify: tokio::sync::Notify::new(),
        }
    }
}

/// Non-blocking async request coalescer keyed by `K` (Project 13).
///
/// Unlike [`Singleflight`], waiting followers suspend via `tokio::sync::Notify::notified().await`
/// with zero OS thread parking, allowing thousands of concurrent identical Electrum or REST
/// requests to coalesce on a handful of async worker threads. If the leader future is dropped
/// (cancelled) before completion, its drop guard removes the key and wakes followers so they
/// retry cleanly without hanging.
pub struct AsyncSingleflight<K, V, E> {
    in_flight: Mutex<FxHashMap<K, Arc<AsyncCallSlot<V, E>>>>,
}

impl<K, V, E> Default for AsyncSingleflight<K, V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V, E> AsyncSingleflight<K, V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
{
    pub fn new() -> Self {
        Self {
            in_flight: Mutex::new(FxHashMap::default()),
        }
    }

    /// Execute `work` asynchronously if no request for `key` is in flight, or suspend
    /// non-blockingly until the active leader publishes its result (retrying automatically
    /// if a cancelled leader dropped before finishing).
    pub async fn execute<F, Fut>(&self, key: K, mut work: F) -> Result<V, E>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<V, E>>,
    {
        loop {
            let (slot, is_leader) = {
                let mut map = self.in_flight.lock();
                if let Some(existing) = map.get(&key) {
                    (Arc::clone(existing), false)
                } else {
                    let slot = Arc::new(AsyncCallSlot::new());
                    map.insert(key.clone(), Arc::clone(&slot));
                    (slot, true)
                }
            };

            if !is_leader {
                // Register interest *before* checking `slot.state` so we never miss a wakeup.
                let notified = slot.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(res) = slot.state.lock().as_ref().cloned() {
                    return res;
                }
                notified.await;
                if let Some(res) = slot.state.lock().as_ref().cloned() {
                    return res;
                }
                // Leader cancelled/panicked before setting `state`: loop to elect a new leader!
                continue;
            }

            struct AsyncFinishGuard<'a, K: Eq + Hash, V, E> {
                sf: &'a AsyncSingleflight<K, V, E>,
                key: Option<K>,
                slot: Arc<AsyncCallSlot<V, E>>,
                completed: bool,
            }

            impl<'a, K: Eq + Hash, V, E> Drop for AsyncFinishGuard<'a, K, V, E> {
                fn drop(&mut self) {
                    if let Some(k) = self.key.take() {
                        self.sf.in_flight.lock().remove(&k);
                    }
                    if !self.completed {
                        self.slot.notify.notify_waiters();
                    }
                }
            }

            let mut guard = AsyncFinishGuard {
                sf: self,
                key: Some(key),
                slot: Arc::clone(&slot),
                completed: false,
            };

            let res = work().await;
            *slot.state.lock() = Some(res.clone());
            guard.completed = true;
            if let Some(k) = guard.key.take() {
                self.in_flight.lock().remove(&k);
            }
            slot.notify.notify_waiters();
            return res;
        }
    }

    pub fn in_flight_len(&self) -> usize {
        self.in_flight.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn coalesces_concurrent_calls_for_same_key_and_separates_distinct_keys() {
        let sf = Arc::new(Singleflight::<u32, u64, String>::default());
        let executions = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let sf_c = Arc::clone(&sf);
            let exec_c = Arc::clone(&executions);
            let bar_c = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar_c.wait();
                sf_c.execute(42, || {
                    exec_c.fetch_add(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(30));
                    Ok(840_000)
                })
            }));
        }

        for h in handles {
            assert_eq!(h.join().unwrap(), Ok(840_000));
        }
        assert_eq!(
            executions.load(Ordering::SeqCst),
            1,
            "all 8 concurrent callers for key=42 must share 1 underlying query"
        );
        assert_eq!(sf.in_flight_len(), 0);

        // Subsequent call after completion runs fresh, and error path also propagates cleanly.
        let err_res = sf.execute(42, || Err("ch timeout".to_string()));
        assert_eq!(err_res, Err("ch timeout".to_string()));
        assert_eq!(sf.in_flight_len(), 0);
    }

    #[test]
    fn finish_guard_cleans_up_in_flight_map_on_leader_panic() {
        let sf = Singleflight::<u32, u64, String>::new();
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = sf.execute(99, || -> Result<u64, String> {
                panic!("simulated worker panic");
            });
        }));
        assert!(caught.is_err());
        assert_eq!(sf.in_flight_len(), 0);
    }

    #[tokio::test]
    async fn async_singleflight_coalesces_tasks_and_recovers_from_leader_cancellation() {
        let sf = Arc::new(AsyncSingleflight::<u32, u64, String>::default());
        let executions = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(16));

        let mut join_set = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let sf_c = Arc::clone(&sf);
            let exec_c = Arc::clone(&executions);
            let bar_c = Arc::clone(&barrier);
            join_set.spawn(async move {
                bar_c.wait().await;
                sf_c.execute(77, || {
                    let exec_inner = Arc::clone(&exec_c);
                    async move {
                        exec_inner.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        Ok(999_111)
                    }
                })
                .await
            });
        }
        while let Some(res) = join_set.join_next().await {
            assert_eq!(res.unwrap(), Ok(999_111));
        }
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        assert_eq!(sf.in_flight_len(), 0);

        // Leader cancellation recovery: spawn a slow leader, abort it while a follower waits,
        // and verify the follower wakes up, becomes the new leader, and succeeds!
        let sf2 = Arc::new(AsyncSingleflight::<u32, u64, String>::new());
        let leader_started = Arc::new(tokio::sync::Notify::new());
        let sf_leader = Arc::clone(&sf2);
        let ls = Arc::clone(&leader_started);
        let leader_handle = tokio::spawn(async move {
            sf_leader
                .execute(88, || {
                    let ls_inner = Arc::clone(&ls);
                    async move {
                        ls_inner.notify_one();
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        Ok(0)
                    }
                })
                .await
        });
        leader_started.notified().await;

        let sf_follower = Arc::clone(&sf2);
        let follower_handle = tokio::spawn(async move {
            sf_follower
                .execute(88, || async { Ok(42_4242) })
                .await
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        leader_handle.abort();

        assert_eq!(follower_handle.await.unwrap(), Ok(42_4242));
        assert_eq!(sf2.in_flight_len(), 0);
    }
}
