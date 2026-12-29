//! One process-wide heavy-work permit shared by the MCP interactive lane and background index
//! jobs. A warm interactive Tree counts as held memory: a background job requests the warm Tree
//! dropped before it starts, and interactive calls wait (with a bound) while a background job
//! owns the permit, so the two never decode a large design at the same time.
//!
//! Guards own a handle to the gate, so a background permit can stay with a child retained for
//! cleanup after an abnormal worker exit instead of being released while that child may run.

use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

#[derive(Default)]
struct State {
    held: bool,
    warm_alive: bool,
    background_pending: usize,
}

struct Inner {
    state: Mutex<State>,
    ready: Condvar,
}

/// Debug-only opt-in marker for process tests: proves an interactive call actually entered the
/// waiting path (its first free-permit attempt failed) rather than only being queued.
#[cfg(debug_assertions)]
fn signal_heavy_wait() {
    if let Some(file) = std::env::var_os("FIGLENS_TEST_HEAVY_WAIT") {
        let _ = std::fs::write(
            format!("{}.reached", std::path::Path::new(&file).display()),
            "",
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeavyError {
    Timeout,
    Cancelled,
}

#[derive(Clone)]
pub struct HeavyGate {
    inner: Arc<Inner>,
}

impl Default for HeavyGate {
    fn default() -> Self {
        Self::new()
    }
}

impl HeavyGate {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                ready: Condvar::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn notify(&self) {
        self.inner.ready.notify_all();
    }

    /// Register a background index/model job. Until the ticket drops, interactive calls do not
    /// acquire the permit, and a live warm Tree drops itself; the permit is only granted once the
    /// warm Tree is gone.
    pub fn background(&self) -> BackgroundTicket {
        {
            let mut state = self.lock();
            state.background_pending += 1;
            drop(state);
            self.notify();
        }
        BackgroundTicket { gate: self.clone() }
    }

    pub fn try_acquire_background(&self) -> Option<HeavyPermit> {
        let mut state = self.lock();
        if !state.held && !state.warm_alive {
            state.held = true;
            return Some(HeavyPermit { gate: self.clone() });
        }
        None
    }

    /// Acquire for a background job, polling `cancelled` while waiting for the warm Tree to drop
    /// and for an active interactive call to finish.
    pub fn acquire_background(
        &self,
        mut cancelled: impl FnMut() -> bool,
    ) -> Result<HeavyPermit, HeavyError> {
        let mut state = self.lock();
        // The first attempt is immediate: a free permit is granted before checking cancellation.
        if !state.held && !state.warm_alive {
            state.held = true;
            return Ok(HeavyPermit { gate: self.clone() });
        }
        loop {
            if cancelled() {
                return Err(HeavyError::Cancelled);
            }
            let (next, _) = self
                .inner
                .ready
                .wait_timeout(state, Duration::from_millis(50))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state = next;
            // A waiter woken by a release must still observe cancellation before it takes the
            // permit.
            if cancelled() {
                return Err(HeavyError::Cancelled);
            }
            if !state.held && !state.warm_alive {
                state.held = true;
                return Ok(HeavyPermit { gate: self.clone() });
            }
        }
    }

    pub fn try_acquire_interactive(&self) -> Option<HeavyPermit> {
        let mut state = self.lock();
        if !state.held && state.background_pending == 0 {
            state.held = true;
            return Some(HeavyPermit { gate: self.clone() });
        }
        None
    }

    /// Acquire for an interactive call. Background jobs have priority: while one is pending or
    /// running, interactive waits up to `timeout`.
    pub fn acquire_interactive(
        &self,
        timeout: Duration,
        mut cancelled: impl FnMut() -> bool,
    ) -> Result<HeavyPermit, HeavyError> {
        // A huge configured wait (e.g. u64::MAX milliseconds) can overflow Instant; keep waiting
        // in bounded slices until the permit is free or the call is cancelled instead.
        let deadline = Instant::now().checked_add(timeout);
        let mut state = self.lock();
        // The first attempt is immediate: a free permit is granted before checking cancel or an
        // expired zero timeout, preserving zero-timeout and EOF behaviour.
        if !state.held && state.background_pending == 0 {
            state.held = true;
            return Ok(HeavyPermit { gate: self.clone() });
        }
        #[cfg(debug_assertions)]
        let mut wait_signaled = false;
        loop {
            if cancelled() {
                return Err(HeavyError::Cancelled);
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(HeavyError::Timeout);
            }
            let wait = deadline.map_or(Duration::from_millis(50), |deadline| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(50))
            });
            #[cfg(debug_assertions)]
            if !wait_signaled {
                signal_heavy_wait();
                wait_signaled = true;
            }
            let (next, _) = self
                .inner
                .ready
                .wait_timeout(state, wait)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state = next;
            // A waiter woken by a release must observe cancellation or its deadline before it
            // can take the permit.
            if cancelled() {
                return Err(HeavyError::Cancelled);
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(HeavyError::Timeout);
            }
            if !state.held && state.background_pending == 0 {
                state.held = true;
                return Ok(HeavyPermit { gate: self.clone() });
            }
        }
    }

    /// Mark that this lane currently holds a decoded warm Tree.
    pub fn warm(&self) -> WarmTree {
        {
            let mut state = self.lock();
            state.warm_alive = true;
            drop(state);
            self.notify();
        }
        WarmTree { gate: self.clone() }
    }

    /// Whether a background job is waiting and the interactive lane should drop its warm Tree.
    pub fn should_drop_warm(&self) -> bool {
        let state = self.lock();
        state.warm_alive && state.background_pending > 0
    }

    fn release_held(&self) {
        {
            let mut state = self.lock();
            state.held = false;
            drop(state);
            self.notify();
        }
    }

    fn drop_warm(&self) {
        {
            let mut state = self.lock();
            state.warm_alive = false;
            drop(state);
            self.notify();
        }
    }

    fn release_background(&self) {
        {
            let mut state = self.lock();
            state.background_pending = state.background_pending.saturating_sub(1);
            drop(state);
            self.notify();
        }
    }
}

pub struct HeavyPermit {
    gate: HeavyGate,
}

impl Drop for HeavyPermit {
    fn drop(&mut self) {
        self.gate.release_held();
    }
}

pub struct BackgroundTicket {
    gate: HeavyGate,
}

impl Drop for BackgroundTicket {
    fn drop(&mut self) {
        self.gate.release_background();
    }
}

pub struct WarmTree {
    gate: HeavyGate,
}

impl Drop for WarmTree {
    fn drop(&mut self) {
        self.gate.drop_warm();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    #[test]
    fn background_waits_for_warm_tree_and_permit_is_exclusive() {
        let gate = Arc::new(HeavyGate::new());
        let warm = gate.warm();
        assert!(!gate.should_drop_warm());
        let ticket = gate.background();
        assert!(gate.should_drop_warm());
        assert!(gate.try_acquire_interactive().is_none());
        let t = {
            let gate = gate.clone();
            thread::spawn(move || {
                let _permit = gate.acquire_background(|| false).unwrap();
                assert!(gate.try_acquire_background().is_none());
                assert!(gate.try_acquire_interactive().is_none());
            })
        };
        // The background job cannot start while the warm Tree exists.
        thread::sleep(Duration::from_millis(80));
        drop(warm);
        t.join().unwrap();
        drop(ticket);
        let _permit = gate
            .try_acquire_interactive()
            .expect("permit free after background");
    }

    #[test]
    fn interactive_times_out_while_background_is_pending() {
        let gate = HeavyGate::new();
        let _ticket = gate.background();
        let started = Instant::now();
        assert_eq!(
            gate.acquire_interactive(Duration::from_millis(60), || false)
                .err(),
            Some(HeavyError::Timeout)
        );
        assert!(started.elapsed() >= Duration::from_millis(50));
    }

    #[test]
    fn background_acquire_observes_cancellation_and_releases_permits_on_drop() {
        let gate = Arc::new(HeavyGate::new());
        let _warm = gate.warm();
        let cancel = Arc::new(AtomicBool::new(false));
        let thread = {
            let gate = gate.clone();
            let cancel = cancel.clone();
            thread::spawn(move || {
                assert_eq!(
                    gate.acquire_background(|| cancel.load(Ordering::SeqCst))
                        .err(),
                    Some(HeavyError::Cancelled)
                );
            })
        };
        thread::sleep(Duration::from_millis(60));
        cancel.store(true, Ordering::SeqCst);
        thread.join().unwrap();
    }

    #[test]
    fn interactive_can_acquire_while_its_own_warm_tree_is_alive() {
        let gate = HeavyGate::new();
        let warm = gate.warm();
        {
            let _permit = gate
                .try_acquire_interactive()
                .expect("no background pending");
        }
        assert!(!gate.should_drop_warm());
        drop(warm);
    }

    #[test]
    fn huge_interactive_timeout_does_not_overflow_and_observes_cancellation() {
        let gate = Arc::new(HeavyGate::new());
        let _ticket = gate.background();
        let cancel = Arc::new(AtomicBool::new(false));
        let thread = {
            let gate = gate.clone();
            let cancel = cancel.clone();
            thread::spawn(move || {
                assert_eq!(
                    gate.acquire_interactive(Duration::MAX, || cancel.load(Ordering::SeqCst))
                        .err(),
                    Some(HeavyError::Cancelled)
                );
            })
        };
        thread::sleep(Duration::from_millis(60));
        cancel.store(true, Ordering::SeqCst);
        thread.join().unwrap();
    }

    #[test]
    fn an_owned_permit_outlives_the_gate_handle_it_was_taken_from() {
        let gate = HeavyGate::new();
        let permit = gate.try_acquire_interactive().expect("free");
        // A retained permit can be stored without borrowing the caller's gate handle.
        let hold = std::thread::spawn(move || {
            let _permit = permit;
            thread::sleep(Duration::from_millis(40));
        });
        drop(gate);
        hold.join().unwrap();
    }

    #[test]
    fn first_free_acquire_wins_before_cancel_and_zero_timeout() {
        let gate = HeavyGate::new();
        let permit = gate
            .acquire_interactive(Duration::ZERO, || true)
            .expect("a free permit is granted on the first attempt before cancel or timeout");
        drop(permit);
        let permit = gate
            .acquire_background(|| true)
            .expect("a free background permit is granted on the first attempt before cancel");
        drop(permit);
    }

    #[test]
    fn zero_timeout_times_out_when_the_permit_is_not_free() {
        let gate = HeavyGate::new();
        let held = gate.try_acquire_interactive().expect("free");
        assert_eq!(
            gate.acquire_interactive(Duration::ZERO, || false).err(),
            Some(HeavyError::Timeout)
        );
        drop(held);
    }

    #[test]
    fn waiting_interactive_checks_cancel_after_waking_before_granting() {
        let gate = Arc::new(HeavyGate::new());
        let held = gate.try_acquire_interactive().expect("free");
        let cancel = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(2));
        let first = Arc::new(AtomicBool::new(true));
        let waiter = {
            let gate = gate.clone();
            let cancel = cancel.clone();
            let barrier = barrier.clone();
            let first = first.clone();
            thread::spawn(move || {
                gate.acquire_interactive(Duration::MAX, || {
                    if first.swap(false, Ordering::SeqCst) {
                        // The gate lock is held while the waiter is about to sleep; release the
                        // permit only after cancellation is already visible.
                        barrier.wait();
                    }
                    cancel.load(Ordering::SeqCst)
                })
            })
        };
        barrier.wait();
        cancel.store(true, Ordering::SeqCst);
        drop(held);
        assert_eq!(waiter.join().unwrap().err(), Some(HeavyError::Cancelled));
    }

    #[test]
    fn waiting_background_checks_cancel_after_waking_before_granting() {
        let gate = Arc::new(HeavyGate::new());
        let held = gate.try_acquire_interactive().expect("free");
        let cancel = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(2));
        let first = Arc::new(AtomicBool::new(true));
        let waiter = {
            let gate = gate.clone();
            let cancel = cancel.clone();
            let barrier = barrier.clone();
            let first = first.clone();
            thread::spawn(move || {
                gate.acquire_background(|| {
                    if first.swap(false, Ordering::SeqCst) {
                        barrier.wait();
                    }
                    cancel.load(Ordering::SeqCst)
                })
            })
        };
        barrier.wait();
        cancel.store(true, Ordering::SeqCst);
        drop(held);
        assert_eq!(waiter.join().unwrap().err(), Some(HeavyError::Cancelled));
    }
}
