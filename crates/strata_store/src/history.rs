//! Transactional Time-Travel History and Undo/Redo Engine for Strata Store.
//!
//! Features:
//! - Re-entrancy-safe `set` / `undo` / `redo` (never holds `RefCell` borrows across listener dispatch)
//! - `VecDeque` O(1) bounded history eviction
//! - Reactive `can_undo_signal()` and `can_redo_signal()`
//! - Labeled transactions (`begin_transaction`, `commit`, `rollback`) with nesting support
//! - Key-based gesture coalescing (`set_coalesced`, `update_coalesced`)

use crate::store::Store;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use strata_dom::Signal;

#[derive(Debug, Clone)]
struct HistoryEntry<T> {
    snapshot: T,
    label: Option<String>,
    coalesce_key: Option<String>,
}

#[derive(Debug, Clone)]
struct ActiveTransaction<T> {
    base_snapshot: T,
    label: Option<String>,
    depth: usize,
}

struct HistoryInner<T> {
    past: VecDeque<HistoryEntry<T>>,
    future: VecDeque<HistoryEntry<T>>,
    active_tx: Option<ActiveTransaction<T>>,
    max_depth: usize,
}

impl<T: Clone + PartialEq> HistoryInner<T> {
    fn push_past(&mut self, entry: HistoryEntry<T>) {
        if self.max_depth == 0 {
            return;
        }
        self.past.push_back(entry);
        while self.past.len() > self.max_depth {
            self.past.pop_front();
        }
    }
}

/// History store managing transactional undo/redo snapshots with O(1) bounded eviction,
/// reactive availability signals, and gesture coalescing.
#[derive(Clone)]
pub struct HistoryStore<T: Clone + PartialEq + 'static> {
    pub store: Store<T>,
    inner: Rc<RefCell<HistoryInner<T>>>,
    can_undo_sig: Signal<bool>,
    can_redo_sig: Signal<bool>,
}

impl<T: Clone + PartialEq + 'static> HistoryStore<T> {
    /// Creates a history store wrapping initial state with an undo depth limit.
    pub fn new(initial: T, max_depth: usize) -> Self {
        Self {
            store: Store::new(initial),
            inner: Rc::new(RefCell::new(HistoryInner {
                past: VecDeque::new(),
                future: VecDeque::new(),
                active_tx: None,
                max_depth,
            })),
            can_undo_sig: Signal::new(false),
            can_redo_sig: Signal::new(false),
        }
    }

    fn sync_signals(&self, can_undo: bool, can_redo: bool) {
        if self.can_undo_sig.untracked_get() != can_undo {
            self.can_undo_sig.set(can_undo);
        }
        if self.can_redo_sig.untracked_get() != can_redo {
            self.can_redo_sig.set(can_redo);
        }
    }

    /// Reads the present state (tracked in active reactive scopes).
    pub fn get(&self) -> T {
        self.store.get()
    }

    /// Reads the present state without registering reactive dependencies.
    pub fn untracked_get(&self) -> T {
        self.store.untracked_get()
    }

    /// Reactive signal reflecting whether an undo step is currently available.
    pub fn can_undo_signal(&self) -> Signal<bool> {
        self.can_undo_sig.clone()
    }

    /// Reactive signal reflecting whether a redo step is currently available.
    pub fn can_redo_signal(&self) -> Signal<bool> {
        self.can_redo_sig.clone()
    }

    /// Returns whether an undo step is available.
    pub fn can_undo(&self) -> bool {
        !self.inner.borrow().past.is_empty()
    }

    /// Returns whether a redo step is available.
    pub fn can_redo(&self) -> bool {
        !self.inner.borrow().future.is_empty()
    }

    /// Returns the number of undo snapshots currently retained.
    pub fn undo_len(&self) -> usize {
        self.inner.borrow().past.len()
    }

    /// Returns the number of redo snapshots currently retained.
    pub fn redo_len(&self) -> usize {
        self.inner.borrow().future.len()
    }

    /// Returns the label of the next undo entry, if any.
    pub fn undo_label(&self) -> Option<String> {
        self.inner
            .borrow()
            .past
            .back()
            .and_then(|e| e.label.clone())
    }

    /// Returns the label of the next redo entry, if any.
    pub fn redo_label(&self) -> Option<String> {
        self.inner
            .borrow()
            .future
            .back()
            .and_then(|e| e.label.clone())
    }

    /// Returns `true` if a transaction is currently open.
    pub fn in_transaction(&self) -> bool {
        self.inner.borrow().active_tx.is_some()
    }

    /// Mutates state, recording the transition in history and clearing the redo buffer.
    ///
    /// If a transaction is active, state updates live without pushing intermediate history entries
    /// until [`Self::commit`] is called.
    pub fn set(&self, new_state: T) {
        self.set_internal(new_state, None, None);
    }

    /// Mutates state with an optional human-readable undo label (e.g. `"Move Node"`).
    pub fn set_labeled(&self, label: impl Into<String>, new_state: T) {
        self.set_internal(new_state, Some(label.into()), None);
    }

    /// Mutates state with key-based gesture coalescing (e.g. slider drag `"opacity"`).
    ///
    /// Consecutive calls sharing the same `coalesce_key` preserve the pre-gesture snapshot at the
    /// top of the undo stack rather than pushing a separate entry per tick.
    pub fn set_coalesced(
        &self,
        coalesce_key: impl Into<String>,
        label: Option<String>,
        new_state: T,
    ) {
        self.set_internal(new_state, label, Some(coalesce_key.into()));
    }

    fn set_internal(
        &self,
        new_state: T,
        mut label: Option<String>,
        coalesce_key: Option<String>,
    ) {
        let current = self.store.untracked_get();
        if current == new_state {
            return;
        }

        let (can_undo, can_redo) = {
            let mut inner = self.inner.borrow_mut();
            if inner.active_tx.is_none() {
                let coalesced = match (&coalesce_key, inner.past.back_mut()) {
                    (Some(k), Some(top)) if top.coalesce_key.as_deref() == Some(k.as_str()) => {
                        if let Some(lbl) = label.take() {
                            top.label = Some(lbl);
                        }
                        true
                    }
                    _ => false,
                };
                if !coalesced {
                    inner.push_past(HistoryEntry {
                        snapshot: current,
                        label,
                        coalesce_key,
                    });
                }
                inner.future.clear();
            }
            (!inner.past.is_empty(), !inner.future.is_empty())
        };
        // All RefCell borrows dropped before triggering listeners or signals!
        self.sync_signals(can_undo, can_redo);
        self.store.set(new_state);
    }

    /// Mutates state via closure and records it in undo history.
    pub fn update<F: FnOnce(&mut T)>(&self, updater: F) {
        let mut cur = self.store.untracked_get();
        updater(&mut cur);
        self.set(cur);
    }

    /// Mutates state via closure with a human-readable undo label.
    pub fn update_labeled<F: FnOnce(&mut T)>(&self, label: impl Into<String>, updater: F) {
        let mut cur = self.store.untracked_get();
        updater(&mut cur);
        self.set_labeled(label, cur);
    }

    /// Mutates state via closure with key-based gesture coalescing.
    pub fn update_coalesced<F: FnOnce(&mut T)>(
        &self,
        coalesce_key: impl Into<String>,
        label: Option<String>,
        updater: F,
    ) {
        let mut cur = self.store.untracked_get();
        updater(&mut cur);
        self.set_coalesced(coalesce_key, label, cur);
    }

    /// Begins a labeled undo transaction. Nested calls increment transaction depth and coalesce
    /// into the outermost transaction on [`Self::commit`].
    pub fn begin_transaction(&self, label: impl Into<String>) {
        let current = self.store.untracked_get();
        let mut inner = self.inner.borrow_mut();
        if let Some(ref mut tx) = inner.active_tx {
            tx.depth += 1;
        } else {
            let lbl = label.into();
            inner.active_tx = Some(ActiveTransaction {
                base_snapshot: current,
                label: (!lbl.is_empty()).then_some(lbl),
                depth: 1,
            });
        }
    }

    /// Commits the active transaction. At outer depth `1`, records a single undo entry if the
    /// state changed relative to the pre-transaction snapshot. Returns `true` if a new entry was pushed.
    pub fn commit(&self) -> bool {
        let current = self.store.untracked_get();
        let (pushed, can_undo, can_redo) = {
            let mut inner = self.inner.borrow_mut();
            let Some(mut tx) = inner.active_tx.take() else {
                return false;
            };
            if tx.depth > 1 {
                tx.depth -= 1;
                inner.active_tx = Some(tx);
                return false;
            }
            let pushed = if tx.base_snapshot != current {
                inner.push_past(HistoryEntry {
                    snapshot: tx.base_snapshot,
                    label: tx.label,
                    coalesce_key: None,
                });
                inner.future.clear();
                true
            } else {
                false
            };
            (pushed, !inner.past.is_empty(), !inner.future.is_empty())
        };
        self.sync_signals(can_undo, can_redo);
        pushed
    }

    /// Aborts the active transaction (regardless of nesting depth) and restores the exact
    /// pre-transaction state without creating an undo entry.
    pub fn rollback(&self) -> bool {
        let restore_snapshot = {
            let mut inner = self.inner.borrow_mut();
            inner.active_tx.take().map(|tx| tx.base_snapshot)
        };
        if let Some(base) = restore_snapshot {
            self.store.set(base);
            true
        } else {
            false
        }
    }

    /// Runs `f` inside a labeled transaction, committing automatically when `f` returns.
    pub fn transaction<R>(&self, label: impl Into<String>, f: impl FnOnce(&Self) -> R) -> R {
        self.begin_transaction(label);
        let result = f(self);
        self.commit();
        result
    }

    /// Steps backwards to the previous state. Returns `true` if state was restored.
    ///
    /// Safe for listeners that inspect `can_undo()`/`can_redo()` or trigger re-entrant mutations.
    pub fn undo(&self) -> bool {
        let current = self.store.untracked_get();
        let transition = {
            let mut inner = self.inner.borrow_mut();
            // Do not allow partial undo mid-transaction; commit/rollback first.
            if inner.active_tx.is_some() {
                return false;
            }
            if let Some(entry) = inner.past.pop_back() {
                inner.future.push_back(HistoryEntry {
                    snapshot: current,
                    label: entry.label,
                    coalesce_key: None,
                });
                Some((
                    entry.snapshot,
                    !inner.past.is_empty(),
                    !inner.future.is_empty(),
                ))
            } else {
                None
            }
        };

        if let Some((prev, can_undo, can_redo)) = transition {
            self.sync_signals(can_undo, can_redo);
            self.store.set(prev);
            true
        } else {
            false
        }
    }

    /// Steps forward to the next state. Returns `true` if state was re-applied.
    ///
    /// Safe for listeners that inspect `can_undo()`/`can_redo()` or trigger re-entrant mutations.
    pub fn redo(&self) -> bool {
        let current = self.store.untracked_get();
        let transition = {
            let mut inner = self.inner.borrow_mut();
            if inner.active_tx.is_some() {
                return false;
            }
            if let Some(entry) = inner.future.pop_back() {
                inner.push_past(HistoryEntry {
                    snapshot: current,
                    label: entry.label,
                    coalesce_key: None,
                });
                Some((
                    entry.snapshot,
                    !inner.past.is_empty(),
                    !inner.future.is_empty(),
                ))
            } else {
                None
            }
        };

        if let Some((next, can_undo, can_redo)) = transition {
            self.sync_signals(can_undo, can_redo);
            self.store.set(next);
            true
        } else {
            false
        }
    }

    /// Clears both undo and redo buffers (and cancels any pending transaction metadata).
    pub fn clear_history(&self) {
        {
            let mut inner = self.inner.borrow_mut();
            inner.past.clear();
            inner.future.clear();
            inner.active_tx = None;
        }
        self.sync_signals(false, false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn test_time_travel_undo_redo_and_reactive_signals() {
        let history = HistoryStore::new(10, 5);
        let can_u = history.can_undo_signal();
        let can_r = history.can_redo_signal();

        assert_eq!(history.get(), 10);
        assert!(!history.can_undo());
        assert!(!history.can_redo());
        assert!(!can_u.untracked_get());
        assert!(!can_r.untracked_get());

        history.set_labeled("Step 1", 20);
        history.set_labeled("Step 2", 30);

        assert_eq!(history.get(), 30);
        assert!(history.can_undo());
        assert!(can_u.untracked_get());
        assert!(!can_r.untracked_get());
        assert_eq!(history.undo_label().as_deref(), Some("Step 2"));

        assert!(history.undo());
        assert_eq!(history.get(), 20);
        assert!(can_r.untracked_get());
        assert_eq!(history.redo_label().as_deref(), Some("Step 2"));

        assert!(history.undo());
        assert_eq!(history.get(), 10);
        assert!(!can_u.untracked_get());

        assert!(history.redo());
        assert_eq!(history.get(), 20);
        assert!(history.redo());
        assert_eq!(history.get(), 30);
        assert!(!can_r.untracked_get());
    }

    #[test]
    fn test_reentrant_listener_reading_can_undo_and_mutating_does_not_panic() {
        let history = HistoryStore::new(0i32, 8);
        let observed = Rc::new(RefCell::new(Vec::<(i32, bool, bool)>::new()));
        let triggered_followup = Rc::new(Cell::new(false));

        let h_cb = history.clone();
        let obs_cb = Rc::clone(&observed);
        let trig_cb = Rc::clone(&triggered_followup);
        let _guard = history.store.subscribe(move |val| {
            // Previously panicked with RefCell already mutably borrowed!
            let cu = h_cb.can_undo();
            let cr = h_cb.can_redo();
            obs_cb.borrow_mut().push((*val, cu, cr));
            if *val == 1 && !trig_cb.replace(true) {
                h_cb.set(2);
            }
        });

        history.set(1);
        assert_eq!(history.get(), 2);
        assert!(history.undo());
        assert_eq!(history.get(), 1);
        assert!(history.redo());
        assert_eq!(history.get(), 2);
        assert_eq!(observed.borrow().len(), 4);
    }

    #[test]
    fn test_transactions_commit_rollback_and_gesture_coalescing() {
        let history = HistoryStore::new(0i32, 3);

        // Labeled transaction collapses 3 intermediate edits into 1 undo entry
        history.begin_transaction("Bulk Increment");
        history.set(1);
        history.set(2);
        history.set(3);
        assert!(!history.can_undo());
        assert!(history.commit());
        assert_eq!(history.undo_len(), 1);
        assert_eq!(history.undo_label().as_deref(), Some("Bulk Increment"));
        assert!(history.undo());
        assert_eq!(history.get(), 0);
        assert!(history.redo());
        assert_eq!(history.get(), 3);

        // Rollback restores pre-transaction snapshot with zero extra history entries
        history.begin_transaction("Cancelled Drag");
        history.set(50);
        history.set(99);
        assert!(history.rollback());
        assert_eq!(history.get(), 3);
        assert_eq!(history.undo_len(), 1);

        // Gesture coalescing merges repeated updates with the same key
        history.set_coalesced("slider:gain", Some("Adjust Gain".into()), 10);
        history.set_coalesced("slider:gain", Some("Adjust Gain".into()), 20);
        history.set_coalesced("slider:gain", Some("Adjust Gain".into()), 30);
        assert_eq!(history.undo_len(), 2);
        assert!(history.undo());
        assert_eq!(history.get(), 3);

        // Bounded VecDeque eviction caps depth cleanly at max_depth = 3
        history.set(101);
        history.set(102);
        history.set(103);
        history.set(104);
        assert_eq!(history.undo_len(), 3);
    }
}
