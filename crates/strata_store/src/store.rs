//! Core Signal-Driven Reactive Global State Store with RAII Subscription Guards.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use strata_dom::Signal;

type Listener<T> = Rc<dyn Fn(&T)>;

struct ListenerEntry<T> {
    id: u64,
    callback: Listener<T>,
}

/// RAII subscription handle returned by [`Store::subscribe`].
///
/// Dropping this guard automatically unsubscribes the listener from the store, preventing
/// closure leaks on component unmount. Call [`Self::detach`] to keep the listener alive for
/// the lifetime of the store, or [`Self::unsubscribe`] to remove it explicitly.
#[must_use = "dropping SubscriptionGuard immediately unsubscribes the listener; store it or call .detach()"]
pub struct SubscriptionGuard {
    unsubscribe_fn: Option<Box<dyn FnOnce()>>,
}

impl SubscriptionGuard {
    fn new(unsubscribe_fn: impl FnOnce() + 'static) -> Self {
        Self {
            unsubscribe_fn: Some(Box::new(unsubscribe_fn)),
        }
    }

    /// Explicitly removes the listener immediately.
    pub fn unsubscribe(mut self) {
        if let Some(f) = self.unsubscribe_fn.take() {
            f();
        }
    }

    /// Detaches the guard so the listener stays registered for the lifetime of the store.
    pub fn detach(mut self) {
        self.unsubscribe_fn = None;
    }
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        if let Some(f) = self.unsubscribe_fn.take() {
            f();
        }
    }
}

impl std::fmt::Debug for SubscriptionGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubscriptionGuard")
            .field("active", &self.unsubscribe_fn.is_some())
            .finish()
    }
}

/// Global reactive state container with atomic signal updates, untracked mutations,
/// slice selectors, and drop-based subscription cleanup.
#[derive(Clone)]
pub struct Store<T: Clone + PartialEq + 'static> {
    pub state: Signal<T>,
    listeners: Rc<RefCell<Vec<ListenerEntry<T>>>>,
    next_listener_id: Rc<Cell<u64>>,
}

impl<T: Clone + PartialEq + 'static> Store<T> {
    /// Creates a new reactive store initialized with initial state.
    pub fn new(initial: T) -> Self {
        Self {
            state: Signal::new(initial),
            listeners: Rc::new(RefCell::new(Vec::new())),
            next_listener_id: Rc::new(Cell::new(1)),
        }
    }

    /// Reads the current snapshot of store state and subscribes the active reactive scope.
    pub fn get(&self) -> T {
        self.state.get()
    }

    /// Reads the current snapshot without registering a dependency in any active reactive scope.
    pub fn untracked_get(&self) -> T {
        self.state.untracked_get()
    }

    /// Returns the number of currently active imperative listeners.
    pub fn listener_count(&self) -> usize {
        self.listeners.borrow().len()
    }

    /// Replaces store state and notifies subscribers without creating accidental reactive tracking.
    pub fn set(&self, next: T) {
        if next != self.state.untracked_get() {
            self.state.set(next.clone());
            // Clone listener handles and drop the RefCell borrow before invoking callbacks
            // so listeners can safely subscribe, unsubscribe, or mutate state re-entrantly.
            let callbacks: Vec<Listener<T>> = self
                .listeners
                .borrow()
                .iter()
                .map(|entry| Rc::clone(&entry.callback))
                .collect();
            for cb in callbacks {
                cb(&next);
            }
        }
    }

    /// Mutates state in-place using a closure and triggers reactive updates without tracking.
    pub fn update<F: FnOnce(&mut T)>(&self, updater: F) {
        let mut cur = self.state.untracked_get();
        updater(&mut cur);
        self.set(cur);
    }

    /// Slice selector: derives a fine-grained sub-signal that only emits updates
    /// when the selected property value changes.
    ///
    /// Note: For component-scoped cleanup on unmount, prefer [`Self::select_guarded`].
    pub fn select<R: Clone + PartialEq + 'static, F: Fn(&T) -> R + 'static>(
        &self,
        selector: F,
    ) -> Signal<R> {
        let (signal, guard) = self.select_guarded(selector);
        guard.detach();
        signal
    }

    /// Scoped slice selector returning both the derived [`Signal<R>`] and its RAII
    /// [`SubscriptionGuard`], allowing deterministic cleanup on component unmount.
    pub fn select_guarded<R: Clone + PartialEq + 'static, F: Fn(&T) -> R + 'static>(
        &self,
        selector: F,
    ) -> (Signal<R>, SubscriptionGuard) {
        let initial_slice = selector(&self.state.untracked_get());
        let slice_signal = Signal::new(initial_slice);

        let s_signal = slice_signal.clone();
        let guard = self.subscribe(move |new_state| {
            let next_slice = selector(new_state);
            if next_slice != s_signal.untracked_get() {
                s_signal.set(next_slice);
            }
        });

        (slice_signal, guard)
    }

    /// Subscribes an imperative callback invoked whenever store state changes, returning a
    /// drop-based [`SubscriptionGuard`] that unsubscribes automatically when dropped.
    pub fn subscribe<F: Fn(&T) + 'static>(&self, listener: F) -> SubscriptionGuard {
        let id = self.next_listener_id.get();
        self.next_listener_id.set(id.wrapping_add(1));

        self.listeners.borrow_mut().push(ListenerEntry {
            id,
            callback: Rc::new(listener),
        });

        let weak_listeners = Rc::downgrade(&self.listeners);
        SubscriptionGuard::new(move || {
            if let Some(listeners) = weak_listeners.upgrade() {
                if let Ok(mut list) = listeners.try_borrow_mut() {
                    list.retain(|entry| entry.id != id);
                }
            }
        })
    }
}

/// Convenience hook to create a reactive state store.
pub fn create_store<T: Clone + PartialEq + 'static>(initial: T) -> Store<T> {
    Store::new(initial)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[derive(Debug, Clone, PartialEq)]
    struct AppState {
        user: String,
        count: i32,
    }

    #[test]
    fn test_store_updates_and_selectors() {
        let store = create_store(AppState {
            user: "Alice".to_string(),
            count: 0,
        });

        let count_signal = store.select(|s| s.count);
        let user_signal = store.select(|s| s.user.clone());

        assert_eq!(count_signal.get(), 0);
        assert_eq!(user_signal.get(), "Alice");

        // Update count only
        store.update(|s| s.count += 1);
        assert_eq!(store.get().count, 1);
        assert_eq!(count_signal.get(), 1);
        assert_eq!(user_signal.get(), "Alice"); // Unchanged

        // Update user
        store.update(|s| s.user = "Bob".to_string());
        assert_eq!(user_signal.get(), "Bob");
    }

    #[test]
    fn test_subscription_guard_unsubscribes_on_drop_and_prevents_leaks() {
        let store = create_store(0i32);
        let hits = Rc::new(Cell::new(0usize));

        {
            let h = Rc::clone(&hits);
            let _guard = store.subscribe(move |_| h.set(h.get() + 1));
            assert_eq!(store.listener_count(), 1);
            store.set(1);
            store.set(2);
            assert_eq!(hits.get(), 2);
        }

        // Guard dropped -> listener automatically cleaned up
        assert_eq!(store.listener_count(), 0);
        store.set(3);
        assert_eq!(hits.get(), 2);

        // Guarded selector also cleans up cleanly on drop
        {
            let (doubled, _guard) = store.select_guarded(|v| v * 2);
            assert_eq!(store.listener_count(), 1);
            store.set(5);
            assert_eq!(doubled.untracked_get(), 10);
        }
        assert_eq!(store.listener_count(), 0);
    }

    #[test]
    fn test_set_update_select_do_not_accidentally_track_in_reactive_scope() {
        use strata_dom::ReactiveRuntime;

        let store = create_store(10i32);
        let sub_id = ReactiveRuntime::alloc_subscriber_id();
        let fired = Rc::new(Cell::new(0usize));
        let f_cb = Rc::clone(&fired);
        ReactiveRuntime::register_subscriber(
            sub_id,
            Rc::new(RefCell::new(move || f_cb.set(f_cb.get() + 1))),
        );

        assert!(ReactiveRuntime::push_evaluating(sub_id));
        let (_slice, _guard) = store.select_guarded(|v| *v);
        store.set(20);
        store.update(|v| *v += 1);
        ReactiveRuntime::pop_evaluating(sub_id);

        // None of set/update/select_guarded should have registered a dependency on store.state!
        assert_eq!(
            ReactiveRuntime::signal_subscription_count(store.state.id()),
            0
        );
        store.set(30);
        assert_eq!(fired.get(), 0);
        ReactiveRuntime::unregister_subscriber(sub_id);
    }
}
