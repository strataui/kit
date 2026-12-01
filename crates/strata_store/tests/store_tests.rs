use serde::{Deserialize, Serialize};
use strata_store::prelude::*;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct CartState {
    items: Vec<String>,
    total_cents: u64,
}

#[test]
fn test_cart_store_selectors_and_history() {
    let history_store = HistoryStore::new(
        CartState {
            items: Vec::new(),
            total_cents: 0,
        },
        10,
    );

    // Initial state
    assert_eq!(history_store.get().total_cents, 0);

    // Add item
    history_store.update(|c| {
        c.items.push("Strata Pro License".to_string());
        c.total_cents += 9900;
    });

    assert_eq!(history_store.get().total_cents, 9900);
    assert_eq!(history_store.get().items.len(), 1);

    // Add another item
    history_store.update(|c| {
        c.items.push("Support Plan".to_string());
        c.total_cents += 4900;
    });

    assert_eq!(history_store.get().total_cents, 14800);
    assert_eq!(history_store.get().items.len(), 2);

    // Undo last addition
    assert!(history_store.undo());
    assert_eq!(history_store.get().total_cents, 9900);
    assert_eq!(history_store.get().items.len(), 1);

    // Redo
    assert!(history_store.redo());
    assert_eq!(history_store.get().total_cents, 14800);
}

#[derive(ReactiveStore, Clone, Debug, Default, PartialEq)]
pub struct ClusterNodeStoreState {
    pub hostname: String,
    pub load_avg: f32,
    pub active_tasks: u32,
}

#[test]
fn test_reactive_store_derive_integration() {
    let initial = ClusterNodeStoreState {
        hostname: "worker-01".to_string(),
        load_avg: 1.25,
        active_tasks: 8,
    };

    let store = initial.into_store();
    assert_eq!(store.hostname.get(), "worker-01");
    assert_eq!(store.load_avg.get(), 1.25);
    assert_eq!(store.active_tasks.get(), 8);

    store.batch(|s| {
        s.load_avg.set(2.85);
        s.active_tasks.set(16);
    });

    assert_eq!(store.load_avg.get(), 2.85);
    assert_eq!(store.active_tasks.get(), 16);

    let snap = store.snapshot();
    assert_eq!(snap.load_avg, 2.85);
    assert_eq!(snap.active_tasks, 16);
}

#[derive(ReactiveStore, Clone, Debug, PartialEq)]
pub struct GenericTelemetryState<T: Clone + PartialEq + 'static = i32, const N: usize = 2>
where
    T: Default,
{
    pub label: String,
    pub sample: T,
    pub history: [T; N],
}

impl<T: Clone + PartialEq + Default + 'static, const N: usize> Default
    for GenericTelemetryState<T, N>
{
    fn default() -> Self {
        Self {
            label: String::new(),
            sample: T::default(),
            history: std::array::from_fn(|_| T::default()),
        }
    }
}

#[test]
fn test_generic_reactive_store_with_trait_bounds_const_generic_and_where_clause() {
    let initial = GenericTelemetryState::<u32, 3> {
        label: "sensor-a".to_string(),
        sample: 42,
        history: [1, 2, 3],
    };
    let store = initial.into_store();
    assert_eq!(store.label.get(), "sensor-a");
    assert_eq!(store.sample.get(), 42);
    assert_eq!(store.history.get(), [1, 2, 3]);

    let snap = store.snapshot();
    store.sample.set(99);
    assert_eq!(store.sample.get(), 99);
    store.restore(&snap);
    assert_eq!(store.sample.get(), 42);

    let default_store: GenericTelemetryStateStore<i32, 2> = Default::default();
    assert_eq!(default_store.sample.get(), 0);
}

