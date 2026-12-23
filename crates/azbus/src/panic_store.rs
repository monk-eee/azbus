//! The shared store for unit tests: it can panic at any chosen point of an operation.

use azuniverse_store::anyspawn::Spawner;
use azuniverse_store::rusqlite::Transaction;
use azuniverse_store::{Location, Schema, Store, StoreError, StoreOptions};
use std::panic::resume_unwind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Each store call has three points: just before it, at the end of its transaction, and just
/// after it.
pub(crate) const POINTS_PER_CALL: usize = 3;

#[derive(Default)]
pub(crate) struct Trigger {
    /// 0 is off.
    point: AtomicUsize,
    calls: AtomicUsize,
}

impl Trigger {
    /// Panics at `point`, counted from [`POINTS_PER_CALL`] for the next call. 0 turns it off.
    pub(crate) fn arm(&self, point: usize) {
        self.calls.store(0, Ordering::SeqCst);
        self.point.store(point, Ordering::SeqCst);
    }

    fn next_call(&self) -> usize {
        POINTS_PER_CALL * (self.calls.fetch_add(1, Ordering::SeqCst) + 1)
    }

    fn reach(&self, point: usize) {
        let wanted = self.point.load(Ordering::SeqCst);
        if wanted == point {
            self.point.store(0, Ordering::SeqCst);
            resume_unwind(Box::new("expected"));
        }
    }

    pub(crate) fn has_fired(&self) -> bool {
        self.point.load(Ordering::SeqCst) == 0
    }
}

#[derive(Clone)]
pub(crate) struct PanickingStore {
    store: Store,
    pub(crate) trigger: Arc<Trigger>,
}

impl PanickingStore {
    pub(crate) async fn open_with(
        location: Location,
        schema: Schema,
        options: StoreOptions,
        spawner: Spawner,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            store: Store::open_with(location, schema, options, spawner).await?,
            trigger: Arc::default(),
        })
    }

    pub(crate) async fn close(self) -> Result<(), StoreError> {
        self.store.close().await
    }

    pub(crate) async fn write<T, E, F>(&self, op: F) -> Result<Result<T, E>, StoreError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        let call = self.trigger.next_call();
        self.trigger.reach(call);
        let trigger = Arc::clone(&self.trigger);
        let done = self
            .store
            .write(move |tx| {
                let done = op(tx);
                trigger.reach(call + 1);
                done
            })
            .await;
        self.trigger.reach(call + 2);
        done
    }

    pub(crate) async fn read<T, E, F>(&self, op: F) -> Result<Result<T, E>, StoreError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        let call = self.trigger.next_call();
        self.trigger.reach(call);
        let trigger = Arc::clone(&self.trigger);
        let done = self
            .store
            .read(move |tx| {
                let done = op(tx);
                trigger.reach(call + 1);
                done
            })
            .await;
        self.trigger.reach(call + 2);
        done
    }
}
