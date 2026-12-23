//! Session locks end with the link or connection that took them.

use crate::store::BrokerStore;
use crate::wire::EntityName;
use azuniverse_runtime::exec;
use tracing::warn;

/// The links of one connection that have locked a session, or are about to.
///
/// What is left when this is dropped is released in the background, so that a session isn't
/// locked for nobody after the connection stopped halfway.
pub(crate) struct HeldSessions {
    store: BrokerStore,
    links: Vec<(EntityName, String)>,
}

impl HeldSessions {
    pub(crate) fn new(store: BrokerStore) -> Self {
        Self {
            store,
            links: Vec::new(),
        }
    }

    /// Call this before `owner` takes a lock.
    pub(crate) fn add(&mut self, entity: EntityName, owner: String) {
        self.links.push((entity, owner));
    }

    /// Call this when the link added last got no lock.
    pub(crate) fn forget_last(&mut self) {
        self.links.pop();
    }

    /// Releases what one link holds. If that fails, the end of the connection tries again.
    pub(crate) async fn release(&mut self, owner: &str) {
        while let Some(index) = self.links.iter().position(|(_, held)| held == owner) {
            if !release(&self.store, &self.links[index]).await {
                return;
            }
            self.links.remove(index);
        }
    }

    pub(crate) async fn release_all(&mut self) {
        while let Some(link) = self.links.last() {
            if !release(&self.store, link).await {
                return;
            }
            self.links.pop();
        }
    }
}

impl Drop for HeldSessions {
    fn drop(&mut self) {
        let links = std::mem::take(&mut self.links);
        if links.is_empty() {
            return;
        }
        let store = self.store.clone();
        drop(exec::spawn(async move {
            for link in &links {
                release(&store, link).await;
            }
        }));
    }
}

async fn release(store: &BrokerStore, (entity, owner): &(EntityName, String)) -> bool {
    let released = store.release_sessions(entity.clone(), owner.clone()).await;
    if let Err(error) = &released {
        warn!(%error, %entity, "could not release a session lock");
    }
    released.is_ok()
}
