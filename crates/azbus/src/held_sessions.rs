//! Session locks end with the link or connection that took them.

use crate::store::BrokerStore;
use crate::wire::{EntityName, ServiceBusError};
use azuniverse_runtime::exec;
use tracing::warn;

/// The links of one connection that have locked a session, or are about to.
///
/// What is left when this is dropped is released in the background, so that a session isn't
/// locked for nobody after the connection stopped halfway.
pub(crate) struct HeldSessions {
    store: BrokerStore,
    connection: String,
    next_link: u64,
    links: Vec<HeldSession>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldSession {
    pub(crate) entity: EntityName,
    /// Names one link only, because clients may use a link name again on the same connection.
    pub(crate) owner: String,
    /// Unknown until the lock is taken, if the client asked for any session.
    pub(crate) session: Option<String>,
}

impl HeldSessions {
    pub(crate) fn new(store: BrokerStore, connection: String) -> Self {
        Self {
            store,
            connection,
            next_link: 0,
            links: Vec::new(),
        }
    }

    /// Takes a session for the link `name`.
    pub(crate) async fn acquire(
        &mut self,
        entity: EntityName,
        requested: Option<String>,
        name: &str,
    ) -> Result<(String, String, i64), ServiceBusError> {
        self.next_link += 1;
        let owner = format!("{}:{}:{name}", self.connection, self.next_link);
        self.links.push(HeldSession {
            entity: entity.clone(),
            owner: owner.clone(),
            session: requested.clone(),
        });
        let taken = self
            .store
            .acquire_session_lock(entity, requested, owner.clone());
        match taken.await {
            Ok((session, until_ms)) => {
                if let Some(link) = self.links.last_mut() {
                    link.session = Some(session.clone());
                }
                Ok((session, owner, until_ms))
            }
            Err(error) => {
                self.links.pop();
                Err(error)
            }
        }
    }

    /// Releases what one link holds. If that fails, the end of the connection tries again.
    pub(crate) async fn release(&mut self, link: &HeldSession) {
        if let Some(index) = self.links.iter().position(|held| held == link)
            && release(&self.store, link).await
        {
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

async fn release(store: &BrokerStore, link: &HeldSession) -> bool {
    let (entity, owner) = (link.entity.clone(), link.owner.clone());
    let released = match link.session.clone() {
        Some(session) => store.release_session_lock(entity, session, owner).await,
        None => store.release_sessions(entity, owner).await,
    };
    if let Err(error) = &released {
        warn!(%error, entity = %link.entity, "could not release a session lock");
    }
    released.is_ok()
}
