//! Bodies of large messages, kept in parts outside the `messages` table.
//!
//! SQLite rewrites a whole row to lock, release or dead-letter a message, and the store runs
//! one write at a time. A body in its own table is written once, in short transactions, so a
//! large message doesn't hold up small ones. Copies for several subscriptions share it.
//!
//! Triggers also keep the size of each queue and subscription, which every send checks.

use crate::store::{BrokerStore, RawMessageRow, next_lock_token, sql_err, store_err};
use crate::wire::{
    BrokerMessage, EntityName, LargeBody, NewMessage, ReceiveMode, ServiceBusError, SubQueue,
};
use azuniverse_runtime::exec;
use azuniverse_store::rusqlite::{self, OptionalExtension as _, Transaction, params};
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::warn;

/// Bodies up to this size stay in the `messages` table.
pub(crate) const MAX_INLINE_BODY: usize = 256 * 1024;
/// How many bytes of messages to take from the store at once. A larger message comes alone.
pub(crate) const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
const PART_SIZE: usize = 1024 * 1024;
/// Room to put the other sections of a message in front of its body without a second buffer.
const HEADROOM: usize = 4096;

pub(crate) const MIGRATION_V7: &str = r"
ALTER TABLE messages ADD COLUMN large_body_id INTEGER;
ALTER TABLE messages ADD COLUMN large_body_size INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_messages_large_body
    ON messages (large_body_id) WHERE large_body_id IS NOT NULL;
CREATE TABLE large_bodies (
    id   INTEGER NOT NULL,
    part INTEGER NOT NULL,
    data BLOB NOT NULL
);
CREATE UNIQUE INDEX idx_large_bodies ON large_bodies (id, part);
CREATE TRIGGER drop_large_body AFTER DELETE ON messages
WHEN OLD.large_body_id IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM messages WHERE large_body_id = OLD.large_body_id)
BEGIN
    DELETE FROM large_bodies WHERE id = OLD.large_body_id;
END;

CREATE TABLE entity_sizes (
    entity_path TEXT NOT NULL PRIMARY KEY,
    bytes       INTEGER NOT NULL
) WITHOUT ROWID;
INSERT INTO entity_sizes
    SELECT entity_path, SUM(LENGTH(body)) FROM messages GROUP BY entity_path;
CREATE TRIGGER add_message_size AFTER INSERT ON messages
BEGIN
    INSERT INTO entity_sizes VALUES (NEW.entity_path, LENGTH(NEW.body) + NEW.large_body_size)
        ON CONFLICT (entity_path) DO UPDATE SET bytes = bytes + excluded.bytes;
END;
CREATE TRIGGER subtract_message_size AFTER DELETE ON messages
BEGIN
    UPDATE entity_sizes SET bytes = bytes - LENGTH(OLD.body) - OLD.large_body_size
        WHERE entity_path = OLD.entity_path;
END;
";

/// A message taken from the store whose large body has not been read yet.
pub(crate) struct Taken {
    pub(crate) message: BrokerMessage,
    pub(crate) large_body: Option<LargeBody>,
    /// Locked only until its body is read, then deleted.
    delete: bool,
}

impl Taken {
    /// A message that stays in the store as it is.
    pub(crate) fn peeked(item: RawMessageRow, sub_queue: SubQueue) -> Self {
        let (large_body, count) = (item.large_body, item.delivery_count);
        Self {
            message: item.into_broker_message(sub_queue, None, None, count),
            large_body,
            delete: false,
        }
    }
}

/// Takes rows until their bodies add up to `max_bytes`, but always at least one.
pub(crate) fn take_rows(
    rows: impl Iterator<Item = rusqlite::Result<RawMessageRow>>,
    max_bytes: usize,
) -> Result<Vec<RawMessageRow>, ServiceBusError> {
    let (mut taken, mut bytes) = (Vec::new(), 0usize);
    for row in rows {
        let row = row.map_err(sql_err)?;
        bytes = bytes.saturating_add(row.body_size());
        if bytes > max_bytes && !taken.is_empty() {
            break;
        }
        taken.push(row);
    }
    Ok(taken)
}

/// How a receiver takes messages from one entity.
pub(crate) struct Claim<'a> {
    pub(crate) entity_path: &'a str,
    pub(crate) sub_queue: SubQueue,
    pub(crate) mode: ReceiveMode,
    pub(crate) counter: &'a AtomicU64,
    pub(crate) now_ms: i64,
    pub(crate) lock_duration_ms: i64,
}

impl Claim<'_> {
    /// Locks or deletes one message.
    pub(crate) fn take(
        &self,
        tx: &Transaction<'_>,
        item: RawMessageRow,
    ) -> Result<Taken, ServiceBusError> {
        let delivery_count = item.delivery_count.saturating_add(1);
        let (entity, sub_queue) = (self.entity_path, self.sub_queue.as_tag());
        let seq = item.sequence_number;
        let large_body = item.large_body;
        let delete = self.mode == ReceiveMode::ReceiveAndDelete;
        if delete && large_body.is_none() {
            tx.prepare_cached(
                "DELETE FROM messages
                 WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
            )
            .map_err(sql_err)?
            .execute(params![entity, sub_queue, seq])
            .map_err(sql_err)?;
            return Ok(Taken {
                message: item.into_broker_message(self.sub_queue, None, None, delivery_count),
                large_body,
                delete: false,
            });
        }
        let token = next_lock_token(self.counter, self.now_ms, seq);
        let until = self.now_ms.saturating_add(self.lock_duration_ms);
        tx.prepare_cached(
            "UPDATE messages
             SET state = 'locked', lock_token = ?1, locked_until_ms = ?2, delivery_count = ?3
             WHERE entity_path = ?4 AND sub_queue = ?5 AND sequence_number = ?6",
        )
        .map_err(sql_err)?
        .execute(params![
            token.as_bytes().as_slice(),
            until,
            delivery_count,
            entity,
            sub_queue,
            seq
        ])
        .map_err(sql_err)?;
        let (token, until) = (Some(token), Some(until));
        Ok(Taken {
            message: item.into_broker_message(self.sub_queue, token, until, delivery_count),
            large_body,
            delete,
        })
    }
}

/// Large bodies that were stored for a send. If the send stops halfway, for example by a panic,
/// those that no message uses are deleted in the background.
pub(crate) struct StoredBodies {
    store: BrokerStore,
    ids: Vec<i64>,
}

impl StoredBodies {
    pub(crate) fn new(store: &BrokerStore) -> Self {
        Self {
            store: store.clone(),
            ids: Vec::new(),
        }
    }

    /// Moves the large bodies out of `messages` into the store.
    pub(crate) async fn add(&mut self, messages: &mut [NewMessage]) -> Result<(), ServiceBusError> {
        for message in messages {
            if message.body.len() <= MAX_INLINE_BODY {
                continue;
            }
            // Never used twice: a late clean-up or a slow peek may still refer to an old one.
            let id = self.store.next_body_id.fetch_add(1, Ordering::Relaxed);
            self.ids.push(id);
            let body = std::mem::take(&mut message.body);
            message.large_body = Some(self.store.store_large_body(id, &body).await?);
        }
        Ok(())
    }

    /// Deletes what no message uses. Call this when the send has ended.
    pub(crate) async fn finish(mut self) {
        self.store.drop_unused_bodies(&self.ids).await;
        self.ids.clear();
    }
}

impl Drop for StoredBodies {
    fn drop(&mut self) {
        let ids = std::mem::take(&mut self.ids);
        if ids.is_empty() {
            return;
        }
        let store = self.store.clone();
        drop(exec::spawn(
            async move { store.drop_unused_bodies(&ids).await },
        ));
    }
}

impl BrokerStore {
    async fn store_large_body(&self, id: i64, body: &[u8]) -> Result<LargeBody, ServiceBusError> {
        for (part, data) in (0i64..).zip(body.chunks(PART_SIZE)) {
            let data = data.to_vec();
            self.store
                .write(move |tx| {
                    tx.execute(
                        "INSERT INTO large_bodies (id, part, data) VALUES (?1, ?2, ?3)",
                        params![id, part, data],
                    )
                    .map_err(sql_err)
                })
                .await
                .map_err(store_err)??;
        }
        Ok(LargeBody {
            id,
            size: body.len(),
        })
    }

    /// Deletes those of `ids` that no message uses, for example after a failed send. What an
    /// interrupted send leaves behind is deleted when the store is opened again.
    async fn drop_unused_bodies(&self, ids: &[i64]) {
        if ids.is_empty() {
            return;
        }
        let ids = ids.to_vec();
        let dropped = self
            .store
            .write(move |tx| -> Result<(), ServiceBusError> {
                for id in ids {
                    tx.execute(
                        "DELETE FROM large_bodies WHERE id = ?1
                         AND NOT EXISTS (SELECT 1 FROM messages WHERE large_body_id = ?1)",
                        params![id],
                    )
                    .map_err(sql_err)?;
                }
                Ok(())
            })
            .await;
        if let Err(error) = dropped.map_err(store_err).flatten() {
            warn!(%error, "could not delete an unused message body");
        }
    }

    /// Reads the large bodies of `taken` messages. Leaves out one that fails, because the
    /// others may already be deleted from the store.
    pub(crate) async fn read_bodies(
        &self,
        entity_path: &EntityName,
        taken: Vec<Taken>,
    ) -> Vec<BrokerMessage> {
        let mut messages = Vec::with_capacity(taken.len());
        for item in taken {
            let sequence_number = item.message.sequence_number.0;
            match self.read_body(entity_path, item).await {
                Ok(message) => messages.extend(message),
                Err(error) => warn!(
                    %error, entity = entity_path.as_str(), sequence_number,
                    "could not read a large message"
                ),
            }
        }
        messages
    }

    async fn read_body(
        &self,
        entity_path: &EntityName,
        mut item: Taken,
    ) -> Result<Option<BrokerMessage>, ServiceBusError> {
        if let Some(large) = item.large_body {
            let Some(body) = self.read_large_body(large, large.size).await? else {
                return Ok(None);
            };
            item.message.body = body;
        }
        if item.delete
            && let Some(token) = item.message.lock_token.take()
        {
            self.complete(entity_path.clone(), item.message.sub_queue, token)
                .await?;
            item.message.locked_until_ms = None;
        }
        Ok(Some(item.message))
    }

    /// Reads at least the first `wanted` bytes, one part at a time so that writes can go on.
    /// Returns `None` if the message was deleted in the meantime.
    pub(crate) async fn read_large_body(
        &self,
        large: LargeBody,
        wanted: usize,
    ) -> Result<Option<Vec<u8>>, ServiceBusError> {
        let wanted = wanted.min(large.size);
        let mut body = Vec::with_capacity(wanted + HEADROOM);
        let mut part = 0i64;
        while body.len() < wanted {
            let data = self
                .store
                .read(move |tx| -> Result<Option<Vec<u8>>, ServiceBusError> {
                    tx.query_row(
                        "SELECT data FROM large_bodies WHERE id = ?1 AND part = ?2",
                        params![large.id, part],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_err)
                })
                .await
                .map_err(store_err)??;
            let Some(data) = data else {
                self.warn_if_still_stored(large).await?;
                return Ok(None);
            };
            body.extend_from_slice(&data);
            part += 1;
        }
        Ok(Some(body))
    }

    async fn warn_if_still_stored(&self, large: LargeBody) -> Result<(), ServiceBusError> {
        let message = self
            .store
            .read(move |tx| {
                tx.query_row(
                    "SELECT entity_path, sequence_number FROM messages WHERE large_body_id = ?1",
                    params![large.id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()
                .map_err(sql_err)
            })
            .await
            .map_err(store_err)??;
        if let Some((entity, sequence_number)) = message {
            warn!(%entity, sequence_number, "a stored message has lost its body");
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)] // Test assertions may panic on unexpected fixture failure.
mod tests {
    use super::*;
    use crate::store::BROKER_SCHEMA;
    use crate::wire::{QueueConfig, SequenceNumber, SubscriptionConfig, TopicConfig};
    use azuniverse_clock::SystemClock;
    use azuniverse_runtime::boot::{BootOptions, block_on_with};
    use azuniverse_runtime::exec;
    use azuniverse_store::{DiskLayout, Location, Schema, Store, StoreOptions};
    use std::sync::Arc;

    const LARGE: usize = 5 * PART_SIZE / 2;

    fn name(name: &str) -> EntityName {
        EntityName::parse(name).expect("name")
    }

    fn large(marker: u8) -> NewMessage {
        let body = (0..LARGE).map(|i| marker ^ u8::try_from(i % 251).expect("fits"));
        NewMessage {
            body: body.collect(),
            ..NewMessage::default()
        }
    }

    async fn open(location: Location) -> BrokerStore {
        BrokerStore::open(location, Arc::new(SystemClock), exec::spawner())
            .await
            .expect("store")
    }

    async fn memory_store_with(queue: QueueConfig) -> BrokerStore {
        let store = open(Location::Memory).await;
        store.ensure_queue(queue).await.expect("queue");
        store
    }

    async fn stored_parts(store: &BrokerStore) -> i64 {
        store
            .store
            .read(|tx| tx.query_row("SELECT COUNT(*) FROM large_bodies", [], |row| row.get(0)))
            .await
            .expect("store")
            .expect("count")
    }

    fn run<F: Future<Output = ()> + Send + 'static>(test: impl FnOnce() -> F + Send + 'static) {
        block_on_with(&BootOptions::new("azbus-large-bodies"), |_| test()).expect("arty boot");
    }

    #[test]
    fn a_large_body_stays_whole_until_its_message_is_settled() {
        run(|| async {
            let store = memory_store_with(QueueConfig::new(name("q"))).await;
            store
                .enqueue(name("q"), vec![large(1), large(2)])
                .await
                .expect("send");
            assert_eq!(stored_parts(&store).await, 6);

            let main = SubQueue::Main;
            let peeked = store.peek(name("q"), main, SequenceNumber(0), 10).await;
            let peeked = peeked.expect("peek");
            assert!(peeked[0].body == large(1).body && peeked[1].body == large(2).body);
            let previews = store
                .peek_previews(name("q"), main, SequenceNumber(0), 10, 10)
                .await;
            for (message, size) in previews.expect("peek") {
                assert_eq!((message.body.len(), size), (PART_SIZE, LARGE));
            }

            // One at a time, because two would pass the limit in bytes.
            let locked = store
                .receive_up_to(name("q"), main, ReceiveMode::PeekLock, 10, LARGE)
                .await
                .expect("receive");
            assert_eq!(locked.len(), 1);
            let token = locked[0].lock_token.expect("lock");
            store
                .abandon(name("q"), main, token)
                .await
                .expect("abandon");

            let deleted = store
                .receive(name("q"), main, ReceiveMode::ReceiveAndDelete, 1)
                .await
                .expect("receive");
            assert!(deleted[0].body == large(1).body && deleted[0].lock_token.is_none());
            assert_eq!(stored_parts(&store).await, 3);

            let locked = store
                .receive(name("q"), main, ReceiveMode::PeekLock, 1)
                .await
                .expect("receive");
            assert!(locked[0].body == large(2).body);
            let token = locked[0].lock_token.expect("lock");
            store
                .complete(name("q"), main, token)
                .await
                .expect("complete");
            assert_eq!(stored_parts(&store).await, 0);
        });
    }

    #[test]
    fn subscriptions_share_a_large_body() {
        run(|| async {
            let store = open(Location::Memory).await;
            let topic = TopicConfig::new(name("t"));
            store.ensure_topic(topic).await.expect("topic");
            for subscription in ["a", "b"] {
                let config = SubscriptionConfig::new(name("t"), name(subscription));
                store
                    .ensure_subscription(config, true)
                    .await
                    .expect("subscription");
            }
            store
                .publish_to_topic(name("t"), vec![large(3)])
                .await
                .expect("send");
            for (subscription, left) in [("a", 3), ("b", 0)] {
                assert_eq!(stored_parts(&store).await, 3);
                let path = crate::wire::subscription_storage_path(&name("t"), &name(subscription));
                let received = store
                    .receive(path, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 1)
                    .await
                    .expect("receive");
                assert!(received[0].body == large(3).body);
                assert_eq!(stored_parts(&store).await, left);
            }
        });
    }

    #[test]
    fn the_size_of_a_queue_follows_its_messages() {
        run(|| async {
            let store = memory_store_with(QueueConfig::new(name("q"))).await;
            let small = || NewMessage {
                body: vec![1; 1000],
                ..NewMessage::default()
            };
            let main = SubQueue::Main;
            let size = |expected: usize| {
                let store = store.clone();
                async move {
                    let read = store.store.read(|tx| {
                        tx.query_row(
                            "SELECT e.bytes, (SELECT COALESCE(SUM(LENGTH(body) + large_body_size), 0)
                                              FROM messages)
                             FROM entity_sizes e",
                            [],
                            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                        )
                    });
                    let (kept, counted) = read.await.expect("store").expect("size");
                    let expected = i64::try_from(expected).expect("fits");
                    assert_eq!((kept, counted), (expected, expected));
                }
            };
            store
                .enqueue(name("q"), vec![small(), large(1), small()])
                .await
                .expect("send");
            size(LARGE + 2000).await;
            let locked = store
                .receive(name("q"), main, ReceiveMode::PeekLock, 2)
                .await
                .expect("receive");
            size(LARGE + 2000).await;
            for message in locked {
                let token = message.lock_token.expect("lock");
                store
                    .complete(name("q"), main, token)
                    .await
                    .expect("complete");
            }
            size(1000).await;
            store
                .receive(name("q"), main, ReceiveMode::ReceiveAndDelete, 1)
                .await
                .expect("receive");
            size(0).await;
        });
    }

    /// Sends a large message and receives it, but holds back the clean-up after the send.
    async fn send_with_late_clean_up(store: &BrokerStore) -> StoredBodies {
        let mut first = vec![large(1)];
        let mut late = StoredBodies::new(store);
        late.add(&mut first).await.expect("body");
        store.enqueue_stored(name("q"), first).await.expect("send");
        store
            .receive(name("q"), SubQueue::Main, ReceiveMode::ReceiveAndDelete, 1)
            .await
            .expect("receive");
        late
    }

    async fn only_message(store: &BrokerStore) -> Vec<u8> {
        let mut received = store
            .receive(name("q"), SubQueue::Main, ReceiveMode::ReceiveAndDelete, 9)
            .await
            .expect("receive");
        assert_eq!(received.len(), 1);
        received.remove(0).body
    }

    #[test]
    fn a_late_clean_up_spares_the_next_body() {
        run(|| async {
            let store = memory_store_with(QueueConfig::new(name("q"))).await;
            // While the next message is being stored.
            let late = send_with_late_clean_up(&store).await;
            let mut second = vec![large(2)];
            let mut bodies = StoredBodies::new(&store);
            bodies.add(&mut second).await.expect("body");
            late.finish().await;
            store.enqueue_stored(name("q"), second).await.expect("send");
            assert!(only_message(&store).await == large(2).body);

            // After the next message was stored.
            let late = send_with_late_clean_up(&store).await;
            store
                .enqueue(name("q"), vec![large(3)])
                .await
                .expect("send");
            late.finish().await;
            assert!(only_message(&store).await == large(3).body);
        });
    }

    #[test]
    fn a_slow_peek_never_returns_the_body_of_another_message() {
        run(|| async {
            let store = memory_store_with(QueueConfig::new(name("q"))).await;
            store
                .enqueue(name("q"), vec![large(1)])
                .await
                .expect("send");
            let start = SequenceNumber(0);
            let taken = store
                .peek_rows(name("q"), SubQueue::Main, start, 1, usize::MAX)
                .await
                .expect("peek");
            only_message(&store).await;
            store
                .enqueue(name("q"), vec![large(2)])
                .await
                .expect("send");
            assert!(store.read_bodies(&name("q"), taken).await.is_empty());
        });
    }

    #[test]
    fn a_large_message_that_fails_takes_no_others_with_it() {
        run(|| async {
            let store = memory_store_with(QueueConfig::new(name("q"))).await;
            let small = |text: &str| NewMessage {
                body: text.into(),
                ..NewMessage::default()
            };
            store
                .enqueue(name("q"), vec![small("a"), large(1), small("b"), large(2)])
                .await
                .expect("send");
            // The first large body can't be read, and a part of the second is missing.
            store
                .store
                .write(|tx| {
                    tx.execute("UPDATE large_bodies SET data = 'text' WHERE id = 1", [])?;
                    tx.execute("DELETE FROM large_bodies WHERE id = 2 AND part = 1", [])
                })
                .await
                .expect("store")
                .expect("damage");
            let received = store
                .receive(name("q"), SubQueue::Main, ReceiveMode::ReceiveAndDelete, 9)
                .await
                .expect("receive");
            let bodies: Vec<_> = received.into_iter().map(|message| message.body).collect();
            assert_eq!(bodies, [b"a", b"b"]);
        });
    }

    #[test]
    fn a_failed_send_leaves_no_body_behind() {
        run(|| async {
            let mut small_queue = QueueConfig::new(name("q"));
            small_queue.max_size_mb = 4;
            let store = memory_store_with(small_queue).await;
            store
                .enqueue(name("missing"), vec![large(1)])
                .await
                .expect_err("no such queue");
            assert_eq!(stored_parts(&store).await, 0);
            store
                .enqueue(name("q"), vec![large(1)])
                .await
                .expect("send");
            // Large bodies count towards the size of the queue.
            let full = store.enqueue(name("q"), vec![large(2)]).await;
            assert!(matches!(full, Err(ServiceBusError::QuotaExceeded(_))));
            assert_eq!(stored_parts(&store).await, 3);
        });
    }

    #[test]
    fn a_dead_lettered_message_keeps_its_large_body_when_forwarded() {
        run(|| async {
            let mut source = QueueConfig::new(name("q"));
            source.forward_dead_lettered_messages_to = Some(name("failed"));
            let store = memory_store_with(source).await;
            let failed = QueueConfig::new(name("failed"));
            store.ensure_queue(failed).await.expect("queue");
            store
                .enqueue(name("q"), vec![large(4)])
                .await
                .expect("send");
            let main = SubQueue::Main;
            let locked = store
                .receive(name("q"), main, ReceiveMode::PeekLock, 1)
                .await
                .expect("receive");
            let token = locked[0].lock_token.expect("lock");
            store
                .dead_letter(name("q"), main, token, "reason".into(), "text".into())
                .await
                .expect("dead-letter");
            let moved = store
                .receive(name("failed"), main, ReceiveMode::ReceiveAndDelete, 1)
                .await
                .expect("receive");
            assert!(moved[0].body == large(4).body);
            assert_eq!(stored_parts(&store).await, 0);
        });
    }

    /// Version 6 is what Azbus 0.1.0 to 0.1.5 wrote. Those kept large bodies in `messages`.
    #[test]
    fn messages_from_before_large_bodies_stay_usable() {
        run(|| async {
            let folder = tempfile::tempdir().expect("folder");
            let layout = || {
                Location::Disk(DiskLayout {
                    directory: folder.path().to_owned(),
                    database: "azbus.sqlite3".to_owned(),
                    lock: "azbus.lock".to_owned(),
                })
            };
            let version_6 = Schema {
                migrations: &BROKER_SCHEMA.migrations[..6],
                ..BROKER_SCHEMA
            };
            let options = StoreOptions::default();
            let old = Store::open_with(layout(), version_6, options, exec::spawner())
                .await
                .expect("old store");
            old.write(|tx| {
                tx.execute(
                    "INSERT INTO queues (name, lock_duration_ms, max_delivery_count,
                        default_ttl_ms, next_sequence_number, created_at_ms)
                     VALUES ('q', 60000, 10, 1000000000000, 3, 1)",
                    [],
                )?;
                for (sequence_number, body) in [(1, large(7).body), (2, b"small".to_vec())] {
                    tx.execute(
                        "INSERT INTO messages (entity_path, sub_queue, sequence_number, state,
                            enqueued_at_ms, expires_at_ms, body)
                         VALUES ('q', 'main', ?1, 'active', 1, 9000000000000, ?2)",
                        params![sequence_number, body],
                    )?;
                }
                Ok::<_, rusqlite::Error>(())
            })
            .await
            .expect("store")
            .expect("old messages");
            old.close().await.expect("close");

            let store = open(layout()).await;
            assert_eq!(kept_size(&store).await, LARGE + 5);
            store
                .enqueue(name("q"), vec![large(8)])
                .await
                .expect("send");
            for expected in [large(7).body, b"small".to_vec(), large(8).body] {
                let received = store
                    .receive(name("q"), SubQueue::Main, ReceiveMode::PeekLock, 1)
                    .await
                    .expect("receive");
                assert!(received[0].body == expected);
                let token = received[0].lock_token.expect("lock");
                store
                    .complete(name("q"), SubQueue::Main, token)
                    .await
                    .expect("complete");
            }
            assert_eq!(kept_size(&store).await, 0);
            assert_eq!(stored_parts(&store).await, 0);
        });
    }

    async fn kept_size(store: &BrokerStore) -> usize {
        let bytes: i64 = store
            .store
            .read(|tx| tx.query_row("SELECT bytes FROM entity_sizes", [], |row| row.get(0)))
            .await
            .expect("store")
            .expect("size");
        usize::try_from(bytes).expect("fits")
    }

    #[test]
    fn opening_the_store_deletes_what_an_interrupted_send_left() {
        run(|| async {
            let folder = tempfile::tempdir().expect("folder");
            let layout = || {
                Location::Disk(DiskLayout {
                    directory: folder.path().to_owned(),
                    database: "azbus.sqlite3".to_owned(),
                    lock: "azbus.lock".to_owned(),
                })
            };
            let store = open(layout()).await;
            store
                .ensure_queue(QueueConfig::new(name("q")))
                .await
                .expect("queue");
            store
                .enqueue(name("q"), vec![large(5)])
                .await
                .expect("send");
            // The process stops before the message itself is stored.
            let mut bodies = StoredBodies::new(&store);
            bodies.add(&mut [large(6)]).await.expect("body");
            std::mem::forget(bodies);
            assert_eq!(stored_parts(&store).await, 6);
            store.store.close().await.expect("close");

            let store = open(layout()).await;
            assert_eq!(stored_parts(&store).await, 3);
            let received = store
                .receive(name("q"), SubQueue::Main, ReceiveMode::ReceiveAndDelete, 1)
                .await
                .expect("receive");
            assert!(received[0].body == large(5).body);
        });
    }
}
