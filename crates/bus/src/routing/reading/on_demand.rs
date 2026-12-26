//! What a request asks of the owner map before it is sent (M5 5.1, 5.4): the
//! partition that holds its account, looked up on a miss, and the map read
//! first where a refusal says to. Each waits no longer than the request's
//! own deadline, and asks once for all that want the same at once.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use meridian_clock::Deadline;
use meridian_domain::v1::ReadOwnerMapRequest;

use super::{OwnerMapReader, Unread};

/// The partition that holds an account, none where the record places it
/// nowhere; or why it was not learned, for each request that waited.
pub type LookedUp = Result<Option<String>, Arc<Unread>>;

/// One account's lookup under way: its answer once there is one, held while
/// it is asked.
type Asking = Arc<tokio::sync::Mutex<Option<LookedUp>>>;

/// The lookups under way, by (store, account): one is here only while a
/// request waits for it.
#[derive(Default)]
pub(super) struct Lookups(pub(super) Mutex<HashMap<(String, String), Asking>>);

/// A request waiting for a lookup. Dropped with its deadline or its answer,
/// and the last one takes the lookup with it.
pub(super) struct Waiting<'a> {
    lookups: &'a Lookups,
    of: (String, String),
    asking: Asking,
}

impl Lookups {
    pub(super) fn wait_for(&self, store: &str, account: &str) -> Waiting<'_> {
        let of = (store.to_string(), account.to_string());
        let mut under_way = self.0.lock().expect("lookups poisoned");
        let asking = Arc::clone(under_way.entry(of.clone()).or_default());
        Waiting {
            lookups: self,
            of,
            asking,
        }
    }
}

impl Waiting<'_> {
    /// Take this lookup out where `ended` says so, so that the next miss
    /// asks again; one begun since under the same name is left.
    fn leave(&self, ended: impl FnOnce(&Asking) -> bool) {
        let mut under_way = self.lookups.0.lock().expect("lookups poisoned");
        let mine = under_way
            .get(&self.of)
            .is_some_and(|held| Arc::ptr_eq(held, &self.asking) && ended(held));
        if mine {
            under_way.remove(&self.of);
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        // The table's own and this one's.
        self.leave(|asking| Arc::strong_count(asking) == 2);
    }
}

impl OwnerMapReader {
    /// The partition that holds `account` in `store`, asked of the conductor
    /// for a request whose deadline is `by`: once for every request that
    /// misses it meanwhile, each to its own deadline. The map holds the
    /// account in it from then on, and the partition's entry is corrected
    /// upward by token, as any other is; the answer's position is not one
    /// the map was read to, and is not kept.
    pub async fn look_up(&self, store: &str, account: &str, by: &Deadline) -> LookedUp {
        let waiting = self.lookups.wait_for(store, account);
        let answered = async {
            // Taken over by the next to wait where the one asking gave up.
            let mut answer = waiting.asking.lock().await;
            if let Some(found) = answer.as_ref() {
                return found.clone();
            }
            let found = self.holder_of(store, account).await.map_err(Arc::new);
            waiting.leave(|_| true);
            *answer = Some(found.clone());
            found
        };
        meridian_clock::within(by.left(), answered)
            .await
            .unwrap_or_else(|_| Err(Arc::new(Unread::GivenUp)))
    }

    async fn holder_of(&self, store: &str, account: &str) -> Result<Option<String>, Unread> {
        let request = ReadOwnerMapRequest {
            store: store.to_string(),
            account_id: account.to_string(),
            ..Default::default()
        };
        let held = self.map.read_position().map_or(0, |held| held.generation);
        let reply = self.ask(request, held).await?;
        let entry = reply.entries.into_iter().find(|entry| entry.store == store);
        Ok(entry.map(|entry| {
            self.map.seed(std::slice::from_ref(&entry), 0);
            self.map.seed_account(store, account, &entry.item);
            entry.item
        }))
    }

    /// Read what changed now rather than at the timer: a request's owner is
    /// served by nobody, and may be another by now. Said by many at once, it
    /// is one read.
    pub(crate) fn read_soon(&self) {
        self.wanted.notify_one();
    }

    /// Read the map before a request is sent again (5.4 rows 3 and 4), whose
    /// deadline is `by`; whether it was read. A run under way is joined
    /// rather than followed by another, though some of it may have been read
    /// before the refusal: what it missed costs the one re-send, no more.
    /// Where the request that runs it gives up, the next to wait runs it.
    pub async fn read_first(&self, by: &Deadline) -> bool {
        let ended = self.ended.load(Ordering::SeqCst);
        let read = async {
            let mut runs = self.runs.lock().await;
            if self.ended.load(Ordering::SeqCst) != ended {
                return runs.read;
            }
            self.read_in(&mut runs).await.is_ok()
        };
        meridian_clock::within(by.left(), read)
            .await
            .unwrap_or(false)
    }
}
