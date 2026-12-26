//! The requests delivered to this member and not yet answered (M5 5.5): what
//! a writer letting its seat go waits for, bounded, before its fence.
//!
//! One is counted from the moment it is read off its subscription until its
//! answer is flushed to the broker, or it is found to need none. A wait is
//! for those delivered before it began, never for none at all: a topic this
//! member still serves brings more all the time.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;

pub(super) struct Unanswered {
    open: Mutex<Open>,
    /// Said again as each is answered.
    answered: watch::Sender<()>,
}

#[derive(Default)]
struct Open {
    /// How many were ever delivered: the next one's number.
    delivered: u64,
    numbers: BTreeSet<u64>,
}

/// One delivered request, unanswered until this is dropped: a handler that
/// panics, or a request that needs no answer, is waited for no longer.
pub(super) struct Delivered {
    number: u64,
    among: Arc<Unanswered>,
}

impl Default for Unanswered {
    fn default() -> Self {
        Self {
            open: Mutex::default(),
            answered: watch::channel(()).0,
        }
    }
}

impl Unanswered {
    /// A request read off its subscription now.
    pub(super) fn delivered(self: &Arc<Self>) -> Delivered {
        let mut open = self.open.lock().expect("unanswered poisoned");
        let number = open.delivered;
        open.delivered += 1;
        open.numbers.insert(number);
        Delivered {
            number,
            among: Arc::clone(self),
        }
    }

    /// Every request delivered so far, as [`Unanswered::before`] takes it.
    pub(super) fn so_far(&self) -> u64 {
        self.open.lock().expect("unanswered poisoned").delivered
    }

    /// How many of those delivered before `mark` are not answered.
    pub(super) fn before(&self, mark: u64) -> usize {
        let open = self.open.lock().expect("unanswered poisoned");
        open.numbers.range(..mark).count()
    }

    /// Until each delivered before `mark` is answered.
    pub(super) async fn all_before(&self, mark: u64) {
        let mut answered = self.answered.subscribe();
        while self.before(mark) > 0 {
            // Its sender is this one's own: never gone.
            let _ = answered.changed().await;
        }
    }
}

impl Drop for Delivered {
    fn drop(&mut self) {
        if let Ok(mut open) = self.among.open.lock() {
            open.numbers.remove(&self.number);
        }
        self.among.answered.send_replace(());
    }
}

impl super::NatsBackend {
    /// What [`crate::Backend::answered`] answers. First every subscription told to
    /// leave has ended, so what this client had received is counted; then
    /// the broker has answered past the leaving, a message of this client's
    /// own heard back, so it delivers no more to them; then what was
    /// delivered until now is answered.
    pub(super) async fn answers_given(&self, at_most: Duration) -> usize {
        let until = meridian_clock::moment() + at_most;
        let left = async {
            self.owned.all_left().await;
            let inbox = self.client.new_inbox();
            let mut back = self.client.subscribe(inbox.clone()).await.ok()?;
            self.client.publish(inbox, Vec::new().into()).await.ok()?;
            self.client.flush().await.ok()?;
            futures_util::StreamExt::next(&mut back).await.map(|_| ())
        };
        if !matches!(meridian_clock::by(until, left).await, Ok(Some(()))) {
            tracing::warn!("the broker did not say it had this member's leaving of its topics");
        }
        let mark = self.unanswered.so_far();
        let _ = meridian_clock::by(until, self.unanswered.all_before(mark)).await;
        self.unanswered.before(mark)
    }
}

#[cfg(test)]
mod unanswered_tests {
    use super::*;

    #[tokio::test]
    async fn a_wait_is_for_those_delivered_before_it_and_no_later_one() {
        let unanswered = Arc::new(Unanswered::default());
        let (first, second) = (unanswered.delivered(), unanswered.delivered());
        let mark = unanswered.so_far();
        let _later = unanswered.delivered();
        assert_eq!(unanswered.before(mark), 2);
        drop(second);
        assert_eq!(unanswered.before(mark), 1);
        let waiting = tokio::spawn({
            let unanswered = Arc::clone(&unanswered);
            async move { unanswered.all_before(mark).await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "one is still unanswered");
        drop(first);
        waiting.await.expect("waited");
        assert_eq!(unanswered.before(mark), 0);
        assert_eq!(unanswered.before(unanswered.so_far()), 1);
    }
}
