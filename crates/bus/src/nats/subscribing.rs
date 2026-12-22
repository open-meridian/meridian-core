//! The subscriptions being made at the broker, and those never made, each by
//! its subject, which [`Backend::subscribed`] and
//! [`Backend::subscribed_to`] answer from.
//!
//! Counted by subject so one subscription is judged alone: the dashboard's
//! health says its announcements are heard by their own subscription, not
//! by whether every other the process holds was made in time (the third
//! review of C1 part 3, F7). A judgment that cannot be made now -- a
//! subscription still being made, the connection made again while it was
//! asked, a server of the broker not holding it yet -- is answered as
//! [`BusError::Unsettled`], to be asked again, not as a refusal.
//!
//! [`Backend::subscribed`]: crate::backend::Backend::subscribed
//! [`Backend::subscribed_to`]: crate::backend::Backend::subscribed_to
//! [`BusError::Unsettled`]: crate::backend::BusError::Unsettled

use std::sync::{Arc, Mutex};

/// The subscriptions asked for and not yet made at the broker, by subject:
/// each is made on a task of its own, so `serve` and `subscribe` return
/// before the broker has them. And those whose task never ran, or whose
/// client was gone: the client library never had them, so it never sends
/// them, on this connection or the next, and a backend with any is never
/// subscribed (stage T's review, finding 5).
pub(super) struct Subscriptions {
    pending: tokio::sync::watch::Sender<Vec<String>>,
    unmade: Mutex<Vec<String>>,
}

impl Default for Subscriptions {
    fn default() -> Self {
        Self {
            pending: tokio::sync::watch::channel(Vec::new()).0,
            unmade: Mutex::default(),
        }
    }
}

impl Subscriptions {
    /// One subscription to `subject` being made.
    pub(super) fn begun(self: &Arc<Self>, subject: &str) -> Subscribing {
        self.pending
            .send_modify(|pending| pending.push(subject.to_string()));
        Subscribing {
            subscriptions: Arc::clone(self),
            subject: subject.to_string(),
            made: false,
        }
    }

    /// Until none of `subject`'s subscriptions -- or, with none given, of
    /// any -- is being made; an error where the backend is gone.
    pub(super) async fn made(
        &self,
        subject: Option<&str>,
    ) -> Result<(), tokio::sync::watch::error::RecvError> {
        let mut pending = self.pending.subscribe();
        pending
            .wait_for(|pending| Self::among(pending, subject) == 0)
            .await
            .map(|_| ())
    }

    /// How many of `subject`'s subscriptions -- or, with none given, of any
    /// -- were never made.
    pub(super) fn never_made(&self, subject: Option<&str>) -> usize {
        Self::among(&self.unmade(), subject)
    }

    /// How many of `subjects` are `subject`'s, or, with none given, all.
    fn among(subjects: &[String], subject: Option<&str>) -> usize {
        subjects
            .iter()
            .filter(|asked| subject.is_none_or(|subject| *asked == subject))
            .count()
    }

    fn unmade(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.unmade
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// One subscription being made at the broker, counted until the client
/// library has it -- or counted unmade for good, where its task was dropped
/// unrun or the client was gone. One a server refuses is not counted here:
/// the library has it, and its refusal is counted on its connection.
pub(super) struct Subscribing {
    subscriptions: Arc<Subscriptions>,
    subject: String,
    made: bool,
}

impl Subscribing {
    /// The broker took it.
    pub(super) fn made(mut self) {
        self.made = true;
    }
}

impl Drop for Subscribing {
    fn drop(&mut self) {
        // Counted unmade before it stops being pending: whoever waits for
        // none pending then reads the count.
        if !self.made {
            self.subscriptions.unmade().push(self.subject.clone());
        }
        self.subscriptions.pending.send_modify(|pending| {
            if let Some(at) = pending.iter().position(|asked| *asked == self.subject) {
                pending.swap_remove(at);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A subscription made, and one never made, each counted of its own
    /// subject alone.
    #[test]
    fn each_subscription_is_counted_by_its_subject() {
        let subscriptions = Arc::new(Subscriptions::default());
        let made = subscriptions.begun("platform.config.event.changed");
        let never = subscriptions.begun("platform.a.event.b");
        assert_eq!(
            Subscriptions::among(
                &subscriptions.pending.borrow(),
                Some("platform.config.event.changed")
            ),
            1
        );
        made.made();
        drop(never);
        let pending = subscriptions.pending.borrow().clone();
        assert!(pending.is_empty(), "{pending:?}");
        let unmade = subscriptions.unmade().clone();
        assert_eq!(
            Subscriptions::among(&unmade, Some("platform.config.event.changed")),
            0
        );
        assert_eq!(Subscriptions::among(&unmade, Some("platform.a.event.b")), 1);
        assert_eq!(Subscriptions::among(&unmade, None), 1);
    }
}
