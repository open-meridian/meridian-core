//! The subscriptions a server of the broker refused, counted against the
//! connection each refusal was said on.
//!
//! A refusal is a server's answer under the grants that server holds. The
//! client library keeps a refused subscription as live as any other and
//! sends every live one again on each connection it makes (async-nats 0.47,
//! `handle_reconnect`), so a server holding the grants takes what another
//! refused: a member started against a broker's server of the release before
//! serves once its connection is made at one of its own, with no restart
//! (PR 247's upgrade; M5 7.2, "recovered automatically").
//!
//! So the count restarts with the connection. Which connection is the
//! library's own count of those it has made (`Statistics::connects`), read
//! wherever a refusal is counted or the count is read. The library's
//! `Connected` and `Disconnected` events restart it too, but nothing rests
//! on them alone: it hands each event over by `try_send` on a queue of 128
//! and drops what does not fit.
//!
//! Each refusal keeps the subject the server named, so one subscription
//! is judged alone: the dashboard's health says its announcements are not
//! heard where the broker refused their subscription, and not where it
//! refused another (the re-review of C1 part 3's fixes, N9). A refusal
//! that names no subject the way a server says it is held against every
//! subscription.
//!
//! What is left, stated and not closed here:
//!
//! - a refusal the library dropped from that queue is not counted (as
//!   before this: an undercount);
//! - a refusal read only after the next connection was made is counted on
//!   that one, until the `Disconnected` or `Connected` behind it in the
//!   queue is read, which restarts the count; with both of those dropped it
//!   stays until the connection after;
//! - a grant widened by a configuration reload on a connection that stays
//!   is not a new connection: the library does not send the refused
//!   subscription again, and the member is not ready until its connection
//!   is next made (not verified at a broker).

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

#[derive(Default)]
pub(super) struct Refused {
    /// The client's statistics, once there is a client: its `connects` is
    /// the connection now, by the library's count of them. None until then,
    /// read as connection 0, on which nothing is subscribed.
    statistics: OnceLock<Arc<async_nats::Statistics>>,
    /// The connection counted on, and the refusals said on it.
    counted: Mutex<Counted>,
}

/// The refusals said on one connection: the subject each named, or none
/// where it named none that could be read.
#[derive(Default)]
struct Counted {
    connection: u64,
    subjects: Vec<Option<String>>,
}

impl Refused {
    /// Read the connection from `statistics` from here on.
    pub(super) fn of(&self, statistics: Arc<async_nats::Statistics>) {
        let _ = self.statistics.set(statistics);
    }

    /// The connection now, by the library's count of those it has made.
    pub(super) fn connection(&self) -> u64 {
        self.statistics
            .get()
            .map_or(0, |statistics| statistics.connects.load(Ordering::Relaxed))
    }

    /// A server refused a subscription to `subject`, where it named one:
    /// counted on the connection now.
    pub(super) fn said(&self, subject: Option<String>) {
        let now = self.connection();
        let mut counted = self.counted();
        if counted.connection != now {
            *counted = Counted {
                connection: now,
                subjects: Vec::new(),
            };
        }
        counted.subjects.push(subject);
    }

    /// The library said the connection was lost, or made: whatever was
    /// counted was said before it.
    pub(super) fn renewed(&self) {
        *self.counted() = Counted {
            connection: self.connection(),
            subjects: Vec::new(),
        };
    }

    /// How many subscriptions were refused on `connection`: none where the
    /// count is of another.
    #[cfg(test)]
    fn on(&self, connection: u64) -> u64 {
        self.of_on(connection, None)
    }

    /// How many refusals said on `connection` are of `subject` -- each
    /// naming it, or naming none -- or, with none given, of any.
    fn of_on(&self, connection: u64, subject: Option<&str>) -> u64 {
        let counted = self.counted();
        if counted.connection != connection {
            return 0;
        }
        counted
            .subjects
            .iter()
            .filter(|said| match (subject, said) {
                (Some(subject), Some(said)) => said == subject,
                _ => true,
            })
            .count() as u64
    }

    /// What was asked on `connection`, judged: refused where the connection
    /// was made again while it was asked, or a server refused any on it --
    /// or, with `subject` given, its subscription to that subject.
    pub(super) fn judged(&self, connection: u64, subject: Option<&str>) -> Result<(), String> {
        if self.connection() != connection {
            return Err("its connection to the broker was made again while it was asked".into());
        }
        match (self.of_on(connection, subject), subject) {
            (0, _) => Ok(()),
            (_, Some(subject)) => Err(format!(
                "the broker refused its subscription to {subject} on this connection; it is \
                 heard once the broker holds it"
            )),
            (refused, None) => Err(format!(
                "the broker refused {refused} of its subscriptions on this connection; it \
                 serves once the broker holds them"
            )),
        }
    }

    fn counted(&self) -> std::sync::MutexGuard<'_, Counted> {
        self.counted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// How long a refused subscription is given to be counted, once the broker
/// has answered past it.
pub(super) const REFUSALS_COUNTED_WITHIN: Duration = Duration::from_millis(50);

/// Whether the broker's server refused a subscription, by what it said: its
/// `-ERR 'Permissions Violation for Subscription to ...'`.
pub(super) fn refused_a_subscription(error: &async_nats::ServerError) -> bool {
    let said = error.to_string().to_lowercase();
    said.contains("permissions violation") && said.contains("subscription")
}

/// The subject a server's refusal of a subscription names: its `-ERR
/// 'Permissions Violation for Subscription to "<subject>"'`, with `using
/// queue "<group>"` after it where the subscription is in a queue group.
pub(super) fn subject_refused(said: &str) -> Option<String> {
    let at = said.to_lowercase().find("subscription to \"")? + "subscription to \"".len();
    let rest = said.get(at..)?;
    Some(rest[..rest.find('"')?].to_string())
}

impl super::NatsBackend {
    /// The connections it has made, by the client library's count, and the
    /// name of the server the last was made at.
    pub fn connection(&self) -> (u64, String) {
        let made = self.client.statistics().connects.load(Ordering::Relaxed);
        (made, self.client.server_info().server_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watched() -> (Refused, Arc<async_nats::Statistics>) {
        let statistics = Arc::new(async_nats::Statistics::default());
        statistics.connects.store(1, Ordering::Relaxed);
        let refused = Refused::default();
        refused.of(Arc::clone(&statistics));
        (refused, statistics)
    }

    #[test]
    fn a_refusal_counts_on_the_connection_it_was_said_on() {
        let (refused, _) = watched();
        refused.said(None);
        refused.said(None);
        assert_eq!(refused.on(refused.connection()), 2);
    }

    /// The library drops an event its queue has no room for: a connection
    /// made with neither `Disconnected` nor `Connected` read still starts
    /// at none refused.
    #[test]
    fn a_connection_made_with_its_events_lost_starts_at_none_refused() {
        let (refused, statistics) = watched();
        refused.said(None);
        statistics.connects.fetch_add(1, Ordering::Relaxed);
        assert_eq!(refused.on(refused.connection()), 0);
        // And a refusal on the new one is its first.
        refused.said(None);
        assert_eq!(refused.on(refused.connection()), 1);
    }

    /// A refusal read late, after the next connection was made, is counted
    /// on that one only until the event behind it is read.
    #[test]
    fn a_refusal_read_after_the_next_connection_is_dropped_by_the_event_behind_it() {
        let (refused, statistics) = watched();
        statistics.connects.fetch_add(1, Ordering::Relaxed);
        refused.said(None);
        assert_eq!(refused.on(refused.connection()), 1);
        refused.renewed();
        assert_eq!(refused.on(refused.connection()), 0);
    }

    #[test]
    fn a_refusal_is_held_against_the_subject_it_names_alone() {
        let (refused, _) = watched();
        let now = refused.connection();
        refused.said(subject_refused(
            "Permissions Violation for Subscription to \"platform.a.event.b\" using queue \"q\"",
        ));
        assert!(refused.judged(now, Some("platform.a.event.b")).is_err());
        assert!(refused.judged(now, Some("platform.config.event.c")).is_ok());
        assert!(refused.judged(now, None).is_err(), "the member's, any");
        // One that names no subject is held against every one.
        refused.said(subject_refused("Permissions Violation for Subscription"));
        assert!(refused
            .judged(now, Some("platform.config.event.c"))
            .is_err());
    }

    #[test]
    fn a_connection_refused_again_is_counted_again() {
        let (refused, statistics) = watched();
        refused.said(None);
        statistics.connects.fetch_add(1, Ordering::Relaxed);
        refused.renewed();
        refused.said(None);
        assert_eq!(refused.on(refused.connection()), 1);
        assert_eq!(refused.on(1), 0, "the connection before is not counted");
    }
}
