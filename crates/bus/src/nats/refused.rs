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
//! **A refused publish** is counted the same way, on the connection it was
//! said on ([`Refused::published`]; the review of PR 254's merge, F3): a
//! member that may not ask a topic at this server is told apart from one
//! whose writer is slow, by a count it already has and no round trip. A
//! server says it each time the publish is made, so the count of one
//! subject rises with every ask refused; our own line is said once a
//! subject and connection.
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
//!   is next made (not verified at a broker). A subscription the process
//!   asks for again on that connection is judged by what is said of it,
//!   not of the one before (the third review of C1 part 3, F11).

use std::collections::HashMap;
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
    /// The publishes refused on it: the subject each named, or none, and
    /// how many times it was said.
    publishes: HashMap<Option<String>, u64>,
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
                ..Counted::default()
            };
        }
        counted.subjects.push(subject);
    }

    /// A server refused a publish to `subject`, where it named one: counted
    /// on the connection now. Whether it is the first of that subject said
    /// on this connection, which is when our own line says it.
    // INTERIM(v33): a refusal the client library drops from its queue of 128 events is not counted, so a writer whose `read-changes` refusal was dropped keeps its Lease refused; not reached while a writer serves each topic's `any` form only (about 77 requests at the most); ends before owner forms are served, by asking the broker of that one subscription or reading a full queue as no verdict
    pub(super) fn published(&self, subject: Option<String>) -> bool {
        let now = self.connection();
        let mut counted = self.counted();
        if counted.connection != now {
            *counted = Counted {
                connection: now,
                ..Counted::default()
            };
        }
        let said = counted.publishes.entry(subject).or_default();
        *said += 1;
        *said == 1
    }

    /// What is counted on the connection now of `subject`: the refusals of
    /// its subscription, as [`Self::judged`] finds them, and of a publish to
    /// it -- to the subject itself, or to a request row's as it is asked,
    /// with the sender and the owner after it (M5 4.1) -- each naming it or
    /// naming none.
    pub(super) fn now(&self, subject: &str) -> crate::backend::Refusals {
        let connection = self.connection();
        let subscriptions = self.of_on(connection, Some(subject));
        let counted = self.counted();
        let publishes = if counted.connection != connection {
            0
        } else {
            counted
                .publishes
                .iter()
                .filter(|(said, _)| said.as_deref().is_none_or(|said| asks(said, subject)))
                .map(|(_, times)| times)
                .sum()
        };
        crate::backend::Refusals {
            connection,
            subscriptions,
            publishes,
            lost: false,
        }
    }

    /// The library said the connection was lost, or made: whatever was
    /// counted was said before it.
    pub(super) fn renewed(&self) {
        *self.counted() = Counted {
            connection: self.connection(),
            ..Counted::default()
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
                (Some(subject), Some(said)) => names(said, subject),
                _ => true,
            })
            .count() as u64
    }

    /// What was asked on `connection`, judged: to be asked again where the
    /// connection was made again while it was asked; refused where a server
    /// refused any on it -- or, with `subject` given, its subscription to
    /// that subject.
    pub(super) fn judged(&self, connection: u64, subject: Option<&str>) -> Result<(), Judged> {
        if self.connection() != connection {
            return Err(Judged::Again(
                "its connection to the broker was made again while it was asked".into(),
            ));
        }
        match (self.of_on(connection, subject), subject) {
            (0, _) => Ok(()),
            (_, Some(subject)) => Err(Judged::Refused(format!(
                "the broker refused its subscription to {subject} on this connection; it is \
                 heard once the broker holds it"
            ))),
            (refused, None) => Err(Judged::Refused(format!(
                "the broker refused {refused} of its subscriptions on this connection; it \
                 serves once the broker holds them"
            ))),
        }
    }

    /// A subscription to `subject` asked for again on this connection: what
    /// a server said of the one before it is not held against it (the third
    /// review of C1 part 3, F11). A refusal of the new one is counted as it
    /// is said. One that names no subject is kept: it is held against every
    /// subscription. Refusals are kept by subject, not by subscription: a
    /// second subscription to the same subject, still refused, would read as
    /// held once the subject is asked for again. No path holds two
    /// subscriptions to one subject on a connection (the fourth review, G6).
    pub(super) fn subscribed_again(&self, subject: &str) {
        self.counted()
            .subjects
            .retain(|said| said.as_deref() != Some(subject));
    }

    fn counted(&self) -> std::sync::MutexGuard<'_, Counted> {
        self.counted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Whether `said`, the subject a refusal names, is a subscription of
/// `topic`: its own subject, or a request row's as it is served, with the
/// sender and the owner after the topic (M5 4.1;
/// [`crate::routing::served_subject`]), whichever owner.
fn names(said: &str, topic: &str) -> bool {
    said.strip_prefix(topic)
        .is_some_and(|tail| tail.is_empty() || tail.starts_with(".*."))
}

/// Whether `said`, the subject a refusal of a publish names, is a publish
/// to `topic`: its own subject, or a request row's as it is asked, with the
/// sender and the owner after the topic (M5 4.1;
/// [`crate::routing::request_subject`]), whoever asked and of whichever
/// owner.
fn asks(said: &str, topic: &str) -> bool {
    said.strip_prefix(topic)
        .is_some_and(|tail| tail.is_empty() || tail.starts_with('.'))
}

/// A judgment of what was asked that is not a yes.
pub(super) enum Judged {
    /// It cannot be told now: asked again, it may be.
    Again(String),
    /// A server refused it.
    Refused(String),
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

/// Whether the broker's server refused a publish, by what it said: its
/// `-ERR 'Permissions Violation for Publish to ...'`.
pub(super) fn refused_a_publish(error: &async_nats::ServerError) -> bool {
    let said = error.to_string().to_lowercase();
    said.contains("permissions violation") && said.contains("for publish")
}

/// The subject a server's refusal of a publish names: its `-ERR
/// 'Permissions Violation for Publish to "<subject>"'`.
pub(super) fn publish_refused(said: &str) -> Option<String> {
    let at = said.to_lowercase().find("publish to \"")? + "publish to \"".len();
    let rest = said.get(at..)?;
    Some(rest[..rest.find('"')?].to_string())
}

impl Refused {
    /// What the client's events say of `event`, counted: a subscription or
    /// a publish a server refused, on the connection now; the connection
    /// lost or made, whatever was counted before it let go.
    pub(super) fn heard(&self, event: &async_nats::Event) {
        match event {
            async_nats::Event::ServerError(error) if refused_a_subscription(error) => {
                self.said(subject_refused(&error.to_string()));
                tracing::error!(%error, "the broker refused a subscription");
            }
            async_nats::Event::ServerError(error) if refused_a_publish(error) => {
                let subject = publish_refused(&error.to_string());
                if self.published(subject.clone()) {
                    tracing::error!(
                        subject = subject.as_deref().unwrap_or(""),
                        connection = self.connection(),
                        "the broker refused a publish: said once for this subject on this \
                         connection, and counted each time"
                    );
                }
            }
            async_nats::Event::Connected | async_nats::Event::Disconnected => self.renewed(),
            _ => {}
        }
    }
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

    /// The third review of C1 part 3, F11: a subscription made again on
    /// the same connection is judged by what is said of it, not of the
    /// one before.
    #[test]
    fn a_subscription_made_again_is_not_held_to_the_refusal_before_it() {
        let (refused, _) = watched();
        let now = refused.connection();
        refused.said(Some("platform.config.event.changed".into()));
        refused.said(Some("platform.a.event.b".into()));
        refused.subscribed_again("platform.config.event.changed");
        assert!(refused
            .judged(now, Some("platform.config.event.changed"))
            .is_ok());
        assert!(
            refused.judged(now, Some("platform.a.event.b")).is_err(),
            "another's refusal is kept"
        );
        // Refused again, it is said again.
        refused.said(Some("platform.config.event.changed".into()));
        assert!(refused
            .judged(now, Some("platform.config.event.changed"))
            .is_err());
    }

    /// A request row is served on its topic's tail (M5 4.1), which is what
    /// the server's refusal names: judged by its topic it is refused,
    /// whichever owner it was served to, and one owner's subscription made
    /// again clears that owner's refusal alone.
    #[test]
    fn a_served_topics_refusal_is_found_by_its_topic() {
        let (refused, _) = watched();
        let now = refused.connection();
        let topic = "platform.book.internal.raise-shard";
        let on = |owner: &str| crate::routing::served_subject(topic, owner);
        assert_ne!(on("g1"), topic, "served on its tail");
        for owner in ["g1", "g2"] {
            refused.said(subject_refused(&format!(
                "Permissions Violation for Subscription to \"{}\" using queue \"book\"",
                on(owner)
            )));
        }
        assert!(refused.judged(now, Some(topic)).is_err());
        let longer = format!("{topic}-more");
        assert!(refused.judged(now, Some(&longer)).is_ok());
        refused.subscribed_again(&on("g1"));
        assert!(refused.judged(now, Some(topic)).is_err(), "g2's is kept");
        refused.subscribed_again(&on("g2"));
        assert!(refused.judged(now, Some(topic)).is_ok());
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

    fn server_said(said: &str) -> async_nats::Event {
        async_nats::Event::ServerError(async_nats::ServerError::Other(said.to_string()))
    }

    /// The review of PR 254's merge, F3: a publish the server refused is
    /// counted on the connection it was said on, of the topic asked, each
    /// time it is said; a connection made again begins the count again.
    #[test]
    fn a_refused_publish_is_counted_on_its_connection_and_a_reconnect_begins_again() {
        let (refused, statistics) = watched();
        let topic = "platform.book.internal.read-changes";
        let said = format!(
            "Permissions Violation for Publish to \"{}\"",
            crate::routing::request_subject(topic, "bor", "any").expect("a request subject")
        );
        assert_eq!(refused.now(topic).publishes, 0);
        refused.heard(&server_said(&said));
        refused.heard(&server_said(&said));
        let now = refused.now(topic);
        assert_eq!(
            (now.connection, now.publishes, now.subscriptions),
            (1, 2, 0)
        );
        assert_eq!(
            refused
                .now("platform.book.internal.read-changes-more")
                .publishes,
            0,
            "another topic's is not this one's"
        );
        assert_eq!(
            refused.now("platform.lake.internal.read-changes").publishes,
            0
        );
        // A refused publish is no refused subscription: the member's
        // subscriptions are judged held as before.
        assert!(refused.judged(1, None).is_ok());
        // The connection made again, its events lost or read: none counted.
        statistics.connects.fetch_add(1, Ordering::Relaxed);
        let now = refused.now(topic);
        assert_eq!((now.connection, now.publishes), (2, 0));
        refused.heard(&server_said(&said));
        refused.heard(&async_nats::Event::Disconnected);
        assert_eq!(refused.now(topic).publishes, 0, "lost: let go");
    }

    /// Our own line is said once a subject and connection, however often
    /// the server says it: a standby asks every second.
    #[test]
    fn a_refused_publish_is_said_once_for_its_subject_on_a_connection() {
        let (refused, statistics) = watched();
        let subject = || Some("platform.book.internal.read-changes.bor.any".to_string());
        assert!(refused.published(subject()), "the first is said");
        assert!(
            !refused.published(subject()),
            "the second is counted, not said"
        );
        assert!(refused.published(Some("platform.lake.internal.read-changes.bor.any".into())));
        statistics.connects.fetch_add(1, Ordering::Relaxed);
        assert!(
            refused.published(subject()),
            "said again on the next connection"
        );
    }
}
