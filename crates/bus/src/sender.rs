//! The sender check (M5 3.4): one function, run by every store's bus on
//! every request the broker delivers, before the request is passed on or
//! answered.
//!
//! A credential may publish a request only on subjects whose sender segment
//! is its own name, and the broker enforces it (3.1; the grants pin it,
//! `meridian_member::broker`). So the delivered subject says who asked, and
//! nothing else does: not the envelope, not the reply subject, not a header.
//! This module reads it:
//!
//! 1. **The subject** is parsed into its topic (the first four tokens), its
//!    sender and its owner (4.1). One that does not parse, or is not the
//!    topic and owner this member serves, cannot be answered as anyone's: it
//!    is dropped and counted.
//! 3. **The reply subject** is under `_INBOX.<sender>.` (3.3): the asker's
//!    own inbox, which only its credential hears. One that is not is dropped
//!    and counted, never answered: an answer would go into another's inbox.
//! 4. **The class**: a component, by the reserved component names, or else
//!    a plugin.
//! 7. **The verified sender** (name and class) is given to the handler
//!    through one accessor, [`verified`]. A request that did not come by the
//!    broker came from this process, and is its own component's.
//!
//! Steps 2, 5 and 6 (the envelope agreeing, core-only fields, stamped
//! fields) are the stores', after this.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// The deployment's own components (`meridian_grants::broker_tables::
/// COMPONENTS`, held equal to it by a test there, since that crate depends
/// on this one), and the runtime's credential.
pub const COMPONENTS: [&str; 12] = [
    "analytics",
    "bor",
    "broker",
    "conductor",
    "dashboard",
    "first-run",
    "instrument",
    "lake",
    "launcher",
    "runtime",
    "sidecar",
    "street",
];

/// The components sharing the runtime's credential, whose client makes its
/// inboxes under `_INBOX.runtime.` (`meridian_grants::broker_tables::
/// RUNTIME_COMPONENTS`).
pub const RUNTIME_COMPONENTS: [&str; 4] = ["bor", "conductor", "lake", "street"];

/// What a request's sender is (step 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// One of the deployment's own components: a name of [`COMPONENTS`], or
    /// one of them with a number (`dashboard-1`, the dashboard's credential).
    Component,
    /// A plugin instance: any other name the broker admits.
    Plugin,
}

/// The class of the credential named `name`.
pub fn class_of(name: &str) -> Class {
    let numbered = name.rsplit_once('-').is_some_and(|(head, tail)| {
        !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit()) && COMPONENTS.contains(&head)
    });
    if COMPONENTS.contains(&name) || numbered {
        Class::Component
    } else {
        Class::Plugin
    }
}

/// The credential that published a request, as its subject says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sender {
    pub name: String,
    pub class: Class,
}

/// Who asked the request this thread answers (step 7).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Verified {
    /// Not by the broker: this process's own component.
    #[default]
    Here,
    /// By the broker, published by this credential.
    Sender(Sender),
    /// By the broker, on a subject that carries no sender segment (a row
    /// outside the request form, M5 4.3): nobody's.
    Unnamed,
}

/// Why a delivered request is dropped before it is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Dropped {
    /// Step 1: the subject is not six tokens, its topic and owner not the
    /// ones served, or its sender segment cannot stand.
    Unparsed,
    /// Step 3: the reply subject is not under the sender's own inbox prefix.
    Reply,
}

impl Dropped {
    /// The words its count and log line carry.
    pub fn reason(self) -> &'static str {
        match self {
            Dropped::Unparsed => "subject",
            Dropped::Reply => "reply-subject",
        }
    }
}

/// Steps 1, 3 and 4 for a request delivered on `delivered`, with `reply` its
/// reply subject, to a member serving `topic` for the owner value `owner`.
///
/// `bound` is whether this member's own connection names a credential: a
/// development broker with no authorization binds no sender, and every
/// client there makes its inboxes under a random token, so step 3 has
/// nothing to read.
pub fn check(
    delivered: &str,
    topic: &str,
    owner: &str,
    reply: &str,
    bound: bool,
) -> Result<Verified, Dropped> {
    if !crate::routing::takes_tail(topic) {
        // INTERIM(v32): a row that carries no sender segment (analytics' standing relay, `platform.analytics.internal.standing.*`) is answered as nobody's with its reply subject unread, step 3 not applied to it, until B3 part 2 holds its reply subject to the inboxes of the credentials its row grants, from 32.0's generated tables (M5 3.6, row 4)
        return Ok(Verified::Unnamed);
    }
    let tokens: Vec<&str> = delivered.split('.').collect();
    let [head @ .., sender, owned] = tokens.as_slice() else {
        return Err(Dropped::Unparsed);
    };
    if head.len() != 4
        || head.join(".") != topic
        || *owned != owner
        || !crate::routing::is_sender(sender)
    {
        return Err(Dropped::Unparsed);
    }
    if bound && !answered_to_its_own(sender, reply) && !handed_on(topic) {
        return Err(Dropped::Reply);
    }
    Ok(Verified::Sender(Sender {
        name: sender.to_string(),
        class: class_of(sender),
    }))
}

/// [`check`] as a member's subscription runs it: who asked, or none where
/// the request is dropped, which is counted ([`count`]) by `clock`, the
/// bus's, where the bus gave its backend one.
pub fn admit(
    delivered: &str,
    topic: &str,
    owner: &str,
    reply: &str,
    bound: bool,
    clock: Option<&std::sync::Arc<dyn meridian_clock::Clock>>,
) -> Option<Verified> {
    check(delivered, topic, owner, reply, bound)
        .map_err(|why| count(why, delivered, topic, clock.map(|clock| clock.now_ns())))
        .ok()
}

fn answered_to_its_own(sender: &str, reply: &str) -> bool {
    if crate::inbox::owner(reply) == Some(sender) {
        return true;
    }
    // INTERIM(v32): the four components sharing the runtime's credential ask on its inboxes, `_INBOX.runtime.`, so a reply subject under that prefix is accepted for any of their four sender segments, and the check does not tell them apart, until B3 part 3 gives each its own credential (M5 3.2)
    RUNTIME_COMPONENTS.contains(&sender) && crate::inbox::owner(reply) == Some("runtime")
}

/// Whether `topic` is a row a store's member hands a request on by, to its
/// owner, keeping its first asker's reply subject (`nats.rs`'s pass).
fn handed_on(topic: &str) -> bool {
    // INTERIM(v32): a request a store's member hands on to its owner keeps its first asker's reply subject, so on the three hand-on rows (granted to the stores' own components alone) step 3 is not applied; and the owner's handler is given the forwarding store as the verified sender, not the plugin that first asked, whose name its envelope still carries, so steps 2, 5 and 6 cannot be checked there; until B2 part 4 deletes the hand-on, before B3 part 2 places them (M5 3.4 step 7, 3.6, section 9)
    matches!(
        topic.split('.').collect::<Vec<_>>().as_slice(),
        [
            "platform",
            _,
            "internal",
            "record" | "command" | "read-from-writer"
        ]
    )
}

static DROPPED_SUBJECT: AtomicU64 = AtomicU64::new(0);
static DROPPED_REPLY: AtomicU64 = AtomicU64::new(0);

/// How many delivered requests this process has dropped for `why`.
pub fn dropped(why: Dropped) -> u64 {
    match why {
        Dropped::Unparsed => DROPPED_SUBJECT.load(Ordering::Relaxed),
        Dropped::Reply => DROPPED_REPLY.load(Ordering::Relaxed),
    }
}

/// The most (sender, reason) pairs whose drops are counted apart; past it,
/// a sender's drops are logged as nobody's, so the table stays bounded.
const SENDERS_KEPT: usize = 1024;

/// How long after a (sender, reason) pair's line is logged its next drop
/// may be logged, by the bus's clock: a minute (3.4).
const LOGGED_EVERY_NS: i64 = 60_000_000_000;

/// A (sender, reason) pair's drops.
struct Drops {
    /// How many.
    count: u64,
    /// When its last line was logged, by the bus's clock; none before the
    /// first.
    logged: Option<i64>,
}

/// Each (sender, reason) pair's drops.
static BY_SENDER: Mutex<Option<HashMap<(String, Dropped), Drops>>> = Mutex::new(None);

/// How many requests from `sender` this process has dropped for `why`;
/// past the pairs kept apart, a sender's drops are counted as nobody's
/// (`""`).
pub fn dropped_from(sender: &str, why: Dropped) -> u64 {
    BY_SENDER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .and_then(|counts| counts.get(&(sender.to_string(), why)))
        .map_or(0, |drops| drops.count)
}

/// Whether a pair's drop at `now` is logged, its last line logged at
/// `last`: its first, then one a minute has passed since the last, so a
/// sender that keeps forging is still seen, its count growing, and the log
/// is not flooded. A bus given no clock logs a pair's first drop alone.
fn logged_now(last: Option<i64>, now: Option<i64>) -> bool {
    match (last, now) {
        (None, _) => true,
        (Some(last), Some(now)) => now.saturating_sub(last) >= LOGGED_EVERY_NS,
        (Some(_), None) => false,
    }
}

/// Count a request dropped for `why`, at `now_ns` by the bus's clock (none
/// where the bus gave its backend none): by its reason and its sender, in
/// the process's telemetry too, and logged per sender and reason at most
/// once a minute. A security event, never silent, and never a flood (3.4).
/// Whether it was logged.
pub fn count(why: Dropped, delivered: &str, topic: &str, now_ns: Option<i64>) -> bool {
    match why {
        Dropped::Unparsed => DROPPED_SUBJECT.fetch_add(1, Ordering::Relaxed),
        Dropped::Reply => DROPPED_REPLY.fetch_add(1, Ordering::Relaxed),
    };
    // The sender as the subject names it, where it has one in its place;
    // never anything else the request says.
    let named = delivered
        .split('.')
        .nth(4)
        .filter(|segment| crate::routing::is_sender(segment))
        .unwrap_or("");
    let (n, logged) = {
        let mut held = BY_SENDER
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let counts = held.get_or_insert_with(HashMap::new);
        let mut key = (named.to_string(), why);
        if !counts.contains_key(&key) && counts.len() >= SENDERS_KEPT {
            key.0.clear();
        }
        let drops = counts.entry(key).or_insert(Drops {
            count: 0,
            logged: None,
        });
        drops.count += 1;
        let logged = logged_now(drops.logged, now_ns);
        if logged {
            drops.logged = Some(now_ns.unwrap_or_default());
        }
        (drops.count, logged)
    };
    if let Some(telemetry) = meridian_telemetry::installed() {
        export(telemetry, why, named);
    }
    if logged {
        tracing::warn!(
            topic,
            sender = named,
            reason = why.reason(),
            dropped_from_sender = n,
            dropped = dropped(why),
            "a request was dropped by the sender check before it was answered (M5 3.4)"
        );
    }
    logged
}

/// A drop in the process's telemetry, as a refusal by its reason, and by
/// its sender where that is a plugin (`meridian.plugin.instance`); a
/// component's, by its reason alone.
fn export(telemetry: &meridian_telemetry::Telemetry, why: Dropped, named: &str) {
    let reason = (meridian_telemetry::REASON, why.reason());
    let _ = if !named.is_empty() && class_of(named) == Class::Plugin {
        telemetry.record(
            meridian_telemetry::Measure::RequestRefused,
            &[reason, (meridian_telemetry::PLUGIN_INSTANCE, named)],
        )
    } else {
        telemetry.record(meridian_telemetry::Measure::RequestRefused, &[reason])
    };
}

thread_local! {
    /// Who asked the request being answered on this thread.
    static VERIFIED: RefCell<Verified> = const { RefCell::new(Verified::Here) };
}

/// Run `answer` with `asked` as the request's verified sender, given back as
/// it was when the answer ends, by a panic too.
pub fn within<R>(asked: Verified, answer: impl FnOnce() -> R) -> R {
    let _before = Restore(Some(VERIFIED.with(|held| held.replace(asked))));
    answer()
}

/// Gives the thread back the sender it held before an answer.
struct Restore(Option<Verified>);

impl Drop for Restore {
    fn drop(&mut self) {
        let before = self.0.take().unwrap_or_default();
        // As the thread ends, its own is already gone: nothing to give back.
        let _ = VERIFIED.try_with(|held| *held.borrow_mut() = before);
    }
}

/// Who asked the request this thread answers (step 7): the one accessor a
/// handler reads its sender by.
pub fn verified() -> Verified {
    VERIFIED.with(|held| held.borrow().clone())
}

/// Whether the request this thread answers was published by `claimed`'s
/// own credential: one that came by the broker, under that sender segment;
/// or one from this process. A claim of nobody, or of anybody on a subject
/// that names no sender, is not.
pub fn sent_by(claimed: &str) -> bool {
    match verified() {
        Verified::Here => true,
        Verified::Sender(sender) => !claimed.is_empty() && sender.name == claimed,
        Verified::Unnamed => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TAKE: &str = "platform.lake.command.take-shard";

    fn sent(sender: &str, owner: &str) -> String {
        format!("{TAKE}.{sender}.{owner}")
    }

    /// Steps 1 and 4: the sender and its class are read from the delivered
    /// subject, whatever else the request says.
    #[test]
    fn the_sender_is_read_from_the_subject_with_its_class() {
        let plugin = check(
            &sent("custody-test-1", "any"),
            TAKE,
            "any",
            "_INBOX.custody-test-1.x",
            true,
        );
        assert_eq!(
            plugin,
            Ok(Verified::Sender(Sender {
                name: "custody-test-1".into(),
                class: Class::Plugin
            }))
        );
        let component = check(
            &sent("instrument", "g0"),
            TAKE,
            "g0",
            "_INBOX.instrument.y.1",
            true,
        );
        assert_eq!(
            component,
            Ok(Verified::Sender(Sender {
                name: "instrument".into(),
                class: Class::Component
            }))
        );
        assert_eq!(class_of("dashboard-1"), Class::Component);
        assert_eq!(class_of("launcher-1"), Class::Component);
        assert_eq!(class_of("custody-test-1"), Class::Plugin);
        assert_eq!(class_of("lake-a"), Class::Plugin);
    }

    /// Step 1: a subject that does not parse as the one served is nobody's.
    #[test]
    fn a_subject_not_served_here_is_dropped() {
        let reply = "_INBOX.custody-test-1.x";
        for delivered in [
            TAKE.to_string(),
            format!("{TAKE}.custody-test-1"),
            format!("{TAKE}.custody-test-1.any.more"),
            sent("custody-test-1", "g1"),
            "platform.lake.command.record-prices.custody-test-1.any".to_string(),
            sent("", "any"),
        ] {
            assert_eq!(
                check(&delivered, TAKE, "any", reply, true),
                Err(Dropped::Unparsed),
                "{delivered}"
            );
        }
    }

    /// Step 3 (T17): a reply subject outside the sender's own inbox prefix is
    /// refused: custody-test-1 cannot have its answer, or its take, read as
    /// custody-test-2's.
    #[test]
    fn a_reply_outside_the_senders_prefix_is_dropped() {
        for reply in [
            "_INBOX.custody-test-2.x",
            "_INBOX.custody-test-1",
            "_INBOX.Q8w3xXo7Lw2kT5bJ9vRmYc.7",
            "platform.lake.command.take-shard",
            "_INBOX.runtime.x",
        ] {
            assert_eq!(
                check(&sent("custody-test-1", "any"), TAKE, "any", reply, true),
                Err(Dropped::Reply),
                "{reply}"
            );
        }
        // A development broker binds no sender: nothing to read.
        assert!(check(
            &sent("anonymous", "any"),
            TAKE,
            "any",
            "_INBOX.Q8w3xXo7Lw2kT5bJ9vRmYc.7",
            false
        )
        .is_ok());
    }

    /// Step 3 under the runtime's shared credential, until part 3: its four
    /// components ask on its inboxes, and no other sender may.
    #[test]
    fn the_runtimes_components_are_answered_on_its_inboxes() {
        for component in RUNTIME_COMPONENTS {
            assert!(check(
                &sent(component, "any"),
                TAKE,
                "any",
                "_INBOX.runtime.a.1",
                true
            )
            .is_ok());
        }
        assert_eq!(
            check(
                &sent("instrument", "any"),
                TAKE,
                "any",
                "_INBOX.runtime.a.1",
                true
            ),
            Err(Dropped::Reply)
        );
    }

    /// The hand-on's pass keeps its first asker's reply subject, on the
    /// stores' own internal rows alone, until B2 part 4.
    #[test]
    fn a_request_handed_on_keeps_its_first_askers_reply() {
        let record = "platform.lake.internal.record";
        assert!(check(
            &format!("{record}.lake.any"),
            record,
            "any",
            "_INBOX.custody-test-1.x",
            true
        )
        .is_ok());
        assert_eq!(
            check(
                &sent("lake", "any"),
                TAKE,
                "any",
                "_INBOX.custody-test-1.x",
                true
            ),
            Err(Dropped::Reply)
        );
    }

    /// A row outside the request form carries no sender: nobody's.
    #[test]
    fn a_row_with_no_sender_segment_is_unnamed() {
        let topic = "platform.analytics.internal.standing.member-1";
        assert_eq!(
            check(topic, topic, "any", "_INBOX.analytics.x", true),
            Ok(Verified::Unnamed)
        );
        assert!(!within(Verified::Unnamed, || sent_by("analytics")));
    }

    /// A store's shard raise takes the sender (4.3): the lake's, on the
    /// runtime's inbox, is verified as the lake; an inbox not its own, or
    /// the five-token form, is dropped.
    #[test]
    fn a_shard_raise_is_checked_as_its_sender_on_its_six_tokens() {
        let topic = "platform.book.internal.raise-shard";
        let asked = format!("{topic}.lake.g1");
        assert_eq!(
            check(&asked, topic, "g1", "_INBOX.runtime.x", true),
            Ok(Verified::Sender(Sender {
                name: "lake".into(),
                class: Class::Component,
            }))
        );
        assert_eq!(
            check(&asked, topic, "g1", "_INBOX.custody-test-1.x", true),
            Err(Dropped::Reply)
        );
        assert_eq!(
            check(&format!("{topic}.1"), topic, "g1", "_INBOX.runtime.x", true),
            Err(Dropped::Unparsed)
        );
    }

    /// Step 7: a handler reads its sender through the accessor, set only
    /// while it answers; this process's own requests are its component's.
    #[test]
    fn a_handler_reads_the_verified_sender_while_it_answers() {
        let asked = Verified::Sender(Sender {
            name: "custody-test-1".into(),
            class: Class::Plugin,
        });
        assert!(within(asked.clone(), || sent_by("custody-test-1")));
        assert!(!within(asked.clone(), || sent_by("custody-test-2")));
        assert!(!within(asked, || sent_by("")));
        assert!(sent_by("custody-test-1"), "this process's own");
        assert_eq!(verified(), Verified::Here);
    }

    /// An answer that panics leaves the thread's sender as it was.
    #[test]
    fn an_answer_that_panics_leaves_the_sender_as_it_was() {
        let asked = Verified::Sender(Sender {
            name: "custody-test-1".into(),
            class: Class::Plugin,
        });
        let panicked = std::panic::catch_unwind(|| within(asked, || panic!("the answer failed")));
        assert!(panicked.is_err());
        assert_eq!(verified(), Verified::Here);
    }

    /// Counted by its reason, and by its sender and reason.
    #[test]
    fn a_dropped_request_is_counted() {
        let before = dropped(Dropped::Reply);
        let from = dropped_from("count-test-1", Dropped::Reply);
        count(Dropped::Reply, &sent("count-test-1", "any"), TAKE, None);
        count(Dropped::Reply, &sent("count-test-1", "any"), TAKE, None);
        assert!(dropped(Dropped::Reply) >= before + 2);
        assert_eq!(dropped_from("count-test-1", Dropped::Reply), from + 2);
        assert_eq!(dropped_from("count-test-1", Dropped::Unparsed), 0);
    }

    /// 3.4: one log line per (sender, reason) per minute, by the bus's
    /// clock: the first drop, then none until a minute has passed.
    #[test]
    fn a_drop_is_logged_once_a_minute_per_sender_and_reason() {
        const S: i64 = 1_000_000_000;
        let forged = sent("clock-test-1", "any");
        let logged: Vec<bool> = [0, 10 * S, 61 * S]
            .into_iter()
            .map(|at| count(Dropped::Reply, &forged, TAKE, Some(at)))
            .collect();
        assert_eq!(logged, [true, false, true]);
        // Its other reason, and another sender, are lines of their own.
        assert!(count(Dropped::Unparsed, &forged, TAKE, Some(62 * S)));
        assert!(count(
            Dropped::Reply,
            &sent("clock-test-2", "any"),
            TAKE,
            Some(62 * S)
        ));
    }

    /// 3.4: a drop is counted in the process's telemetry by its reason and
    /// the plugin that sent it.
    #[test]
    fn a_drop_is_exported_by_reason_and_sender() {
        let telemetry =
            meridian_telemetry::Telemetry::start(Default::default(), "meridian-bus", "0.0.0")
                .unwrap();
        export(&telemetry, Dropped::Reply, "custody-test-1");
        export(&telemetry, Dropped::Unparsed, "lake");
        let text = telemetry.render().unwrap();
        assert!(
            text.lines()
                .any(|line| line.starts_with("meridian_request_refusals_total{")
                    && line.contains("meridian_reason=\"reply-subject\"")
                    && line.contains("meridian_plugin_instance=\"custody-test-1\"")),
            "{text}"
        );
        assert!(
            text.lines()
                .any(|line| line.starts_with("meridian_request_refusals_total{")
                    && line.contains("meridian_reason=\"subject\"")
                    && !line.contains("meridian_plugin_instance")),
            "a component's drop is counted by its reason: {text}"
        );
    }
}
