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
//! 2. **The envelope agrees**: its `publisher_instance_id` is the sender's
//!    own name -- a component's, one of the names reserved to it
//!    ([`component_of`]) -- and its `topic` the subject's first four tokens.
//!    One that does not is refused `PERMISSION_DENIED`, SENDER_MISMATCH,
//!    naming the field and never a value: final, and nothing recorded.
//! 3. **The reply subject** is under `_INBOX.<sender>.` (3.3): the asker's
//!    own inbox, which only its credential hears. One that is not is dropped
//!    and counted, never answered: an answer would go into another's inbox.
//! 4. **The class**: a component, by the reserved component names, or else
//!    a plugin.
//! 5. **The core-only fields** ([`crate::bus_tables::ENVELOPE`]) are left
//!    unset by a plugin, and by every component but the one each is believed
//!    from: a request setting one is refused `PERMISSION_DENIED`,
//!    CORE_ONLY_FIELD, naming each by its path in the envelope.
//! 7. **The verified sender** (name and class) is given to the handler
//!    through one accessor, [`verified`]. A request that did not come by the
//!    broker came from this process, and is its own component's.
//!
//! Step 6 (stamped fields), and step 5 of a request's own body, are the
//! stores', after this.
//!
//! **Never silent** (3.4's event list): every drop is counted by its reason
//! and its sender, logged at most once a minute per (sender, reason), and
//! exported to the process's telemetry. Where the sender's name is its
//! broker credential's -- this member's connection names a user, so the
//! broker pinned the segment -- its drops of the last day are kept too, by
//! the hour, and said in the member's report ([`with_refusals`]): what
//! `status` and `doctor` list by credential, and what the dashboard raises
//! one standing notice per (credential, reason) from. Those words carry
//! the credential's name, the reason's fixed word, a count and a time:
//! nothing else the request said.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// The deployment's own components, as the contract names them.
pub use crate::bus_tables::COMPONENTS;

/// The runtime's credential: no component's name, and one of the
/// deployment's own.
// INTERIM(v32): the runtime's credential, shared by four components, is classed a component by a name of its own beside the contract's, until B3 part 3 gives each its own credential (M5 3.2)
const RUNTIME: &str = "runtime";

/// The components sharing the runtime's credential, whose client makes its
/// inboxes under `_INBOX.runtime.` (`meridian_grants::broker_tables::
/// RUNTIME_COMPONENTS`).
pub const RUNTIME_COMPONENTS: [&str; 4] = ["bor", "conductor", "lake", "street"];

/// What a request's sender is (step 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// One of the deployment's own components: a name reserved to one
    /// ([`component_of`]), or the runtime's.
    Component,
    /// A plugin instance: any other name the broker admits.
    Plugin,
}

/// What tells a process the deployment's release: the name the chart puts
/// before a component's own, `<release>-<component>`.
pub const RELEASE: &str = "MERIDIAN_RELEASE";

/// This deployment's release, read once from [`RELEASE`]; none where the
/// process is told none, a development run's, and then no name is reserved
/// by one.
pub fn release() -> Option<&'static str> {
    static SAID: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    SAID.get_or_init(|| std::env::var(RELEASE).ok().filter(|said| !said.is_empty()))
        .as_deref()
}

/// The component `name` is reserved to in `release` (M5 3.4, step 2): `C`,
/// `C-<n>` or `<release>-C`, exactly. Never `*-C`: a plugin may be
/// `sample-analytics`. The chart mints a component under no other name, and
/// a plugin under none of these (`meridian-runtime.requireNames`).
pub fn component_of(name: &str, release: Option<&str>) -> Option<&'static str> {
    let component = |said: &str| COMPONENTS.into_iter().find(|c| *c == said);
    let numbered = || {
        let (head, tail) = name.rsplit_once('-')?;
        let number = !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit());
        component(head).filter(|_| number)
    };
    let released = || component(name.strip_prefix(release?)?.strip_prefix('-')?);
    component(name).or_else(numbered).or_else(released)
}

/// The class of the credential named `name`, in this deployment's release.
pub fn class_of(name: &str) -> Class {
    class_in(name, release())
}

fn class_in(name: &str, release: Option<&str>) -> Class {
    if name == RUNTIME || component_of(name, release).is_some() {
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
    /// Step 2: the envelope names another publisher than the sender. The
    /// request is refused, and counted as a dropped one is.
    Publisher,
    /// Step 2: the envelope names another topic than the subject's.
    Topic,
    /// Step 5: the envelope sets a core-only field its sender is not
    /// believed on.
    CoreOnly,
}

impl Dropped {
    /// The words its count and log line carry.
    pub fn reason(self) -> &'static str {
        match self {
            Dropped::Unparsed => "subject",
            Dropped::Reply => "reply-subject",
            Dropped::Publisher => "publisher-instance-id",
            Dropped::Topic => "topic",
            Dropped::CoreOnly => "core-only-field",
        }
    }

    /// The answer a refused request is given (steps 2 and 5), naming the
    /// envelope's `fields` and no value; none for one that is dropped
    /// unanswered.
    fn refusal(self, fields: &[&str]) -> Option<String> {
        use meridian_pb::v1::RefusalReason;
        let (reason, words) = match self {
            Dropped::Unparsed | Dropped::Reply => return None,
            Dropped::Publisher => (
                RefusalReason::SenderMismatch,
                "not the instance whose credential sent this request",
            ),
            Dropped::Topic => (
                RefusalReason::SenderMismatch,
                "not the topic this request was sent on",
            ),
            Dropped::CoreOnly => (
                RefusalReason::CoreOnlyField,
                "set by the deployment's own components, never by this request's sender",
            ),
        };
        let named: Vec<String> = fields.iter().map(|field| field.to_string()).collect();
        Some(crate::refusal_naming(
            reason as i32,
            &named,
            format!("{}: {words}", fields.join(", ")),
        ))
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
        if !topic.starts_with(STANDING) {
            return Ok(Verified::Unnamed);
        }
        // The credential that asked is the inbox's: `analytics`, or none
        // that may.
        let of = |name: &str| component_of(name, release()) == Some(ANALYTICS);
        if bound && !crate::inbox::owner(reply).is_some_and(of) {
            return Err(Dropped::Reply);
        }
        return Ok(Verified::Sender(Sender {
            name: ANALYTICS.to_string(),
            class: Class::Component,
        }));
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

/// Steps 2 and 5 for a request [`check`] let through on `topic`: whether
/// `meta` names the sender as its publisher, in this deployment's `release`,
/// and `topic` as its topic, and sets no core-only field the sender is not
/// believed on. A development broker binds no sender (`bound`), so no
/// publisher is held to one there. Else why it is refused, and the fields.
fn agrees(
    asked_by: &Verified,
    topic: &str,
    meta: Option<&crate::MessageMeta>,
    bound: bool,
    release: Option<&str>,
) -> Result<(), (Dropped, Vec<&'static str>)> {
    let Verified::Sender(sender) = asked_by else {
        return Ok(());
    };
    if handed_on(topic) {
        return Ok(());
    }
    let (publisher, said) = meta.map_or(("", ""), |meta| {
        (&meta.publisher_instance_id, meta.topic.as_str())
    });
    let component = component_of(&sender.name, release);
    let own = match component {
        Some(component) => component_of(publisher, release) == Some(component),
        None => publisher == sender.name,
    };
    if bound && !own {
        return Err((Dropped::Publisher, vec!["publisher_instance_id"]));
    }
    if said != topic {
        return Err((Dropped::Topic, vec!["topic"]));
    }
    let set = meta.map_or_else(Vec::new, |meta| core_only_set(meta, component));
    if !set.is_empty() {
        return Err((Dropped::CoreOnly, set));
    }
    Ok(())
}

/// The core-only fields `meta` sets that are not believed from `component`,
/// the sender's (none a plugin's), as the contract's table has them.
fn core_only_set(meta: &crate::MessageMeta, component: Option<&str>) -> Vec<&'static str> {
    crate::bus_tables::ENVELOPE
        .iter()
        .filter(|row| row.trust_class == CORE_ONLY)
        .filter(|row| row.believed_from.is_none() || row.believed_from != component)
        .filter(|row| is_set(meta, row.field) == Some(true))
        .map(|row| row.field)
        .collect()
}

/// The class of a field only a component sets.
const CORE_ONLY: &str = "core-only";

/// Whether `meta` sets the core-only `field`; none where this reads no such
/// field, which a test holds to be no core-only row of the table.
fn is_set(meta: &crate::MessageMeta, field: &str) -> Option<bool> {
    match field {
        "on_behalf_of_instance_id" => Some(!meta.on_behalf_of_instance_id.is_empty()),
        _ => None,
    }
}

/// What the sender check makes of a delivered request ([`admit`]).
// One a request, taken apart at once: no use boxing what its handler is given.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum Admitted {
    /// Who asked, and what: for its handler.
    Asked(Verified, crate::Envelope),
    /// Answered with this refusal, its handler never run (steps 2 and 5).
    Refused(String),
    /// Left unanswered: dropped and counted, or no envelope at all.
    Left,
}

/// The check as a member's subscription runs it, whole: steps 1, 3 and 4
/// ([`check`]) on what the broker delivered, then `payload` read, once, into
/// the envelope its handler is given, and steps 2 and 5 on it. What is dropped or
/// refused is counted ([`count`]) by `clock`, the bus's, where the bus gave
/// its backend one.
pub fn admit(
    delivered: &str,
    topic: &str,
    owner: &str,
    reply: &str,
    payload: impl prost::bytes::Buf,
    bound: bool,
    clock: Option<&std::sync::Arc<dyn meridian_clock::Clock>>,
) -> Admitted {
    admit_in(
        release(),
        delivered,
        topic,
        owner,
        reply,
        payload,
        bound,
        clock,
    )
}

#[allow(clippy::too_many_arguments)]
fn admit_in(
    release: Option<&str>,
    delivered: &str,
    topic: &str,
    owner: &str,
    reply: &str,
    payload: impl prost::bytes::Buf,
    bound: bool,
    clock: Option<&std::sync::Arc<dyn meridian_clock::Clock>>,
) -> Admitted {
    let counted = |why: Dropped, fields: &[&str]| {
        let now = clock.map(|clock| clock.now_ns());
        count(why, delivered, topic, now, bound);
        why.refusal(fields)
            .map_or(Admitted::Left, Admitted::Refused)
    };
    let asked_by = match check(delivered, topic, owner, reply, bound) {
        Ok(asked_by) => asked_by,
        Err(why) => return counted(why, &[]),
    };
    let envelope = match <crate::Envelope as prost::Message>::decode(payload) {
        Ok(envelope) => envelope,
        Err(failed) => {
            tracing::warn!(topic, %failed, "undecodable request");
            return Admitted::Left;
        }
    };
    match agrees(&asked_by, topic, envelope.meta.as_ref(), bound, release) {
        Ok(()) => Admitted::Asked(asked_by, envelope),
        Err((why, fields)) => counted(why, &fields),
    }
}

/// The rows an analytics coordinator asks another for a standing job on,
/// `standing.{member}` (M5 3.6, row 4): no sender segment, published by the
/// analytics credential alone, so that is who asked, its inbox saying so.
const STANDING: &str = "platform.analytics.internal.standing.";
const ANALYTICS: &str = "analytics";

fn answered_to_its_own(sender: &str, reply: &str) -> bool {
    if crate::inbox::owner(reply) == Some(sender) {
        return true;
    }
    // INTERIM(v32): the four components sharing the runtime's credential ask on its inboxes, `_INBOX.runtime.`, so a reply subject under that prefix is accepted for any of their four sender segments, and the check does not tell them apart, until B3 part 3 gives each its own credential (M5 3.2)
    RUNTIME_COMPONENTS.contains(&sender) && crate::inbox::owner(reply) == Some("runtime")
}

/// Whether `topic` is the row a lake member hands a write on by, to its
/// owner, keeping its first asker's reply subject (`nats.rs`'s pass).
fn handed_on(topic: &str) -> bool {
    // INTERIM(v32): a write a lake member hands on to its owner keeps its first asker's reply subject, so on the one hand-on row (granted to the lake alone) steps 2 and 3 are not applied; and the owner's handler is given the lake as the verified sender, not the plugin that first asked, whose name its envelope still carries, checked where it first arrived, so steps 5 and 6 cannot be checked there; until A2 (v32.2) deletes the hand-on (M5 3.4 step 7, 3.6, section 9)
    topic == crate::owners::INTERNAL_RECORD
}

static DROPPED_SUBJECT: AtomicU64 = AtomicU64::new(0);
static DROPPED_REPLY: AtomicU64 = AtomicU64::new(0);
static REFUSED_PUBLISHER: AtomicU64 = AtomicU64::new(0);
static REFUSED_TOPIC: AtomicU64 = AtomicU64::new(0);
static REFUSED_CORE_ONLY: AtomicU64 = AtomicU64::new(0);

/// Its reason's count.
fn total(why: Dropped) -> &'static AtomicU64 {
    match why {
        Dropped::Unparsed => &DROPPED_SUBJECT,
        Dropped::Reply => &DROPPED_REPLY,
        Dropped::Publisher => &REFUSED_PUBLISHER,
        Dropped::Topic => &REFUSED_TOPIC,
        Dropped::CoreOnly => &REFUSED_CORE_ONLY,
    }
}

/// How many delivered requests this process has dropped for `why`.
pub fn dropped(why: Dropped) -> u64 {
    total(why).load(Ordering::Relaxed)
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
    /// Its drops of the last day by the hour they fell in, by the bus's
    /// clock, the earliest first: each hour's start and how many. Kept only
    /// where the sender is a broker credential's name ([`count`]).
    hours: VecDeque<(i64, u64)>,
    /// When its spell began: its first drop after a whole day with none.
    spell_ns: i64,
}

/// An hour, and the hours that are "the last day": the hour now and the 23
/// before it, by the bus's clock (3.4: `status` and `doctor` list sender
/// refusals by credential in the last day).
const HOUR_NS: i64 = 3_600_000_000_000;
const DAY_HOURS: i64 = 24;

/// The first hour still in the last day at `now_ns`.
fn day_from(now_ns: i64) -> i64 {
    (now_ns.div_euclid(HOUR_NS) - (DAY_HOURS - 1)) * HOUR_NS
}

impl Drops {
    /// One drop at `now_ns`, in the last day's hours: a spell begins where
    /// the day before held none.
    fn in_the_day(&mut self, now_ns: i64) {
        let from = day_from(now_ns);
        while self.hours.front().is_some_and(|(hour, _)| *hour < from) {
            self.hours.pop_front();
        }
        if self.hours.is_empty() {
            self.spell_ns = now_ns;
        }
        let hour = now_ns.div_euclid(HOUR_NS) * HOUR_NS;
        match self.hours.back_mut() {
            Some((last, n)) if *last == hour => *n += 1,
            _ => self.hours.push_back((hour, 1)),
        }
    }

    /// Its drops in the last day at `now_ns`.
    fn of_the_day(&self, now_ns: i64) -> u64 {
        let from = day_from(now_ns);
        self.hours
            .iter()
            .filter(|(hour, _)| *hour >= from && *hour <= now_ns)
            .map(|(_, n)| n)
            .sum()
    }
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
/// Where `bound` -- this member's connection names a user, so the broker
/// pinned the sender segment to the publishing credential -- and the
/// segment is a credential's name ([`is_credential`]), the drop is kept in
/// the pair's last day too ([`refused_in_the_last_day`]). Whether it was
/// logged.
pub fn count(why: Dropped, delivered: &str, topic: &str, now_ns: Option<i64>, bound: bool) -> bool {
    total(why).fetch_add(1, Ordering::Relaxed);
    // The sender as the subject names it, where it has one in its place;
    // never anything else the request says.
    // A standing row's own last token is a member's name, no sender's: the
    // credential granted it is analytics'.
    let named = if topic.starts_with(STANDING) {
        ANALYTICS
    } else {
        delivered
            .split('.')
            .nth(4)
            .filter(|segment| crate::routing::is_sender(segment))
            .unwrap_or("")
    };
    let (n, logged) = {
        let mut held = BY_SENDER
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let counts = held.get_or_insert_with(HashMap::new);
        let mut key = (named.to_string(), why);
        if !counts.contains_key(&key) && counts.len() >= SENDERS_KEPT {
            key.0.clear();
        }
        let credential = bound && is_credential(&key.0);
        let drops = counts.entry(key).or_insert(Drops {
            count: 0,
            logged: None,
            hours: VecDeque::new(),
            spell_ns: 0,
        });
        drops.count += 1;
        if let (true, Some(now)) = (credential, now_ns) {
            drops.in_the_day(now);
        }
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
            "the sender check refused a request before its handler ran (M5 3.4)"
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

/// Whether `name` can be a broker credential's: a host label for a plugin
/// instance, a component's name (M5 3.2), lower-case letters, digits and
/// hyphens, at most 63. Only such a name is kept by the day and said.
pub fn is_credential(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// One credential's requests refused for one reason in the last day.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// The broker credential's name, as the subject's sender segment.
    pub credential: String,
    /// The reason's word ([`Dropped::reason`]).
    pub reason: String,
    /// How many, in the last day.
    pub count: u64,
    /// When its spell began, to the second: its first refusal after a whole
    /// day with none.
    pub since_ns: i64,
}

/// The reasons' words a member's report may say ([`refusals_said`]).
const REASONS: [Dropped; 5] = [
    Dropped::Unparsed,
    Dropped::Reply,
    Dropped::Publisher,
    Dropped::Topic,
    Dropped::CoreOnly,
];

/// The credentials whose requests this process refused in the last day at
/// `now_ns`, by reason, the most refused first.
pub fn refused_in_the_last_day(now_ns: i64) -> Vec<Refusal> {
    let held = BY_SENDER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut found: Vec<Refusal> = held
        .iter()
        .flatten()
        .filter(|((name, _), _)| is_credential(name))
        .filter_map(|((name, why), drops)| {
            let count = drops.of_the_day(now_ns);
            (count > 0).then(|| Refusal {
                credential: name.clone(),
                reason: why.reason().to_string(),
                count,
                since_ns: drops.spell_ns.div_euclid(1_000_000_000) * 1_000_000_000,
            })
        })
        .collect();
    found.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.credential.cmp(&b.credential))
            .then_with(|| a.reason.cmp(&b.reason))
    });
    found
}

/// The words a member's report says its sender refusals of the last day
/// with (`ComponentReport.detail`, after whatever else it says): what
/// `status` and `doctor` list by credential, and the dashboard's judge
/// raises its standing notices from.
pub const REFUSED_IN_THE_LAST_DAY: &str = "the sender check refused requests in the last day:";

/// The most (credential, reason) pairs a report says; past them, how many
/// more. A forger holds only its own credential, so past this many pairs
/// are as many plugins forging at once.
pub const SAID_AT_MOST: usize = 32;

/// `refusals` in a report's words: [`REFUSED_IN_THE_LAST_DAY`], then each
/// pair as `<credential> <reason> <count> since <time>`, `; ` between;
/// none where there are none.
pub fn said(refusals: &[Refusal]) -> Option<String> {
    if refusals.is_empty() {
        return None;
    }
    let mut pairs: Vec<String> = refusals
        .iter()
        .take(SAID_AT_MOST)
        .map(|r| {
            format!(
                "{} {} {} since {}",
                r.credential,
                r.reason,
                r.count,
                crate::write_ahead::utc(r.since_ns)
            )
        })
        .collect();
    if refusals.len() > SAID_AT_MOST {
        pairs.push(format!("and {} more", refusals.len() - SAID_AT_MOST));
    }
    Some(format!("{REFUSED_IN_THE_LAST_DAY} {}", pairs.join("; ")))
}

/// A member's words, `detail`, with this process's sender refusals of the
/// last day at `now_ns` after them ([`said`]): what its report says.
pub fn with_refusals(detail: String, now_ns: i64) -> String {
    match said(&refused_in_the_last_day(now_ns)) {
        None => detail,
        Some(words) if detail.is_empty() => words,
        Some(words) => format!("{detail}; {words}"),
    }
}

/// The sender refusals a member's words say ([`said`]): each pair whose
/// credential is a credential's name, whose reason is one of the check's,
/// whose count reads and whose time reads; nothing else.
pub fn refusals_said(detail: &str) -> Vec<Refusal> {
    let Some(at) = detail.find(REFUSED_IN_THE_LAST_DAY) else {
        return Vec::new();
    };
    detail[at + REFUSED_IN_THE_LAST_DAY.len()..]
        .split(';')
        .filter_map(|pair| {
            let [credential, reason, count, "since", time] =
                pair.split_whitespace().collect::<Vec<_>>()[..]
            else {
                return None;
            };
            let reason = REASONS.iter().find(|why| why.reason() == reason)?;
            let count = count.parse::<u64>().ok().filter(|n| *n > 0)?;
            let since_ns = (time.len() == 20)
                .then(|| crate::write_ahead::ns_of(time))
                .flatten()?;
            is_credential(credential).then(|| Refusal {
                credential: credential.to_string(),
                reason: reason.reason().to_string(),
                count,
                since_ns,
            })
        })
        .collect()
}

thread_local! {
    /// Whether the write this thread answers was handed here ([`handed_here`]).
    static HANDED_HERE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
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

/// Whether `component` itself asked the request this thread answers,
/// `meta` its envelope's: the verified sender's name is one reserved to it
/// ([`component_of`]), whatever the envelope says. A request answered in
/// the process is its own component's, and its envelope says which.
///
/// Of a write a lake member handed here the verified sender is the lake and
/// never who first asked ([`handed_on`]'s interim, until A2): there, and
/// there alone, the envelope is read, held to its sender where it first
/// arrived.
pub fn asked_by(component: &str, meta: Option<&crate::MessageMeta>) -> bool {
    asked_in(release(), component, meta)
}

fn asked_in(release: Option<&str>, component: &str, meta: Option<&crate::MessageMeta>) -> bool {
    let named = |name: &str| component_of(name, release) == Some(component);
    let published = || meta.is_some_and(|meta| named(&meta.publisher_instance_id));
    match verified() {
        Verified::Here => published(),
        Verified::Sender(_) if HANDED_HERE.get() => published(),
        Verified::Sender(sender) => named(&sender.name),
        Verified::Unnamed => false,
    }
}

/// The accounts the request this thread answers is held to, `meta` its
/// envelope's; none where it reads every account, as a component asking as
/// itself does. A plugin's that says no scope applies is held to no account
/// at all, never to every one (M5 3.5), and so is nobody's.
pub fn account_scope(meta: Option<&crate::MessageMeta>) -> Option<&[String]> {
    match meta {
        Some(meta) if meta.account_scope_applies => Some(&meta.account_scope),
        _ => match verified() {
            Verified::Here => None,
            Verified::Sender(sender) if sender.class == Class::Component => None,
            Verified::Sender(_) | Verified::Unnamed => Some(&[]),
        },
    }
}

/// Run `answer` as a write handed here by another lake member
/// ([`crate::Bus::hand_writes_on`]), its verified sender that member's lake.
pub(crate) fn handed_here<R>(answer: impl FnOnce() -> R) -> R {
    let _before = NotHanded(HANDED_HERE.replace(true));
    answer()
}

/// Gives the thread back what it was before a handed write's answer.
struct NotHanded(bool);

impl Drop for NotHanded {
    fn drop(&mut self) {
        let _ = HANDED_HERE.try_with(|held| held.set(self.0));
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

    /// The names the chart mints a component's credential under are a
    /// component's, its own release's among them; another's release, any
    /// other prefix, and a name the runtime's is part of are a plugin's.
    #[test]
    fn a_components_names_are_the_reserved_forms_exactly() {
        let ours = Some("meridian-runtime");
        for (name, component) in [
            ("dashboard", Some("dashboard")),
            ("dashboard-12", Some("dashboard")),
            ("meridian-runtime-dashboard", Some("dashboard")),
            ("first-run", Some("first-run")),
            ("meridian-runtime-first-run", Some("first-run")),
            ("other-dashboard", None),
            ("x-meridian-runtime-dashboard", None),
            ("meridian-runtime-dashboard-1", None),
            ("meridian-runtime", None),
            ("sample-analytics", None),
            ("dashboard-", None),
            ("dashboard-1a", None),
            ("runtime-1", None),
            ("", None),
        ] {
            assert_eq!(component_of(name, ours), component, "{name}");
            let class = component.map_or(Class::Plugin, |_| Class::Component);
            assert_eq!(class_in(name, ours), class, "{name}");
        }
        assert_eq!(component_of("meridian-runtime-dashboard", None), None);
        assert_eq!(class_in("runtime", ours), Class::Component);
    }

    /// The chart refuses a component's name outside the reserved forms, and
    /// a plugin's inside them, by its own list of the components: the
    /// contract's, as this module's is.
    #[test]
    fn the_charts_components_are_the_contracts() {
        let helpers = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/chart/templates/_helpers.tpl"
        );
        let helpers = std::fs::read_to_string(helpers).unwrap();
        let (_, list) = helpers
            .split_once("{{- define \"meridian-runtime.components\" -}}")
            .expect("the chart lists the components");
        let (list, _) = list.split_once("{{- end -}}").unwrap();
        assert_eq!(list.split_whitespace().collect::<Vec<_>>(), COMPONENTS);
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
    /// lake's record row alone, until A2: the book hands nothing on, nor
    /// does a reader, so a reply subject of another's is dropped there.
    #[test]
    fn a_request_handed_on_keeps_its_first_askers_reply() {
        let record = crate::owners::INTERNAL_RECORD;
        for (row, by) in [
            ("platform.book.internal.command", "bor"),
            ("platform.lake.internal.read-from-writer", "lake"),
        ] {
            assert_eq!(
                check(
                    &format!("{row}.{by}.any"),
                    row,
                    "any",
                    "_INBOX.custody-test-1.x",
                    true
                ),
                Err(Dropped::Reply),
                "{row}"
            );
        }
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

    /// A row outside the request form carries no sender: nobody's. The
    /// analytics relay's is the analytics credential's (3.6, row 4), by the
    /// inbox it is answered on, and no other's may ask there.
    #[test]
    fn a_row_with_no_sender_segment_is_unnamed_but_the_analytics_relays() {
        let other = "platform.analytics.internal.compute-unit";
        assert_eq!(
            check(other, other, "any", "_INBOX.analytics.x", true),
            Ok(Verified::Unnamed)
        );
        assert!(!within(Verified::Unnamed, || sent_by("analytics")));
        let topic = "platform.analytics.internal.standing.member-1";
        let asked = check(topic, topic, "any", "_INBOX.analytics.x", true).unwrap();
        assert!(within(asked, || sent_by("analytics")));
        for reply in ["_INBOX.custody-test-1.x", "_INBOX.runtime.x", "elsewhere"] {
            assert_eq!(
                check(topic, topic, "any", reply, true),
                Err(Dropped::Reply),
                "{reply}"
            );
        }
        let before = dropped_from("member-1", Dropped::Reply);
        count(Dropped::Reply, topic, topic, None, true);
        assert_eq!(dropped_from("member-1", Dropped::Reply), before);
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

    /// The requests of every row a member serves by the request form: the
    /// contract's, and each store's internal ones.
    fn every_row() -> Vec<(String, String)> {
        let mut rows: Vec<(String, String)> = crate::bus_tables::REQUESTS
            .iter()
            .map(|row| {
                let from = match row.sender[0] {
                    "instance" => "custody-test-1",
                    component => component,
                };
                (row.topic.to_string(), from.to_string())
            })
            .collect();
        for (domain, action, from) in [
            ("book", "command", "bor"),
            ("book", "raise-shard", "lake"),
            ("book", "read-changes", "bor"),
            ("config", "read-changes", "conductor"),
            ("lake", "raise-shard", "lake"),
            ("lake", "read-changes", "lake"),
            ("lake", "read-from-writer", "lake"),
            ("lake", "record", "lake"),
            ("reference", "read-changes", "instrument"),
            ("street", "read-changes", "street"),
        ] {
            let topic = format!("platform.{domain}.internal.{action}");
            assert!(crate::routing::takes_tail(&topic), "{topic}");
            rows.push((topic, from.to_string()));
        }
        rows
    }

    /// `topic` asked by the credential `from` , its envelope
    /// naming `publisher` and `said`: the field it is refused for, or none
    /// where its handler is given it.
    fn asked(topic: &str, from: &str, publisher: &str, said: &str) -> Option<String> {
        let (delivered, reply) = if crate::routing::takes_tail(topic) {
            (format!("{topic}.{from}.any"), format!("_INBOX.{from}.x"))
        } else {
            (topic.to_string(), format!("_INBOX.{from}.x"))
        };
        let envelope = crate::Envelope {
            meta: Some(crate::MessageMeta {
                publisher_instance_id: publisher.to_string(),
                topic: said.to_string(),
                ..Default::default()
            }),
            payload_type: "meridian.v1.Asked".to_string(),
            payload: vec![7],
        };
        let sent = prost::Message::encode_to_vec(&envelope);
        let rel = Some("rel");
        match admit_in(rel, &delivered, topic, "any", &reply, &sent[..], true, None) {
            Admitted::Asked(_, given) => {
                assert_eq!(given, envelope, "{topic}");
                None
            }
            Admitted::Refused(detail) => {
                let (reason, words) = crate::read_refusal(&detail).expect("a reason");
                assert_eq!(
                    reason,
                    meridian_pb::v1::RefusalReason::SenderMismatch as i32
                );
                for value in [publisher, said, from] {
                    assert!(value.is_empty() || !words.contains(value), "{words}");
                }
                Some(crate::refusal_fields(&detail).join(";"))
            }
            Admitted::Left => panic!("{topic} by {from} was left unanswered"),
        }
    }

    const PUBLISHER: Option<&str> = Some("publisher_instance_id");

    /// T1, over every request row: an envelope naming another instance, no
    /// instance, or another topic than the subject's is refused before the
    /// handler, naming the field; the sender's own is given to it. The lake's
    /// hand-on is the one row it is not held on, until A2.
    #[test]
    fn a_forged_envelope_is_refused_on_every_request_row_but_the_hand_on() {
        let mut held = 0;
        let mut exempt = Vec::new();
        for (topic, from) in every_row() {
            assert_eq!(asked(&topic, &from, &from, &topic), None, "{topic}");
            let forged = [
                asked(&topic, &from, "custody-test-2", &topic),
                asked(&topic, &from, "", &topic),
                asked(&topic, &from, &from, "platform.book.command.another"),
                asked(&topic, &from, &from, &format!("{topic}.{from}.any")),
            ];
            if forged.iter().all(Option::is_none) {
                exempt.push(topic);
                continue;
            }
            let field = Some("topic");
            assert_eq!(
                forged.each_ref().map(Option::as_deref),
                [PUBLISHER, PUBLISHER, field, field],
                "{topic}"
            );
            held += 1;
        }
        assert_eq!(exempt, [crate::owners::INTERNAL_RECORD]);
        assert_eq!(held, crate::bus_tables::REQUESTS.len() + 9);
        // The analytics relay's row, the credential being analytics'.
        let standing = "platform.analytics.internal.standing.member-1";
        assert_eq!(
            asked(standing, "analytics", "rel-analytics", standing),
            None
        );
        assert_eq!(
            asked(standing, "analytics", "custody-test-2", standing).as_deref(),
            PUBLISHER
        );
    }

    /// T1's component cases: a component's envelope may name any name
    /// reserved to it -- its own, one with a number, its own release's --
    /// and no other: not another release's, another component's or a
    /// plugin's. A plugin's names itself exactly.
    #[test]
    fn a_components_envelope_names_a_name_reserved_to_it() {
        let topic = "platform.config.query.read-snapshot-for-test";
        for (from, publisher, refused) in [
            ("instrument", "instrument", false),
            ("instrument", "instrument-1", false),
            ("instrument", "rel-instrument", false),
            ("dashboard-1", "rel-dashboard", false),
            ("instrument", "other-instrument", true),
            ("instrument", "rel-instrument-1", true),
            ("instrument", "rel-lake", true),
            ("lake", "bor", true),
            ("lake", "runtime", true),
            ("instrument", "custody-test-1", true),
            ("custody-test-1", "custody-test-1", false),
            ("custody-test-1", "custody-test-10", true),
            ("custody-test-1", "rel-lake", true),
            ("sample-analytics", "analytics", true),
        ] {
            assert_eq!(
                asked(topic, from, publisher, topic).as_deref(),
                PUBLISHER.filter(|_| refused),
                "{publisher} from {from}"
            );
        }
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
    /// T3, over the contract's table: each core-only field set on a plugin's
    /// subject is refused before the handler, by name and with no value, and
    /// so is it from any component but the one it is believed from. A new
    /// core-only row that [`is_set`] does not read fails here.
    #[test]
    fn every_core_only_field_is_refused_but_from_who_it_is_believed() {
        const NAMED: &str = "reporting-1";
        let topic = "platform.lake.query.list-datasets";
        let ask = |from: &str, meta: crate::MessageMeta| {
            let envelope = crate::Envelope {
                meta: Some(crate::MessageMeta {
                    publisher_instance_id: from.to_string(),
                    topic: topic.to_string(),
                    ..meta
                }),
                ..Default::default()
            };
            admit_in(
                Some("rel"),
                &format!("{topic}.{from}.any"),
                topic,
                "any",
                &format!("_INBOX.{from}.x"),
                &prost::Message::encode_to_vec(&envelope)[..],
                true,
                None,
            )
        };
        let rows = crate::bus_tables::ENVELOPE.iter();
        let mut checked = 0;
        for row in rows.filter(|row| row.trust_class == CORE_ONLY) {
            let field = row.field;
            let mut meta = crate::MessageMeta::default();
            assert_eq!(is_set(&meta, field), Some(false), "{field} is read by none");
            match field {
                "on_behalf_of_instance_id" => meta.on_behalf_of_instance_id = NAMED.into(),
                _ => panic!("{field}: a core-only row this test sets nothing in"),
            }
            assert_eq!(is_set(&meta, field), Some(true), "{field}");
            for from in [
                "custody-test-1",
                "sample-analytics",
                "dashboard-1",
                "rel-lake",
            ] {
                let before = dropped(Dropped::CoreOnly);
                let Admitted::Refused(detail) = ask(from, meta.clone()) else {
                    panic!("{field} from {from} was believed");
                };
                let (reason, words) = crate::read_refusal(&detail).expect("a reason");
                assert_eq!(reason, meridian_pb::v1::RefusalReason::CoreOnlyField as i32);
                assert_eq!(crate::refusal_fields(&detail), [field]);
                assert!(!words.contains(NAMED) && !words.contains(from), "{words}");
                assert!(dropped(Dropped::CoreOnly) > before, "{field} counted");
            }
            if let Some(component) = row.believed_from {
                let own = [format!("{component}-1"), format!("rel-{component}")];
                for from in own {
                    let given = ask(&from, meta.clone());
                    assert!(matches!(given, Admitted::Asked(..)), "{field} from {from}");
                }
            }
            checked += 1;
        }
        assert!(checked > 0, "the table names a core-only field");
        let unset = ask("custody-test-1", crate::MessageMeta::default());
        assert!(matches!(unset, Admitted::Asked(..)), "set by nobody");
    }

    /// T3: a plugin's request saying no scope applies is held to no account;
    /// a component's, to none only where it says so.
    #[test]
    fn a_plugins_unset_account_scope_is_no_account_and_never_every_one() {
        let scope = |asker: &Verified, applies: bool| {
            let meta = crate::MessageMeta {
                account_scope: vec!["ACC-1".to_string()],
                account_scope_applies: applies,
                ..Default::default()
            };
            within(asker.clone(), || {
                account_scope(Some(&meta)).map(<[String]>::to_vec)
            })
        };
        let of = |name: &str| {
            Verified::Sender(Sender {
                name: name.to_string(),
                class: class_in(name, Some("rel")),
            })
        };
        let said = Some(vec!["ACC-1".to_string()]);
        for own in [Verified::Here, of("rel-bor"), of("dashboard-1")] {
            assert_eq!(scope(&own, false), None, "{own:?}");
            assert_eq!(scope(&own, true), said, "{own:?}");
        }
        for other in [of("reporting-1"), of("sample-bor"), Verified::Unnamed] {
            assert_eq!(scope(&other, false), Some(Vec::new()), "{other:?}");
            assert_eq!(scope(&other, true), said, "{other:?}");
            let none = within(other, || account_scope(None).map(<[String]>::to_vec));
            assert_eq!(none, Some(Vec::new()), "no envelope at all");
        }
    }

    /// Q1: a store asks whether the verified sender is a component, under
    /// any name reserved to it; an envelope alone never makes it one.
    #[test]
    fn a_component_asked_where_the_verified_sender_is_reserved_to_it() {
        let of = |name: &str| {
            Verified::Sender(Sender {
                name: name.to_string(),
                class: class_in(name, Some("rel")),
            })
        };
        let analytics = |asker: Verified, publisher: &str| {
            let meta = crate::MessageMeta {
                publisher_instance_id: publisher.to_string(),
                ..Default::default()
            };
            within(asker, || asked_in(Some("rel"), "analytics", Some(&meta)))
        };
        for name in ["analytics", "analytics-2", "rel-analytics"] {
            assert!(analytics(of(name), name), "{name}");
            // In the process, the envelope is its own component's word.
            assert!(analytics(Verified::Here, name), "{name}");
        }
        for name in ["reporting-1", "sample-analytics", "rel-lake"] {
            assert!(!analytics(of(name), "analytics"), "{name}");
            assert!(!analytics(Verified::Here, name), "{name}");
        }
        assert!(!analytics(Verified::Unnamed, "analytics"));
    }

    #[test]
    fn a_dropped_request_is_counted() {
        let before = dropped(Dropped::Reply);
        let from = dropped_from("count-test-1", Dropped::Reply);
        count(
            Dropped::Reply,
            &sent("count-test-1", "any"),
            TAKE,
            None,
            true,
        );
        count(
            Dropped::Reply,
            &sent("count-test-1", "any"),
            TAKE,
            None,
            true,
        );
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
            .map(|at| count(Dropped::Reply, &forged, TAKE, Some(at), true))
            .collect();
        assert_eq!(logged, [true, false, true]);
        // Its other reason, and another sender, are lines of their own.
        assert!(count(Dropped::Unparsed, &forged, TAKE, Some(62 * S), true));
        assert!(count(
            Dropped::Reply,
            &sent("clock-test-2", "any"),
            TAKE,
            Some(62 * S),
            true
        ));
    }

    /// 3.4's event list: the requests refused in the last day, by credential
    /// and reason, each with its count and the start of its spell; a day
    /// later, none. A drop on a member whose connection names no user (the
    /// sender segment not the broker's to pin), or whose segment is not a
    /// credential's name, is counted and logged but kept by no day.
    #[test]
    fn a_credentials_refusals_in_the_last_day_are_kept_by_reason() {
        const S: i64 = 1_000_000_000;
        const H: i64 = 3_600 * S;
        let t0 = 1_793_000_000 * S;
        let forged = sent("day-test-1", "any");
        count(Dropped::Reply, &forged, TAKE, Some(t0), true);
        for _ in 0..3 {
            count(Dropped::Reply, &forged, TAKE, Some(t0 + 30 * H), true);
        }
        count(
            Dropped::Unparsed,
            &forged,
            TAKE,
            Some(t0 + 30 * H + 7),
            true,
        );
        count(
            Dropped::Reply,
            &sent("day-test-2", "any"),
            TAKE,
            Some(t0 + 30 * H),
            false,
        );
        count(
            Dropped::Reply,
            &sent("Day_Test_3", "any"),
            TAKE,
            Some(t0 + 30 * H),
            true,
        );
        let ours = |now: i64| -> Vec<Refusal> {
            refused_in_the_last_day(now)
                .into_iter()
                .filter(|r| r.credential.starts_with("day-test") || r.credential.contains("Day"))
                .collect()
        };
        let spell = t0 + 30 * H;
        assert_eq!(
            ours(t0 + 30 * H + 60 * S),
            [
                Refusal {
                    credential: "day-test-1".into(),
                    reason: "reply-subject".into(),
                    count: 3,
                    since_ns: spell,
                },
                Refusal {
                    credential: "day-test-1".into(),
                    reason: "subject".into(),
                    count: 1,
                    since_ns: spell,
                },
            ],
            "the drop 30 hours before is out of the day, and began no spell that stands"
        );
        assert_eq!(dropped_from("day-test-2", Dropped::Reply), 1);
        assert_eq!(dropped_from("Day_Test_3", Dropped::Reply), 1);
        assert!(ours(t0 + 54 * H + 60 * S).is_empty(), "a day later, none");
    }

    /// The words a member's report says them with, and read back from them
    /// after its other words: names, reasons' words, counts and times, and
    /// nothing that is not one of those.
    #[test]
    fn a_reports_words_say_the_refusals_and_nothing_else() {
        const S: i64 = 1_000_000_000;
        let one = |credential: &str, reason: &str, count: u64| Refusal {
            credential: credential.into(),
            reason: reason.into(),
            count,
            since_ns: 1_793_000_000 * S,
        };
        let refusals = [
            one("custody-test-1", "reply-subject", 10_000),
            one("lake", "subject", 2),
        ];
        let words = said(&refusals).unwrap();
        assert_eq!(
            words,
            format!(
                "{REFUSED_IN_THE_LAST_DAY} custody-test-1 reply-subject 10000 since \
                 2026-10-26T07:33:20Z; lake subject 2 since 2026-10-26T07:33:20Z"
            )
        );
        let detail = format!("taking no write: waiting; {words}");
        assert_eq!(refusals_said(&detail), refusals);
        assert_eq!(said(&[]), None);
        // Past the most it says, how many more, which reads as no pair.
        let many: Vec<Refusal> = (0..SAID_AT_MOST + 3)
            .map(|n| one(&format!("p-{n}"), "subject", 1))
            .collect();
        let words = said(&many).unwrap();
        assert!(words.ends_with("; and 3 more"), "{words}");
        assert_eq!(refusals_said(&words), many[..SAID_AT_MOST]);
        // Words that are not a credential's name, a reason of the check's,
        // a count or a time read as nothing.
        for forged in [
            "Evil{text} reply-subject 3 since 2026-10-26T07:33:20Z",
            "custody-test-1 anything 3 since 2026-10-26T07:33:20Z",
            "custody-test-1 subject many since 2026-10-26T07:33:20Z",
            "custody-test-1 subject 0 since 2026-10-26T07:33:20Z",
            "custody-test-1 subject 3 since yesterday",
            "custody-test-1 subject 3 since 2026-10-26T07:33:20Z extra",
        ] {
            assert!(
                refusals_said(&format!("{REFUSED_IN_THE_LAST_DAY} {forged}")).is_empty(),
                "{forged}"
            );
        }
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
