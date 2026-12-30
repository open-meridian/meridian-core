//! What a standby's look at its Lease and its verdict tell each other (M2
//! 2.5, 4.1.2; DL 2026-12-23, "The roll across the grammar, third round"
//! and "PR 254, a standby's verdict on a task of its own").
//!
//! **One predicate, used twice.** A standby may take the Lease, and is
//! ready, where the broker took its last ask of its writer and holds its
//! change log's tail on the connection it has now ([`Asked::not_taking`]);
//! with no connection now, neither. A connection that drops turns it not
//! ready within a second, until an ask is taken and the tail held on the
//! connection made -- both begun as that connection is seen, the tail's
//! check taking the broker's settling of it -- and moves no seat: its
//! writer's Lease is not its to take, a free one waits for a member the
//! broker takes, and a writer keeps its own through the gap (M5 7.2). With
//! the broker down for every member and the writer gone, the Lease stays
//! free until a member's connection is made and its ask taken. Both rest
//! on its database having answered before it stood by (its schema verified
//! at its start).
//!
//! **Whether the writer answers is no part of it.** A standby applies
//! nothing it hears, and its following is dropped when it takes the Lease:
//! its lag says nothing of its take. Across the bus's grammar change (M5
//! 3.1) a writer of the release before cannot be asked, and a standby
//! ready only while answered was never ready beside one: the Deployment
//! kept the old writer for good (PR 254, run 51472980591). Its lag is
//! reported as before, by its following, in its report and `member.json`,
//! and not judged. A reader keeps the lag's rule alone: it serves from
//! what it applied.
//!
//! **The verdict is made on a task of its own** ([`verdict`]), one for
//! each time a member stands by, which alone says a standby's readiness.
//! It reads no record and no database and nothing of the following, whose
//! reads once stood before each ask. Each second it asks its writer, and
//! asks the broker for the tail where it is not held on this connection,
//! side by side. What became of each is kept with the connection it was
//! seen on, so a connection made again needs nothing cleared: what was
//! seen on another counts for nothing on this one.
//!
//! **An ask** ([`Asked::asked`]) is taken by its server, or refused, by
//! the bus's count of refused publishes on that connection read before
//! and after it ([`Bus::refused`]); only an answer, or nobody serving the
//! topic, clears a refusal there. On a connection on which nothing has been
//! asked yet it waits for the ask: a writer that stepped down refused
//! (`refused.rs`: never one without the other) comes back as this standby,
//! on a new connection, and would otherwise take its own released Lease at
//! its first look, before its first ask was refused, and step down again,
//! for ever. With every member refused the Lease stays free: no seat moves
//! and no `change` row is written, and the first member whose connection
//! reaches a server that takes its ask takes it.
//!
//! **A refused standby makes its connection again** once a lease duration
//! ([`Asked::move_if_refused`]), in its look's task, so never beside a
//! take, until a server takes its ask and holds its tail: nothing else
//! moves a member from a server that answers its heartbeats and refuses
//! it. A tail refused counts as an ask refused; one the broker has not
//! settled yet does not.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use meridian_bus::{Bus, Refusals};

/// A standby's look at its Lease and its verdict, each telling the other:
/// one for each time it stands by.
#[derive(Default)]
pub(crate) struct Asked {
    said: Mutex<Said>,
    /// The bus it asks on, the topic it asks, its writer's change log,
    /// and the topic of that log's tail: none where a test tells it each
    /// ask itself, on connection 0.
    asks: Option<(Arc<Bus>, String, String)>,
}

/// What became of a standby's last ask of its writer, by the connection it
/// was made on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Ask {
    /// Nothing asked yet, or the connection was made again while it was.
    #[default]
    NotYet,
    /// Its server took the publish, or has never refused one on this
    /// connection.
    Taken(u64),
    /// Its server refused the publish.
    Refused(u64),
}

/// What the broker said of a standby's change log's tail, by the connection
/// it was asked on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Tail {
    /// Not asked yet, not settled yet, or the connection was made again
    /// while it was asked.
    #[default]
    NotYet,
    /// The broker holds its subscription.
    Held(u64),
    /// A server refused its subscription.
    Refused(u64),
}

/// Whether a standby's look defers to a member at the ownership record's
/// writer-group count, and why (`standing.rs`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Defers {
    /// It does not.
    #[default]
    No,
    /// The record has never answered it, this time it stands by: its first
    /// look has not returned, or every look has failed. Not ready, in a
    /// word of its own, until it has. Its ask and its tail may be seen
    /// before its first look returns, and "ready" said then was said by a
    /// member the record's count forbids (DL 2026-12-24, "three rulings on
    /// the verdict task as built", 1, and "what the fourth review found,
    /// ruled", 1).
    NotLooked,
    /// The record has answered it, and was not read at this look: it takes
    /// no free Lease until one lease duration after the record's last
    /// answer, then takes one at its own count.
    NotRead,
    /// The record answered a count that is not this member's. It takes
    /// nothing until the record answers its own, and is not ready until it
    /// has and one lease duration has passed since that other count,
    /// whatever a look in between says or fails to say.
    AnotherCount,
    /// The record holds no count for its store yet: it takes no Lease at
    /// a look that answers so, and nobody else could.
    NoCountYet,
}

/// Why a standby takes no free Lease at this look.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotTaking {
    /// Nothing has been asked on the connection it has now.
    NotAskedYet,
    /// The broker refused its ask, or its change log's tail, on the
    /// connection it has now.
    Refused,
    /// It has no connection to the broker now.
    NoConnection,
    /// The broker has not said it holds its change log's tail on the
    /// connection it has now.
    TailNotHeld,
}

/// What a standby says, once, while the broker refuses its ask and its
/// Lease is free.
pub(crate) const NOT_ASKING: &str =
    "not asking for the lease: the broker refuses this member on its connection";

/// What a standby's log says, once each time it changes, of why it is or
/// is not ready, with the number of the connection it has
/// (`connection`): what reads a pod's log holds a standby not ready to one
/// of these.
pub(crate) const READY: &str = "a standby: ready, it could take the lease";
/// What it says instead while the ownership record is not read
/// ([`Defers::NotRead`]): it leaves a free Lease until one lease duration
/// after the record's last answer, so one that comes free later than that
/// is left no time at all.
pub(crate) const READY_NOT_READ: &str =
    "a standby: ready, the ownership record was not read: a free lease is left until one lease duration after its last answer";
/// And while the record holds no writer-group count for its store yet
/// ([`Defers::NoCountYet`]): its migrate has not seeded it. Ready, or the
/// roll that brings the seed's members stops at it (M2 2.5, 10.13; DL
/// 2026-12-24, "what the third review found, ruled", 1).
pub(crate) const READY_NO_COUNT: &str = "a standby: ready, the ownership record holds no writer-group count for its store yet: it takes no lease until it does";
pub(crate) const NOT_READY_REFUSED: &str =
    "a standby: not ready, the broker refused its ask on this connection";
pub(crate) const NOT_READY_TAIL_REFUSED: &str =
    "a standby: not ready, the broker refused its change log's tail on this connection";
pub(crate) const NOT_READY_NOT_ASKED: &str =
    "a standby: not ready, nothing asked yet on this connection";
pub(crate) const NOT_READY_NO_CONNECTION: &str =
    "a standby: not ready, it has no connection to the broker now";
/// And in its place while a server has refused its login since that
/// connection was lost: said once of a loss, the servers that are only down
/// tried between.
pub(crate) const NOT_READY_LOGIN_REFUSED: &str =
    "a standby: not ready, the broker refuses its login";
pub(crate) const NOT_READY_TAIL: &str =
    "a standby: not ready, the broker does not hold its change log's tail yet";
/// And while the record answers a count that is not its own
/// ([`Defers::AnotherCount`]): it takes no Lease, so it is not ready.
pub(crate) const NOT_READY_ANOTHER_COUNT: &str =
    "a standby: not ready, the ownership record's writer-group count is not this member's";
/// And before the record has first answered it, its look not back or every
/// look failed ([`Defers::NotLooked`]), said only where nothing else keeps it from the
/// Lease: one of the words above is said otherwise.
pub(crate) const NOT_READY_COUNT_NOT_READ_YET: &str =
    "a standby: not ready, the ownership record's writer-group count has not been read yet";

#[derive(Default)]
struct Said {
    /// What became of its last ask.
    ask: Ask,
    /// The refused publishes counted at its last ask shown taken, and the
    /// connection it was taken on: a refusal is one counted since.
    taken_at: (u64, u64),
    /// Whether its verdict last said ready.
    ready: bool,
    /// What its log last said of its readiness, on which connection.
    logged: Option<(&'static str, u64)>,
    /// Since when it has been refused on the connection it has.
    refused: super::refused::RefusedSince,
    /// What the broker said of its change log's tail.
    tail: Tail,
    /// Whether its look defers to a member at the record's count.
    defers: Defers,
}

impl Asked {
    /// A standby asking `domain`'s change log on `bus`.
    pub(crate) fn asking(bus: &Arc<Bus>, domain: &str) -> Self {
        Self {
            said: Mutex::default(),
            asks: Some((
                Arc::clone(bus),
                meridian_changes::read_changes_topic(domain),
                meridian_changes::every_changes_topic(domain),
            )),
        }
    }

    /// What the broker has refused this member of the topic it asks, on
    /// the connection it has now.
    pub(crate) fn refusals(&self) -> Refusals {
        match &self.asks {
            Some((bus, topic, _)) => bus.refused(topic),
            None => Refusals::default(),
        }
    }

    /// What the broker's servers answer of this member's login, each asked
    /// now on a connection of its own, in 2 s at most.
    pub(crate) async fn login_refused(&self) -> meridian_bus::LoginAnswer {
        match &self.asks {
            Some((bus, topic, _)) => bus.login_refused(topic).await,
            None => meridian_bus::LoginAnswer::NoAnswer,
        }
    }

    /// Whether a server has refused its change log's tail on `on`, by the
    /// bus's own count now, with no round trip: a refusal counted after
    /// the broker answered that it held the tail is read here, at each
    /// verdict (DL 2026-12-24, "what the third review found, ruled", 3).
    fn tail_refused_on(&self, on: u64) -> bool {
        self.asks.as_ref().is_some_and(|(bus, _, tail)| {
            let tail = bus.refused(tail);
            tail.connection == on && !tail.lost && tail.subscriptions > 0
        })
    }

    /// An ask of the writer was made, `before` and `after` what
    /// [`Self::refusals`] read on each side of it, and `taken` whether it
    /// showed its server took it ([`taken`]).
    ///
    /// On one connection only an ask shown taken clears a refusal. One
    /// that heard nothing leaves the last verdict standing, and with a
    /// refusal counted on this connection since its last ask shown taken
    /// there it is refused -- never by the connection's whole count, or
    /// a refusal an answer cleared came back at the next ask that heard
    /// nothing (DL 2026-12-24, "what the third review found, ruled", 3): a
    /// connection
    /// dropped under a refused member clears the count and keeps its
    /// number until the next is made, and a server may say its refusal
    /// after the ask stopped waiting. A member never refused keeps "taken"
    /// through asks that hear nothing, so a frozen writer blocks no
    /// takeover. An ask made with no connection ([`Refusals::lost`]) is no
    /// ask on any: the verdict before it does not stand through the gap.
    /// What is left: one ask's second in which a first refusal said late
    /// reads as taken.
    // INTERIM(v33): a server's first refusal of an ask counted after the ask stopped waiting reads as taken for that one ask's second; a seat taken in it ends by the refused writer's step-down (M2 4.1.2)
    pub(crate) fn asked(&self, before: Refusals, after: Refusals, taken: bool) {
        let on = after.connection;
        let mut said = self.said();
        let counted = match said.taken_at {
            (at, counted) if at == on => counted,
            _ => 0,
        };
        said.ask = if before.connection != on || before.lost || after.lost {
            Ask::NotYet
        } else if !taken && (after.publishes > counted || said.ask == Ask::Refused(on)) {
            Ask::Refused(on)
        } else {
            if taken {
                said.taken_at = (on, after.publishes);
            }
            Ask::Taken(on)
        };
    }

    /// Why this standby takes no free Lease now: none where its last ask
    /// was taken by its server, and its tail held, on the connection it
    /// has now. With no connection now it takes none, whatever its last
    /// ask said: the broker takes its traffic on none (the coordinator,
    /// 2026-12-23).
    pub(crate) fn not_taking(&self) -> Option<NotTaking> {
        self.judged().0
    }

    /// [`Self::not_taking`], and what its log says of it. A tail refused
    /// on this connection is a refusal as an ask's is, said in its own
    /// words (DL 2026-12-23, "a task of its own", 3).
    fn judged(&self) -> (Option<NotTaking>, &'static str) {
        let now = self.refusals();
        if now.lost {
            let why = if now.login {
                NOT_READY_LOGIN_REFUSED
            } else {
                NOT_READY_NO_CONNECTION
            };
            return (Some(NotTaking::NoConnection), why);
        }
        let on = now.connection;
        let tail_refused = self.tail_refused_on(on);
        let said = self.said();
        if said.ask == Ask::Refused(on) {
            (Some(NotTaking::Refused), NOT_READY_REFUSED)
        } else if said.tail == Tail::Refused(on) || tail_refused {
            (Some(NotTaking::Refused), NOT_READY_TAIL_REFUSED)
        } else if said.ask != Ask::Taken(on) {
            (Some(NotTaking::NotAskedYet), NOT_READY_NOT_ASKED)
        } else if said.tail != Tail::Held(on) {
            (Some(NotTaking::TailNotHeld), NOT_READY_TAIL)
        } else {
            (None, READY)
        }
    }

    /// The broker held the tail's subscription, asked with `before` and
    /// `after` what [`Self::refusals`] read on each side: held on that
    /// connection where it was one throughout, and on none otherwise.
    /// Whether it was.
    pub(crate) fn tail_held(&self, before: Refusals, after: Refusals) -> bool {
        self.tail_said(before, after, Tail::Held(after.connection))
    }

    /// A server refused the tail's subscription, read as
    /// [`Self::tail_held`] is: the client does not send it again on this
    /// connection (the bus's `nats/refused.rs`).
    pub(crate) fn tail_refused(&self, before: Refusals, after: Refusals) -> bool {
        self.tail_said(before, after, Tail::Refused(after.connection))
    }

    fn tail_said(&self, before: Refusals, after: Refusals, tail: Tail) -> bool {
        let one = before.connection == after.connection && !before.lost && !after.lost;
        if one {
            self.said().tail = tail;
        }
        one
    }

    /// Whether its look defers to a member at the ownership record's
    /// writer-group count, and why (`standing.rs`), which only its look
    /// writes. Where the record answered another count it takes no Lease
    /// and is not ready: read as ready, a roll beside a migrate Job that
    /// has not written the new count yet removed the members at the
    /// record's count on that word, and left the Lease to members that
    /// never take it (DL 2026-12-23, "a task of its own", 5; M2 4.3 step
    /// 5: "members at new counts that find no target yet stay unready").
    /// Where the record holds no count yet it takes none either, and is
    /// ready: both consensuses stand (DL 2026-12-24, "what the third
    /// review found, ruled", 1).
    // INTERIM(v33): a standby the ownership record has answered, whose look at it then fails, takes no free Lease until one lease duration after the record's last answer and stays ready, so "ready exactly when it could take the seat" does not hold for it in that time; not ready, every standby of a store would turn not ready at each failed read of the control database (DL 2026-12-23, "PR 254, a standby's verdict on a task of its own", 5); nor does it hold for one the record has never answered, not ready, which takes a free Lease one lease duration after it began to stand by (DL 2026-12-24, "PR 254: what the fourth review found, ruled", 1)
    pub(crate) fn defers(&self, defers: Defers) {
        self.said().defers = defers;
    }

    /// Whether the broker held the tail on the connection it has now.
    pub(crate) fn tail_is_held(&self) -> bool {
        let now = self.refusals();
        !now.lost && self.said().tail == Tail::Held(now.connection)
    }

    /// A standby's look, made `at`: refused its ask or its tail on the
    /// connection it has for `duration`, a lease's, it makes its
    /// connection again, for a server that takes them (M2 4.1.2) -- once a
    /// lease duration, the count beginning again with each. In its look's
    /// task, so never beside a take.
    pub(crate) async fn move_if_refused(&self, component: &str, at: Instant, duration: Duration) {
        let refused = self.not_taking() == Some(NotTaking::Refused);
        let on = self.refusals().connection;
        let due = {
            let mut said = self.said();
            let due = said.refused.look(refused, on, at, duration);
            if due {
                said.refused = Default::default();
            }
            due
        };
        if due {
            self.connect_again(component).await;
        }
    }

    /// A member refused for a lease duration makes its connection again,
    /// as the bus's heartbeat does on a server that stopped answering: at
    /// a broker of several servers, maybe at one that takes what this one
    /// refuses. The connection it gave up; none where it could not.
    pub(crate) async fn connect_again(&self, component: &str) -> Option<u64> {
        let (bus, topic, _) = self.asks.as_ref()?;
        let left = bus.refused(topic).connection;
        tracing::warn!(
            component,
            connection = left,
            "the broker has refused this member on this connection for a lease duration: making \
             its connection again"
        );
        bus.reconnect(topic).await.ok()?;
        Some(left)
    }

    /// Whether the change log's subscription is refused on the connection
    /// made after `left`, waited for up to `within`, as the broker settles
    /// it there. None is no verdict: no connection made in time, or the
    /// subscription not settled on it (the connection gone again).
    pub(crate) async fn refused_past(&self, left: u64, within: Duration) -> Option<bool> {
        let (bus, topic, _) = self.asks.as_ref()?;
        let made = async {
            while bus.refused(topic).connection == left {
                meridian_clock::wait(Duration::from_millis(100)).await;
            }
        };
        meridian_clock::within(within, made).await.ok()?;
        match bus.subscribed_to(topic).await {
            Ok(()) => Some(false),
            Err(meridian_bus::BusError::Unsettled { .. }) => None,
            Err(_) => (bus.refused(topic).subscriptions > 0).then_some(true),
        }
    }

    fn said(&self) -> std::sync::MutexGuard<'_, Said> {
        self.said
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether this standby is ready, said in its log where it changed:
    /// where it could take the Lease ([`Self::not_taking`]) and its look
    /// does not defer to another writer-group count ([`Self::defers`]).
    /// Only its verdict's task says it ([`verdict`]).
    // INTERIM(v33): a node lost with a store's writer and its standby's broker server on it has never been run: the standby takes the Lease only once its connection is made again, an ask taken and the tail held there, both begun as the connection is seen; by reading about 10 to 12 s from the loss (up to 5 s for the heartbeat to find the server silent, 2 s for a dead server tried first, 1 s for an ask that times out beside 2 s for each unreachable server the tail's check still tries, 1 s to the next look) beside a lapse of about 6 s; no 10 s is claimed for the node class before the case runs (DL 2026-12-23, "PR 254's last points", 1; the review of c2c7e322..b925dfdd, finding 6)
    // INTERIM(v33): neither `meridian status` nor `doctor` names a store whose Lease is free because no member has a connection to the broker ("no writer: no member has a connection to the broker"); the member's log and its readiness reason say it, until the CLI's next release
    // INTERIM(v33): a standby beside a live writer of its own release that has stopped answering reads ready, its lag reported and not judged; a roll then replaces the frozen writer (DL 2026-12-23, third round)
    // INTERIM(v33): a standby's readiness reads its store's database only at its start: one that loses that database later reads ready, and takes the Lease, until its seat take is not made for it (M2 4.1.1(a), (d)); it then tries again and gives the Lease back after one lease duration (`taking.rs`)
    // INTERIM(v33): a writer with no connection to the broker, its database and the API server still answering and no server refusing its login, keeps its Lease: nothing is refused on no connection (refused.rs), and a standby with a connection cannot take a Lease that is held; ruled nowhere, a proposal is owed (DL 2026-12-23, "PR 254, a standby's verdict on a task of its own", 6)
    pub(crate) fn ready(&self) -> bool {
        let connection = self.refusals().connection;
        let (not_taking, why) = self.judged();
        let mut said = self.said();
        let why = match (not_taking, said.defers) {
            (None, Defers::NotLooked) => NOT_READY_COUNT_NOT_READ_YET,
            (None, Defers::AnotherCount) => NOT_READY_ANOTHER_COUNT,
            (None, Defers::NotRead) => READY_NOT_READ,
            (None, Defers::NoCountYet) => READY_NO_COUNT,
            _ => why,
        };
        said.ready = [READY, READY_NOT_READ, READY_NO_COUNT].contains(&why);
        if said.logged != Some((why, connection)) {
            said.logged = Some((why, connection));
            let refused = [
                NOT_READY_REFUSED,
                NOT_READY_TAIL_REFUSED,
                NOT_READY_LOGIN_REFUSED,
            ];
            if refused.contains(&why) {
                tracing::warn!(connection, "{why}");
            } else {
                tracing::info!(connection, "{why}");
            }
        }
        said.ready
    }

    /// Whether its verdict last said ready: what a test reads, the
    /// process's own readiness being every test's.
    #[cfg(test)]
    pub(crate) fn is_ready(&self) -> bool {
        self.said().ready
    }
}

/// Whether an ask shows its server took it: answered, or the broker said
/// nobody serves the topic. A server that refuses the publish drops it,
/// and its asker hears nothing.
pub(crate) fn taken<T>(asked: &Result<T, meridian_bus::BusError>) -> bool {
    matches!(asked, Ok(_) | Err(meridian_bus::BusError::NoHandler(_)))
}

/// How often a standby's verdict looks for a connection made again: the
/// bus says one by its number alone, read with no round trip, as
/// [`Asked::refused_past`] waits for it.
const CONNECTION_READ_EVERY: Duration = Duration::from_millis(100);

/// What a verdict has in flight, and what it read of its connection
/// before it began.
type Begun<T> = Pin<Box<dyn Future<Output = (Refusals, T)> + Send>>;

/// Resolves with what `begun` holds, and never while it holds nothing.
async fn done<T>(begun: &mut Option<Begun<T>>) -> (Refusals, T) {
    match begun {
        Some(begun) => begun.await,
        None => std::future::pending().await,
    }
}

/// A standby's verdict on whether it could take its Lease, on a task of
/// its own, one for each time a member of `domain` stands by: it alone
/// says the standby's readiness (DL 2026-12-23, "PR 254, a standby's
/// verdict on a task of its own"). The tail's subscription is made before
/// it starts: the broker answers "held" of a subject nobody subscribed to.
///
/// Each second it says its readiness, begins an ask of its writer where
/// none is out, and asks the broker for the tail where it is not held on
/// this connection and no such asking is out. It says its readiness again
/// as each ends, and awaits nothing else: no record, no database, nothing
/// of the following, whose reads -- up to 5 s each, a read-back of every
/// partition one after another -- stood before each ask while the follow
/// loop made them, a connection made again meanwhile left with no verdict
/// and a lapsed Lease with no taker (the review of c2c7e322..b925dfdd,
/// findings 6 to 8). Readiness is said every second, changed or not:
/// `member.json` carries the lag, and only that writes it.
///
/// A connection made again, found by its number: the ask and the tail's
/// asking that were out are dropped -- neither could say anything of this
/// connection -- and one of each is begun at once on it. Nothing is
/// cleared: what was seen on another connection counts for nothing on this
/// one ([`Asked::not_taking`]).
///
/// It never ends by itself; [`super::standing`] stops it, and waits for it
/// to have stopped, before the member that took the Lease says anything as
/// a writer.
pub(crate) async fn verdict(bus: Arc<Bus>, domain: &'static str, seen: Arc<Asked>) {
    let tail = meridian_changes::every_changes_topic(domain);
    let ask = || -> Begun<bool> {
        let (bus, before) = (Arc::clone(&bus), seen.refusals());
        Box::pin(async move { (before, taken(&super::ask_writer(&bus, domain).await)) })
    };
    // INTERIM(v33): "tail held" is the bus's answer of every server of the broker it reaches, not of the member's own alone: with one server that takes clients and has lost its routes, each check waits up to 5 s there and ends not settled, and a standby whose connection is made in that time stays "tail not held", not ready and taking nothing, though its own server holds its tail; a roll of the broker one server at a time passes an unreachable server over and clears itself; by reading, not run (the review of b925dfdd..19d5d6f6, finding 6, unsure; DL 2026-12-24, "PR 254: what the third review found, ruled", 4)
    let ask_for_the_tail = || -> Begun<Result<(), meridian_bus::BusError>> {
        let (bus, tail, before) = (Arc::clone(&bus), tail.clone(), seen.refusals());
        Box::pin(async move { (before, bus.subscribed_to(&tail).await) })
    };
    let mut asking: Option<Begun<bool>> = None;
    let mut asking_for_the_tail: Option<Begun<Result<(), meridian_bus::BusError>>> = None;
    let mut on = seen.refusals();
    let mut turn = meridian_clock::every(super::ASK_EVERY);
    let mut read = meridian_clock::every(CONNECTION_READ_EVERY);
    loop {
        tokio::select! {
            _ = turn.tick() => {
                // Said first: what the turn begins says nothing yet.
                crate::mark_ready(seen.ready());
                if asking.is_none() {
                    asking = Some(ask());
                }
                if asking_for_the_tail.is_none() && !seen.tail_is_held() {
                    asking_for_the_tail = Some(ask_for_the_tail());
                }
                continue;
            }
            (before, taken) = done(&mut asking) => {
                asking = None;
                seen.asked(before, seen.refusals(), taken);
            }
            (before, held) = done(&mut asking_for_the_tail) => {
                asking_for_the_tail = None;
                let after = seen.refusals();
                match held {
                    Ok(()) => {
                        seen.tail_held(before, after);
                    }
                    // Not settled: asked again at the next turn, and no
                    // refusal (`Asked::refused_past` reads it alike).
                    Err(meridian_bus::BusError::Unsettled { .. }) => {}
                    Err(_) if bus.refused(&tail).subscriptions > 0 => {
                        seen.tail_refused(before, after);
                    }
                    Err(_) => {}
                }
            }
            _ = read.tick() => {
                let now = seen.refusals();
                let said = |of: &Refusals| (of.connection, of.lost, of.login);
                if said(&now) == said(&on) {
                    continue;
                }
                if now.connection != on.connection {
                    asking = Some(ask());
                    asking_for_the_tail = Some(ask_for_the_tail());
                }
                on = now;
            }
        }
        crate::mark_ready(seen.ready());
    }
}

#[cfg(test)]
#[path = "asked_tests.rs"]
mod tests;
