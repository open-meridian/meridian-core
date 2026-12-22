//! A new database timeline raises the epoch (contract v30, stage C; the
//! resilience spec's section 3, approved 2026-11-10; Kafka's KIP-101).
//!
//! A database failover or restore can lose a tail its old primary had
//! committed -- the lake's local commits, an external provider's
//! asynchronous failover, any restore -- and a writer's next commit would
//! then take sequences a follower already applied for other changes. So a
//! writer reads its database's identity -- its system identifier and the
//! timeline it writes on -- and keeps the one it last saw beside its
//! `control` partition's head row (`database_identity`). On a new one it
//! raises the epoch on its partitions' head rows, as a takeover does, and
//! records `WriterTookOver` with that cause, before it commits anything
//! there: a follower that meets the higher epoch reads its last applied
//! change back, and where the record no longer holds it, drops what it
//! applied of the partition and reloads it, so it never holds a change the
//! record does not.
//!
//! What guarantees it is the commit: a token is good in a store database
//! only on the identity it was made good on (M2 3.3, 4.6). A writer holds
//! the two together ([`crate::Fence::presented`]), set by the transaction
//! that raises or adopts and by nothing else, and each commit compares both
//! ([`good_here`]).
//!
//! When it looks: a connection its pool opens on a new identity ([`Watch`],
//! an r2d2 customizer), and a commit refused on one, only bring the look
//! forward; and once as the writer starts, so a restore or a restart on a
//! new timeline is seen too. Every connection the writer takes after a new
//! identity was seen, until a look settles it, looks first
//! ([`Watch::moved`]).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use postgres::GenericClient;

use crate::token::Token;

/// Why a writer raised its epoch on a new database timeline, as its
/// `WriterTookOver` record says (`TAKEOVER_REASON_DATABASE_TIMELINE`).
pub const DATABASE_TIMELINE: &str = "the writer's database is on a new timeline";

/// How many times this process's stores raised their epoch on a new
/// timeline: what the runtime watches to forget what it committed past the
/// record ([`raised`]).
static RAISED: AtomicU64 = AtomicU64::new(0);

/// How many times a store of this process raised its epoch on a new
/// database timeline.
pub fn raised() -> u64 {
    RAISED.load(Ordering::SeqCst)
}

/// What a writer found of its database's identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Timeline {
    /// The first the record has seen: kept, and nothing raised, since
    /// nothing says what came before it. For a writer that holds its token
    /// with the identity it was made good on: a database its take had not
    /// raised yet, raised now under the token it holds, nothing taken again
    /// (M2 4.6).
    First,
    /// The one the record last saw.
    Same,
    /// A new timeline or system identifier: the epoch raised to this, and
    /// the takeover recorded with [`DATABASE_TIMELINE`].
    Moved(u64),
    /// The record's epoch is not this writer's: nothing done; another took
    /// it over, and this one steps down.
    NotMine(u64),
    /// A new timeline, and this writer's seat could not be taken again
    /// through the ownership record (M2 4.6): nothing raised and nothing
    /// settled, so the next look tries again. Why, in words.
    NotRetaken(String),
}

/// What a store answers a commit with while its database is on a new
/// timeline and its writer's seat was not taken again there
/// ([`Timeline::NotRetaken`]): it commits nothing until a look re-takes it.
pub const NOT_RETAKEN: &str = "the database is on a new timeline and this writer's seat was \
     not taken again through the ownership record: it commits nothing there until it is";

/// The database's identity, as an SQL expression: what a statement that
/// locks a head answers beside it (M2 3.3), and [`database_identity`] asks
/// alone. Constant within one write transaction: a server changes its
/// timeline only through recovery, which no write transaction outlives.
pub const IDENTITY: &str = "CASE WHEN pg_is_in_recovery() THEN ''
     ELSE (SELECT system_identifier FROM pg_control_system())::text || '/'
          || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END";

/// The database's identity: its system identifier, and the timeline its
/// current write position is on (the first eight hex digits of its WAL
/// file's name), as `<system identifier>/<timeline>`. Empty on a server in
/// recovery -- a read replica, or a standby not yet promoted -- which has no
/// write position, and where no writer commits.
pub fn database_identity(client: &mut impl GenericClient) -> Result<String, postgres::Error> {
    Ok(client.query_one(&format!("SELECT {IDENTITY}"), &[])?.get(0))
}

/// Whether `identity` is a lower timeline than `than` under one system
/// identifier: an old primary's, which a failover left behind. Two system
/// identifiers have no order.
pub fn lower(identity: &str, than: &str) -> bool {
    match (identity.rsplit_once('/'), than.rsplit_once('/')) {
        // Eight hex digits each, so in order as text.
        (Some((system, timeline)), Some((other, above))) => system == other && timeline < above,
        _ => false,
    }
}

/// What a commit refused for its database's identity says ([`good_here`]).
pub const NOT_GOOD_HERE: &str = "this writer's token was not made good on the timeline its \
     database is on: nothing is committed there until it is raised again";

/// Why a commit is refused though its token compares equal ([`good_here`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotGood {
    /// The connection reached a lower timeline than the one held: dropped
    /// ([`discard`]), and nothing brought forward.
    Older,
    /// Another identity, or none held -- the writer is between its take and
    /// its raise there: the look is brought forward ([`Watch::unsettled`]).
    Look,
}

/// The commit's compare of the database's identity (M2 3.3): the writer's
/// token was made good on `held`, none where nothing raised or adopted it in
/// this database yet, and the statement that locked the head answered `now`.
pub fn good_here(held: Option<&str>, now: &str) -> Result<(), NotGood> {
    match held {
        Some(held) if held == now && !now.is_empty() => Ok(()),
        Some(held) if lower(now, held) => Err(NotGood::Older),
        _ => Err(NotGood::Look),
    }
}

/// End `client`'s own session, so its pool drops the connection rather than
/// hand it out again: one that reached an old primary.
pub fn discard(client: &mut impl GenericClient) {
    let _ = client.execute("SELECT pg_terminate_backend(pg_backend_pid())", &[]);
}

/// What a writer's look finds in one database, and so does (M2 4.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Look {
    /// The identity its token was made good on, and its group's row at that
    /// token.
    Same,
    /// A server in recovery: no writer commits there, nothing is settled.
    InRecovery,
    /// A lower timeline than the one held: the connection is dropped.
    Older,
    /// The group's row is at this token, above this writer's: another
    /// writer took it over, and this one steps down.
    NotMine(Token),
    /// No identity held there: raised under the token held, nothing taken
    /// again.
    Raise,
    /// Another identity, or the group's row below the token or gone, the
    /// raise the failover lost: the seat is taken again through the record,
    /// and raised to that.
    Retake,
}

/// The look's one decision (M2 4.6), for a writer holding `mine`, made good
/// on `held` in this database (none: not raised there yet), of a database
/// now at `now` whose row for the writer's group is at `row`. `seated`
/// where the writer takes its seat through the record: on another identity
/// the record then says whose the seat is. With no record to ask, a higher
/// row is all there is to say another writer took it.
pub fn look(mine: Token, held: Option<&str>, now: &str, row: Option<Token>, seated: bool) -> Look {
    if now.is_empty() {
        return Look::InRecovery;
    }
    // A writer that asks no record mints its own epochs, and never a
    // generation: at one the record's stamp moved on, its epoch still names
    // it on another identity.
    let another = held.is_some_and(|held| held != now);
    let above = row.filter(|row| {
        if another && !seated {
            row.epoch > mine.epoch
        } else {
            *row > mine
        }
    });
    match (held, above) {
        (Some(held), _) if lower(now, held) => Look::Older,
        _ if another && seated => Look::Retake,
        (_, Some(row)) => Look::NotMine(row),
        (None, None) => Look::Raise,
        (Some(held), None) if held == now && row == Some(mine) => Look::Same,
        (Some(_), None) => Look::Retake,
    }
}

/// Count a raise on a new timeline ([`raised`]).
pub fn count_raised() {
    RAISED.fetch_add(1, Ordering::SeqCst);
}

/// A store's pool's watch on its database's identity: each connection the
/// pool opens reads it, and one unlike the last seen marks the timeline
/// moved, for the writer to look before it uses a connection. It brings the
/// look forward and no more: what a commit is held to is the identity its
/// token was made good on ([`good_here`]).
#[derive(Debug, Default)]
pub struct Watch {
    met: Mutex<Met>,
    /// Held while a writer follows the timeline: one at a time, so a look
    /// and a connection's raise never read each other's raise as another
    /// writer's (CI 42958602978: the street's writer stepped down so).
    following: Mutex<()>,
}

#[derive(Debug, Default)]
struct Met {
    /// The identity a look last settled on, or the first met.
    seen: Option<String>,
    /// Each identity unlike it that a connection met and no look settled,
    /// with its number among those met: every connection taken meanwhile
    /// looks, one at a time, never only the first (M2 4.6; review-b1-pr2
    /// A-F4, B-1).
    unlike: Vec<(String, u64)>,
    /// How many were met, and how many had been when the look now held
    /// began: a look settles only what it saw, never a newer identity met
    /// while it looked.
    count: u64,
    looked_from: u64,
    /// A look that did not settle, or a commit refused on a new identity.
    unsettled: bool,
}

impl Watch {
    fn met(&self) -> std::sync::MutexGuard<'_, Met> {
        self.met.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Follow the timeline alone: the writer's look and each connection's
    /// raise one after the other.
    pub fn alone(&self) -> std::sync::MutexGuard<'_, ()> {
        let held = self
            .following
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        let mut met = self.met();
        met.looked_from = met.count;
        held
    }

    /// Whether a connection opened since the identity was last settled saw
    /// a new one, or a commit was refused on one: answered so until a look
    /// settles it, so every connection taken meanwhile looks (waiting on the
    /// look in progress, [`Self::alone`]).
    pub fn moved(&self) -> bool {
        let met = self.met();
        met.unsettled || !met.unlike.is_empty()
    }

    /// The identity connections are held to: the one a look last settled
    /// on, or the first this process met. None before any was.
    #[cfg(test)]
    fn held_to(&self) -> Option<String> {
        self.met().seen.clone().filter(|held| !held.is_empty())
    }

    /// The identity a writer settled on, its look held ([`Self::alone`]):
    /// what later connections are held to. It settles each lower timeline
    /// under its system identifier with it, and never a higher one, whenever
    /// that was met; of another system identifier, those met before the
    /// look. An empty one, a server in recovery's, settles nothing: what was
    /// settled before stays, and where nothing was, the first identity met
    /// after it is looked at.
    pub fn settled(&self, identity: &str) {
        let mut met = self.met();
        if identity.is_empty() {
            met.seen.get_or_insert_default();
            return;
        }
        let from = met.looked_from;
        met.unlike.retain(|(other, number)| {
            other != identity
                && !lower(other, identity)
                && (lower(identity, other) || *number > from)
        });
        met.seen = Some(identity.to_string());
        met.unsettled = false;
    }

    /// The identity is not settled -- a look that could not, or a commit
    /// refused on one ([`NotGood::Look`]): the next connection taken looks.
    pub fn unsettled(&self) {
        self.met().unsettled = true;
    }

    /// A connection opened, `identity` its database's; empty from a server
    /// in recovery, where no writer commits. Whether it may be used: one on
    /// a lower timeline than the one held to is an old primary's, and marks
    /// nothing.
    pub fn opened(&self, identity: &str) -> bool {
        if identity.is_empty() {
            return true;
        }
        let mut met = self.met();
        match met.seen.clone() {
            None => met.seen = Some(identity.to_string()),
            Some(held) if held == identity => {}
            Some(held) if lower(identity, &held) => {
                tracing::warn!(
                    held,
                    met = identity,
                    "a connection reached the database on an older timeline than the one held: dropped"
                );
                return false;
            }
            Some(held) => {
                tracing::warn!(
                    was = held,
                    now = identity,
                    "a connection reached the database on a new timeline: the writer raises its epoch before it commits there"
                );
                met.count += 1;
                let number = met.count;
                met.unlike.retain(|(other, _)| other != identity);
                met.unlike.push((identity.to_string(), number));
            }
        }
        true
    }
}

/// The pool's half of the watch: each connection it opens reads its
/// database's identity. One that cannot is refused, and the pool opens
/// another; so is one on a lower timeline than the one held to
/// ([`Watch::opened`]). A server's in recovery is accepted and marks nothing, though
/// that server may be promoted under it: the writer's next look sees it.
#[derive(Debug)]
pub struct Watching(pub std::sync::Arc<Watch>);

impl r2d2::CustomizeConnection<postgres::Client, postgres::Error> for Watching {
    fn on_acquire(&self, client: &mut postgres::Client) -> Result<(), postgres::Error> {
        let identity = database_identity(client)?;
        if self.0.opened(&identity) {
            return Ok(());
        }
        // Refused as the driver refuses one, for the pool to drop it.
        client.batch_execute(
            "DO $older$ BEGIN RAISE EXCEPTION
                'the connection reached an older timeline than the one this writer holds';
             END $older$",
        )
    }
}

/// Follow the database's timeline in `tx`, against the identity the record
/// keeps in `head`'s `control` row (`database_identity`), for a writer at
/// epoch `mine`: kept where it is the first, nothing where it is the same,
/// and where it is new, `raise` called in the same transaction -- which
/// raises the epoch, records the takeover and answers the token raised to
/// -- and the new identity kept. `control` names the control row's key
/// column value. The caller commits.
///
/// With what it found and the identity, the token the raise answered,
/// whole, where it raised: what the writer adopts, both parts from the one
/// place (review-b1-pr2-r2 R9; M2 2.3) -- never the raise's epoch beside a
/// generation read somewhere else.
pub fn follow(
    tx: &mut postgres::Transaction<'_>,
    head: &str,
    control: &str,
    mine: u64,
    raise: impl FnOnce(&mut postgres::Transaction<'_>) -> Result<Token, postgres::Error>,
) -> Result<(Timeline, String, Option<Token>), postgres::Error> {
    let identity = database_identity(tx)?;
    if identity.is_empty() {
        // In recovery: no writer commits here, and nothing is settled.
        return Ok((Timeline::Same, identity, None));
    }
    // As it was, with no lock: the same, as it nearly always is, takes none.
    let seen = tx.query_one(
        &format!("SELECT epoch, database_identity FROM {head} WHERE partition = $1"),
        &[&control],
    )?;
    if seen.get::<_, i64>(0) as u64 == mine && seen.get::<_, String>(1) == identity {
        return Ok((Timeline::Same, identity, None));
    }
    let row = tx.query_one(
        &format!("SELECT epoch, database_identity FROM {head} WHERE partition = $1 FOR UPDATE"),
        &[&control],
    )?;
    let epoch = row.get::<_, i64>(0) as u64;
    let kept: String = row.get(1);
    if epoch != mine {
        return Ok((Timeline::NotMine(epoch), identity, None));
    }
    if kept == identity {
        return Ok((Timeline::Same, identity, None));
    }
    let (found, raised) = if kept.is_empty() {
        (Timeline::First, None)
    } else {
        let token = raise(tx)?;
        RAISED.fetch_add(1, Ordering::SeqCst);
        (Timeline::Moved(token.epoch), Some(token))
    };
    tx.execute(
        &format!("UPDATE {head} SET database_identity = $1 WHERE partition = $2"),
        &[&identity, &control],
    )?;
    Ok((found, identity, raised))
}

/// Whether the database is on another timeline than the one `head`'s
/// `control` row keeps, for the writer at `mine`: read with no lock and no
/// transaction, before a writer holding its seat through the record takes
/// it again there (M2 4.6) -- the record is never called inside the store's
/// transaction. Not where the identity is the first kept, where the row's
/// epoch is another writer's, or on a server in recovery.
pub fn moved_from(
    client: &mut impl GenericClient,
    head: &str,
    control: &str,
    mine: u64,
) -> Result<bool, postgres::Error> {
    let identity = database_identity(client)?;
    if identity.is_empty() {
        return Ok(false);
    }
    let seen = client.query_one(
        &format!("SELECT epoch, database_identity FROM {head} WHERE partition = $1"),
        &[&control],
    )?;
    let kept: String = seen.get(1);
    Ok(seen.get::<_, i64>(0) as u64 == mine && !kept.is_empty() && kept != identity)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_look_at_a_server_in_recovery_settles_nothing() {
        let watch = Watch::default();
        watch.opened("1/00000001");
        watch.opened("1/00000002");
        {
            let _alone = watch.alone();
            watch.settled("");
        }
        assert!(watch.moved(), "every connection taken still looks");
        assert_eq!(
            watch.held_to().as_deref(),
            Some("1/00000001"),
            "the identity last settled on is not forgotten"
        );
    }

    #[test]
    fn the_first_identity_met_after_a_look_in_recovery_is_looked_at() {
        let watch = Watch::default();
        watch.opened("");
        {
            let _alone = watch.alone();
            watch.settled("");
        }
        assert_eq!(watch.held_to(), None, "none is known yet");
        watch.opened("1/00000002");
        assert!(watch.moved(), "never taken for the one looked at before");
        {
            let _alone = watch.alone();
            watch.settled("1/00000002");
        }
        assert!(!watch.moved());
        assert_eq!(watch.held_to().as_deref(), Some("1/00000002"));
    }

    #[test]
    fn a_connection_to_a_new_identity_marks_the_timeline_moved_until_a_look_settles_it() {
        let watch = Watch::default();
        watch.opened("1/00000001");
        assert!(!watch.moved(), "the first is settled, nothing moved");
        watch.opened("1/00000001");
        assert!(!watch.moved());
        watch.opened("1/00000002");
        assert!(watch.moved());
        assert!(
            watch.moved(),
            "still moved: every connection taken looks until a look settles it (A-F4, B-1)"
        );
        {
            let _alone = watch.alone();
            watch.settled("1/00000002");
        }
        assert!(!watch.moved());
        watch.opened("1/00000002");
        assert!(!watch.moved());
        // A newer identity met while a look held is not settled by it.
        let alone = watch.alone();
        watch.opened("1/00000003");
        watch.settled("1/00000002");
        drop(alone);
        assert!(
            watch.moved(),
            "the identity met while it looked is looked at again"
        );
    }

    /// One system identifier's timelines in order: a connection to one
    /// lower than the one settled is the old primary's, and says nothing
    /// new. Before, it marked the timeline moved with nothing to settle it.
    #[test]
    fn a_late_connection_to_a_lower_timeline_marks_nothing() {
        let watch = Watch::default();
        watch.opened("1/00000001");
        watch.opened("1/00000002");
        {
            let _alone = watch.alone();
            watch.settled("1/00000002");
        }
        watch.opened("1/00000001");
        assert!(!watch.moved(), "nothing to look at");
        assert_eq!(watch.held_to().as_deref(), Some("1/00000002"));
        // Another system identifier's is not lower: it is another database.
        watch.opened("2/00000001");
        assert!(watch.moved());
    }

    /// Three timelines met out of order: a look that settles the second
    /// leaves the third to be looked at, though it was met before it.
    #[test]
    fn a_timeline_met_before_a_lower_one_is_still_looked_at() {
        let watch = Watch::default();
        watch.opened("1/00000001");
        watch.opened("1/00000003");
        watch.opened("1/00000002");
        {
            let _alone = watch.alone();
            watch.settled("1/00000002");
        }
        assert!(watch.moved(), "the third is not settled by the second");
        {
            let _alone = watch.alone();
            watch.settled("1/00000003");
        }
        assert!(!watch.moved());
    }

    fn at(generation: u32, epoch: u64) -> Token {
        Token { generation, epoch }
    }

    const ONE: &str = "1/00000001";
    const TWO: &str = "1/00000002";
    const OTHER: &str = "2/00000001";

    #[test]
    fn a_token_is_good_only_on_the_identity_it_was_made_good_on() {
        assert_eq!(good_here(Some(ONE), ONE), Ok(()));
        assert_eq!(good_here(Some(ONE), TWO), Err(NotGood::Look));
        assert_eq!(good_here(Some(ONE), OTHER), Err(NotGood::Look));
        assert_eq!(good_here(Some(TWO), ONE), Err(NotGood::Older));
        assert_eq!(good_here(None, ONE), Err(NotGood::Look), "not raised there");
        assert_eq!(good_here(Some(""), ""), Err(NotGood::Look), "in recovery");
    }

    #[test]
    fn a_look_decides_from_the_pair_held_and_the_groups_row() {
        let mine = at(1, 41);
        let seen = |held, now, row| look(mine, held, now, row, true);
        // The identity held: the whole tokens compared.
        assert_eq!(seen(Some(ONE), ONE, Some(mine)), Look::Same);
        for above in [at(1, 42), at(2, 7)] {
            assert_eq!(seen(Some(ONE), ONE, Some(above)), Look::NotMine(above));
            // None held: another took it before this one raised there.
            assert_eq!(seen(None, ONE, Some(above)), Look::NotMine(above));
            // Another identity: the record says whose the seat is; with
            // none to ask, the row does.
            assert_eq!(seen(Some(ONE), TWO, Some(above)), Look::Retake);
        }
        let sole = |now, row| look(mine, Some(ONE), now, Some(row), false);
        assert_eq!(sole(TWO, at(1, 42)), Look::NotMine(at(1, 42)));
        assert_eq!(sole(TWO, at(2, 41)), Look::Retake, "its own epoch");
        assert_eq!(sole(ONE, at(2, 41)), Look::NotMine(at(2, 41)));
        // A lower row, or none, is a raise the failover lost -- or, where
        // no identity is held, ordinary.
        for lost in [Some(at(1, 7)), None] {
            assert_eq!(seen(Some(ONE), ONE, lost), Look::Retake);
            assert_eq!(seen(Some(ONE), TWO, lost), Look::Retake);
            assert_eq!(seen(None, ONE, lost), Look::Raise);
        }
        assert_eq!(seen(Some(ONE), TWO, Some(mine)), Look::Retake);
        assert_eq!(seen(Some(TWO), ONE, Some(mine)), Look::Older);
        assert_eq!(seen(Some(ONE), "", Some(mine)), Look::InRecovery);
    }
}
