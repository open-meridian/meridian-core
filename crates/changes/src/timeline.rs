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
//! When it looks: on every connection its pool opens ([`Watch`], an r2d2
//! customizer), so a reconnect after a failover is seen before the
//! connection is used; and once as the writer starts, so a restore or a
//! restart on a new timeline is seen too. Every connection the writer takes
//! after a new identity was seen, until a look settles it, looks first
//! ([`Watch::moved`]).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
    /// nothing says what came before it.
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

/// The database's identity: its system identifier, and the timeline its
/// current write position is on (the first eight hex digits of its WAL
/// file's name), as `<system identifier>/<timeline>`. Empty on a server in
/// recovery -- a read replica, or a standby not yet promoted -- which has no
/// write position, and where no writer commits.
pub fn database_identity(client: &mut impl GenericClient) -> Result<String, postgres::Error> {
    Ok(client
        .query_one(
            "SELECT CASE WHEN pg_is_in_recovery() THEN ''
                    ELSE (SELECT system_identifier FROM pg_control_system())::text || '/'
                         || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END",
            &[],
        )?
        .get(0))
}

/// A store's pool's watch on its database's identity: each connection the
/// pool opens reads it, and one unlike the last seen marks the timeline
/// moved, for the writer to raise its epoch before it uses a connection.
#[derive(Debug, Default)]
pub struct Watch {
    seen: Mutex<Option<String>>,
    /// Set from a new identity's first sighting until a look settles it:
    /// every connection taken meanwhile looks, one at a time, never only
    /// the first (M2 4.6; review-b1-pr2 A-F4, B-1).
    moved: AtomicBool,
    /// How many connections met an identity unlike the one seen, and how
    /// many had when the look now held began: a look settles only what it
    /// saw, never a newer identity met while it looked.
    met: AtomicU64,
    looked_from: AtomicU64,
    /// Held while a writer follows the timeline: one at a time, so a look
    /// and a connection's raise never read each other's raise as another
    /// writer's (CI 42958602978: the street's writer stepped down so).
    following: Mutex<()>,
}

impl Watch {
    /// Follow the timeline alone: the writer's look and each connection's
    /// raise one after the other.
    pub fn alone(&self) -> std::sync::MutexGuard<'_, ()> {
        let held = self
            .following
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        self.looked_from
            .store(self.met.load(Ordering::SeqCst), Ordering::SeqCst);
        held
    }

    /// Whether a connection opened since the identity was last settled saw
    /// a new one: answered so until a look settles it, so every connection
    /// taken meanwhile looks (waiting on the look in progress, [`Self::alone`])
    /// and none is handed out on the new timeline before the look decides.
    pub fn moved(&self) -> bool {
        self.moved.load(Ordering::SeqCst)
    }

    /// The identity connections are held to: the one a look last settled
    /// on, or the first this process met. None before any was.
    pub fn held_to(&self) -> Option<String> {
        let held = self.seen.lock().expect("watch poisoned").clone();
        held.filter(|held| !held.is_empty())
    }

    /// The identity a writer settled on, its look held ([`Self::alone`]):
    /// what later connections are held to. Moved no more, unless a
    /// connection met another identity while it looked. An empty one, a
    /// server in recovery's, settles nothing: what was settled before is
    /// what the next look compares with, and where nothing was, the first
    /// identity met after it is looked at.
    pub fn settled(&self, identity: &str) {
        let mut seen = self.seen.lock().expect("watch poisoned");
        if identity.is_empty() {
            seen.get_or_insert_default();
            return;
        }
        *seen = Some(identity.to_string());
        if self.met.load(Ordering::SeqCst) == self.looked_from.load(Ordering::SeqCst) {
            self.moved.store(false, Ordering::SeqCst);
        }
    }

    /// The identity could not be settled: the next connection taken looks
    /// again.
    pub fn unsettled(&self) {
        self.moved.store(true, Ordering::SeqCst);
    }

    /// A connection opened, `identity` its database's; empty from a server
    /// in recovery, where no writer commits.
    pub fn opened(&self, identity: &str) {
        if identity.is_empty() {
            return;
        }
        let mut seen = self.seen.lock().expect("watch poisoned");
        match seen.as_deref() {
            None => *seen = Some(identity.to_string()),
            Some(held) if held == identity => {}
            Some(held) => {
                tracing::warn!(
                    was = held,
                    now = identity,
                    "a connection reached the database on a new timeline: the writer raises its epoch before it commits there"
                );
                self.met.fetch_add(1, Ordering::SeqCst);
                self.moved.store(true, Ordering::SeqCst);
            }
        }
    }
}

/// The pool's half of the watch: each connection it opens reads its
/// database's identity. One that cannot is refused, and the pool opens
/// another. A server's in recovery is accepted and marks nothing, though
/// that server may be promoted under it: the writer's next look sees it.
#[derive(Debug)]
pub struct Watching(pub std::sync::Arc<Watch>);

impl r2d2::CustomizeConnection<postgres::Client, postgres::Error> for Watching {
    fn on_acquire(&self, client: &mut postgres::Client) -> Result<(), postgres::Error> {
        let identity = database_identity(client)?;
        self.0.opened(&identity);
        Ok(())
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
}
