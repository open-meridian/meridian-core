//! The book in Postgres, behind the same trait the in-memory store answers.
//!
//! Synchronous, as the street store is: the bus runs request handlers on a
//! blocking pool already.
//!
//! # One writer per partition
//!
//! Every command takes its account's partition lock -- an advisory lock for
//! the transaction, then the partition head's row -- before it reads the
//! account's journal, so two commands on one partition are decided one after
//! the other, each against what the other journalled, and a rolling update
//! running two `meridian-bor` processes still has one writer per partition
//! at a time (W9.8). The head's row is moved in the same transaction, so a
//! rollback takes its numbers back with it: no holes.
//!
//! # The journal is the record
//!
//! A command is decided against the account replayed from its journal, never
//! against a projection; the projections are written beside the entry, read
//! by the reads, and rebuilt from the journal whole by [`Store::rebuild`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use meridian_changes::groups::Groups;
use meridian_changes::transaction;
use postgres::{GenericClient, Row, Transaction};
use prost::Message;
use r2d2_postgres::PostgresConnectionManager;

use meridian_domain::v1::{
    AccountAttributes, AccountFigures, BookPosition, Break, BreakState, ChangeCause, EntryMeta,
};

use crate::book::{agreement_key, Book, Changes};
use crate::group_commit::{Command, Decider, Lane, Pending};
use crate::journal::{Body, Entry};
use crate::migrations;
use crate::order_reads;
use crate::reads;
use crate::store::{
    first_partition_of, Acted, AttributesRead, BreaksRead, Committed, Decide, Decided, FiguresRead,
    HistoryRead, InstructionsRead, LocatesRead, Mark, OrdersPage, OrdersRead, Page, PositionsRead,
    Record, Result, Scope, Store, StoreError, CONTROL_PARTITION, FIRST_PARTITION,
};

mod conservation;
mod look;
mod placing;
mod seed;
pub use conservation::{conservation_is_on, conservation_once};
pub use seed::SeedHeld;

thread_local! {
    /// Whether a read on this thread is to say the heads of its own snapshot
    /// (contract v30, stage C2; the resilience spec's section 5): a record
    /// read on a read replica, stamped from the snapshot it answered from.
    static STAMPING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The heads its snapshots read, the lowest of each where it took more
    /// than one.
    static SNAPSHOT_HEADS: std::cell::RefCell<Option<Mark>> = const { std::cell::RefCell::new(None) };
    /// This database's share of a read of every account that fans out over
    /// several databases ([`answering_for`]).
    static WRITTEN_HERE: std::cell::RefCell<Option<Share>> = const { std::cell::RefCell::new(None) };
}

/// A database's share of a read of every account over several databases
/// (step 3d; the review's C5): the accounts placed in the partitions it
/// writes, but those it is told to leave to another, and the accounts it
/// is told to answer for besides -- an account between its move's close and
/// its open, whose close here names a target that holds nothing of it yet,
/// read here at its source and left out at its target (m9).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Share {
    /// The partitions this database writes.
    pub partitions: Vec<String>,
    /// Accounts answered here besides: closed here toward a database that
    /// has not opened them.
    pub also: Vec<String>,
    /// Accounts placed in a partition written here left out: another
    /// database answers for them.
    pub not: Vec<String>,
}

/// `read` on this thread answering only the accounts of `share` -- those
/// placed in the partitions this database writes -- in a read of every
/// account over several databases (step 3d; the review's C5): each
/// partition's accounts from the database writing it, so none is read
/// twice, a move's copy in another database included, even for the moment
/// of a switch; and an account between its close and its open from its
/// source, so none is missed (m9).
pub fn answering_for<T>(share: &Share, read: impl FnOnce() -> T) -> T {
    struct Restore(Option<Share>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let before = self.0.take();
            WRITTEN_HERE.with(|written| *written.borrow_mut() = before);
        }
    }
    let _restore = Restore(WRITTEN_HERE.with(|written| written.replace(Some(share.clone()))));
    read()
}

/// `values` as a SQL text array's literal.
fn text_array(values: &[String]) -> String {
    format!(
        "ARRAY[{}]::text[]",
        values
            .iter()
            .map(|value| format!("'{}'", value.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",")
    )
}

/// A read's condition on `column`, an account: in this database's share,
/// under [`answering_for`]; nothing otherwise. In the read's own statement,
/// so its rows and their placements are one snapshot.
fn written_here(column: &str) -> String {
    WRITTEN_HERE.with(|written| match &*written.borrow() {
        None => String::new(),
        Some(share) => {
            let mut placed = format!(
                "{column} IN (SELECT account_id FROM book_account WHERE partition = ANY({}))",
                text_array(&share.partitions)
            );
            if !share.not.is_empty() {
                placed = format!("({placed} AND {column} <> ALL({}))", text_array(&share.not));
            }
            if !share.also.is_empty() {
                placed = format!("({placed} OR {column} = ANY({}))", text_array(&share.also));
            }
            format!("AND {placed}")
        }
    })
}

/// The next reads on this thread each answer from one repeatable-read
/// snapshot and say its partitions' head rows ([`snapshot_heads`]): a read
/// replica's record read (contract v30, stage C2; the resilience spec's
/// section 5). Its watermark is then exact, with no write position mapped:
/// the head rows replicate with the entries, as the lake's do.
pub fn stamp_from_snapshot() {
    STAMPING.with(|stamping| stamping.set(true));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take());
}

/// The heads the reads since [`stamp_from_snapshot`] answered from, each the
/// lowest any of them read; none where none read any. Stops the stamping.
pub fn snapshot_heads() -> Option<Mark> {
    STAMPING.with(|stamping| stamping.set(false));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take())
}

fn stamping() -> bool {
    STAMPING.with(std::cell::Cell::get)
}

/// In a read's repeatable-read transaction: every partition's head row from
/// the same snapshot the read answers from, kept for [`snapshot_heads`].
fn note_snapshot(tx: &mut Transaction<'_>) -> Result<()> {
    let heads = heads_of(tx)?;
    SNAPSHOT_HEADS.with(|noted| {
        let mut noted = noted.borrow_mut();
        let noted = noted.get_or_insert_with(Mark::new);
        for (partition, head) in heads {
            let at = noted.entry(partition).or_insert(head);
            *at = (*at).min(head);
        }
    });
    Ok(())
}

type Pool = r2d2::Pool<PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;
type Connection =
    r2d2::PooledConnection<PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;

/// Names the schema lock: distinct from every other store's.
const SCHEMA_LOCK: i64 = 0x626f_6f6b_0000_0001_u64 as i64;

/// The partition locks' space: a partition's lock is this with the
/// partition's hash in its low half.
const PARTITION_LOCKS: i64 = 0x626f_6f6b_0000_0000_u64 as i64;

pub struct PostgresStore {
    pool: Pool,
    /// How many entries an account's journal grows by between snapshots
    /// (contract v25, W9.10; the chart's `bor.snapshotInterval`).
    snapshot_interval: u64,
    /// The epoch this writer's commands commit under (step 3a).
    fence: meridian_changes::Fence,
    /// Its database's identity as its connections found it (contract v30,
    /// stage C): a new timeline raises the epoch before a command there.
    watch: std::sync::Arc<meridian_changes::timeline::Watch>,
    /// Each partition's lane: the commands waiting for its transaction in
    /// flight (step 3d, group commit).
    lanes: Mutex<HashMap<String, Arc<Lane>>>,
    /// The partition each account was last found in.
    placed: Mutex<HashMap<String, String>>,
    /// The partition the record named for an account where this member's
    /// view of it is the record's word, read on a miss (M2 4.5): a close
    /// that says the account left it is checked against the record once.
    record_named: Mutex<HashMap<String, String>>,
    /// Told of each batch's commits, in their order, once it commits.
    committed: Mutex<Option<Committed>>,
    /// Its writer group and the book's count (step 3d; section 6.3): the
    /// partitions it may commit to, and those it raises the epoch of.
    groups: meridian_changes::groups::Groups,
    /// One adoption at once where it may raise the epoch (several groups,
    /// or one group's writer at its start).
    adopting: Mutex<()>,
    /// Its count of partitions (step 3d; `bor.partitions`): where a new
    /// account is placed.
    partitions: u32,
    /// Every database's store, this one's among them, where the book has
    /// several (step 3d; section 6.4): where an account placed in another
    /// database is found.
    databases: std::sync::OnceLock<Vec<std::sync::Weak<PostgresStore>>>,
    /// The partitions this store, its group's home database, found no other
    /// database holding further on under its group (step 3d; ruled
    /// 2026-11-14): written here from then on, never asked again.
    home_settled: Mutex<std::collections::BTreeSet<String>>,
    /// The component its writer's seat is re-taken as on a new database
    /// timeline (M2 4.6; `meridian_changes::seat::retake_of`): `bor`.
    retakes_as: &'static str,
    /// How many times a read asked this database a partition's head before
    /// its answer ([`Self::head_at`]): what a test counts.
    head_asks: std::sync::atomic::AtomicU64,
    /// The ownership record its accounts are placed and looked up in (M2
    /// 4.5), where its writer holds a seat there.
    placing: std::sync::OnceLock<placing::Placing>,
}

/// How long a read waits for a connection to ask a database a partition's
/// head, where it is not the database the read is sent to
/// ([`PostgresStore::head_at`]): a constant, short beside the pool's own
/// 30 s, so a database out of reach holds no read of a partition another
/// writes that long (the review of 2026-11-23, finding 4).
const HEAD_CHECKOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a move's open ([`PostgresStore::open_at`]) may sit idle in its
/// transaction each time it does, and how long it may wait for a lock: 1 s
/// each. From its read to its commit the open holds the row that keeps its
/// group's epoch (`group_epoch_held`), which that group's takeover waits
/// for with the control head held, every other takeover in the database
/// behind it (the re-review of b496c411, finding 2).
///
/// A frozen mover, which stops once: the row is held 2 s at most -- 1 s
/// waiting for the partition's head, then 1 s idle, when the database ends
/// its session. A takeover has 10 s, 6 s of them the lease (scales-out
/// section 3), so 4 s for its transaction, the tail and the client's
/// retry: a frozen mover takes 2 s of them at most, 1 s where the takeover
/// already waits (nothing then holds the head against the open for long:
/// each that would takes the control head first).
///
/// A mover slow but live is not held to that. The open's session is idle
/// in its transaction three times with the row held -- before its write,
/// between the write's two round trips, and before its commit -- and the
/// database bounds each, not their sum: 3 s idle and 1 s waiting, 4 s at
/// most. That still leaves a takeover 1 s of a serving statement's 5 s
/// ([`meridian_changes::serving::STATEMENT_TIMEOUT`]) for the takeovers
/// queued before it, so none is cancelled waiting (the review of df147bbd,
/// findings 1 and 2: at 2 s, three such waits passed the 5 s).
const OPEN_BOUND: std::time::Duration = std::time::Duration::from_secs(1);
/// The times an open's session is idle in its transaction, its group's row
/// held.
const OPEN_IDLE_WINDOWS: u128 = 3;
const _: () = assert!(
    OPEN_IDLE_WINDOWS * OPEN_BOUND.as_millis() + OPEN_BOUND.as_millis() + 1_000
        <= meridian_changes::serving::STATEMENT_TIMEOUT.as_millis()
);

impl PostgresStore {
    pub fn connect(url: &str, pool_size: u32) -> Result<Self> {
        // INTERIM(v32): no notice handler is installed, so a COMMIT whose wait for the standby was cancelled warns unseen and the entry committed here alone is acknowledged (the record-store spec's section 13, row 5), until v32 item 2's own connection driver reads it
        let config = meridian_changes::database_config(url).map_err(unavailable)?;
        let manager = PostgresConnectionManager::new(
            config,
            meridian_changes::tls::database_tls().map_err(unavailable)?,
        );
        let watch = std::sync::Arc::new(meridian_changes::timeline::Watch::default());
        let pool = meridian_changes::pool(pool_size)
            .connection_customizer(Box::new(meridian_changes::timeline::Watching(
                std::sync::Arc::clone(&watch),
            )))
            .build(manager)
            .map_err(unavailable)?;
        Ok(Self {
            pool,
            snapshot_interval: crate::snapshot::DEFAULT_INTERVAL,
            fence: meridian_changes::Fence::new(),
            watch,
            lanes: Mutex::default(),
            placed: Mutex::default(),
            record_named: Mutex::default(),
            committed: Mutex::default(),
            groups: meridian_changes::groups::Groups::one(),
            adopting: Mutex::new(()),
            partitions: 1,
            databases: std::sync::OnceLock::new(),
            home_settled: Mutex::default(),
            head_asks: Default::default(),
            retakes_as: "bor",
            placing: std::sync::OnceLock::new(),
        })
    }

    /// The same store, its seat re-taken as `component` on a new database
    /// timeline: what a test registers its own re-take under, apart from
    /// every other test's.
    #[doc(hidden)]
    pub fn retaking_as(mut self, component: &'static str) -> Self {
        self.retakes_as = component;
        self
    }

    /// Hold no token and no identity of a take from here
    /// ([`meridian_changes::Fence::forget_taken`]): what this store does
    /// where its member's attempt at a seat did not come through (the
    /// take-over's rule A). Under the watch's own exclusion, so no look at
    /// the timeline reads a fence half dropped, and none in flight re-takes
    /// after it.
    pub(crate) fn forget_taken(&self) {
        let _alone = self.watch.alone();
        self.fence.forget_taken();
    }

    /// The store's watch on its database's identity: what a test marks
    /// moved, as a connection reaching a new timeline does.
    #[doc(hidden)]
    pub fn timeline_watch(&self) -> &meridian_changes::timeline::Watch {
        &self.watch
    }

    /// The same store, placing new accounts over `count` partitions (step
    /// 3d; section 6.3).
    pub fn with_partitions(mut self, count: u32) -> Self {
        self.partitions = count.max(1);
        self
    }

    /// Whether the migrate has stamped the record's generation on this
    /// database's rows ([`Self::stamp_generation`], one transaction): its
    /// control head past generation 0. What a writer told the record waits
    /// for before it adopts, or raises by itself, in any of its databases
    /// (M2 2.5, 3.1; debug-245-r7): one that did at generation 0 was
    /// refused by its own rows once the stamp landed under it. Read on a
    /// connection as the pool gives it: a look that raises nothing.
    pub fn stamped(&self) -> Result<bool> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        let generation: i32 = conn
            .query_one(
                "SELECT generation FROM book_partition_head WHERE partition = 'control'",
                &[],
            )
            .map_err(unavailable)?
            .get(0);
        Ok(generation > 0)
    }

    /// Stamp every head and writer-group row still at generation 0
    /// (absent) with the record's `generation`, epochs unchanged: the
    /// migrate's, once it has seeded the seats (M2 2.5, 3.1; the CTO's check
    /// of 2026-12-13). A row a takeover or a restore stamped is left alone.
    /// Each takeover's row with them (R4, ruled 2026-12-13): a takeover is
    /// looked up by its token, so one left at 0 beside heads at the
    /// record's generation would be found by none of them.
    pub fn stamp_generation(&self, generation: u32) -> Result<u64> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        let generation = i32::try_from(generation).unwrap_or(i32::MAX);
        transaction::write(&mut conn, unavailable, |tx| {
            let heads = tx
                .execute(
                    "UPDATE book_partition_head SET generation = $1 WHERE generation = 0",
                    &[&generation],
                )
                .map_err(unavailable)?;
            let rows = tx
                .execute(
                    "UPDATE book_writer_group SET generation = $1 WHERE generation = 0",
                    &[&generation],
                )
                .map_err(unavailable)?;
            let took = tx
                .execute(
                    "UPDATE book_writer_took_over AS took SET generation = $1
                      WHERE generation = 0
                        AND NOT EXISTS (SELECT 1 FROM book_writer_took_over AS stamped
                                         WHERE stamped.generation = $1
                                           AND stamped.epoch = took.epoch)",
                    &[&generation],
                )
                .map_err(unavailable)?;
            Ok(heads + rows + took)
        })
    }

    /// Each of `P0` to `P<count-1>`'s head row made where it is not, at the
    /// control partition's epoch, as `migrate` makes them for
    /// `bor.partitions` (step 3d; section 6.3). Lowering the count removes
    /// none: the CLI's upgrade preflight refuses it.
    pub fn make_partitions(&self, count: u32) -> Result<usize> {
        let mut conn = self.conn()?;
        let names: Vec<String> = (0..count.max(1))
            .map(crate::store::partition_named)
            .collect();
        transaction::write(&mut conn, unavailable, |tx| {
            // The control head held while the heads are made at its epoch, as a
            // move's open holds its group's (`group_epoch_held`): a takeover
            // either waits and reads the heads made, or commits first and they
            // are made at the epoch it raised (the review of 6ff9564e, finding
            // 4: made at the epoch before it, at one group its writer was
            // refused on them). The lock order (`raise`): the control
            // head, step 1, then the heads made, step 3.
            tx.execute(
                "SELECT 1 FROM book_partition_head WHERE partition = $1 FOR SHARE",
                &[&CONTROL_PARTITION],
            )
            .map_err(unavailable)?;
            let made = tx
                .execute(
                    "INSERT INTO book_partition_head (partition, sequence, epoch)
                     SELECT p, 0, (SELECT epoch FROM book_partition_head WHERE partition = 'control')
                       FROM unnest($1::text[]) AS p
                     ON CONFLICT (partition) DO NOTHING",
                    &[&names],
                )
                .map_err(unavailable)?;
            Ok(made as usize)
        })
    }

    /// The same store, writing for writer group `groups` (step 3d; section
    /// 6.3): its acts commit only to the partitions its group owns, and its
    /// takeover raises only theirs.
    pub fn with_groups(mut self, groups: meridian_changes::groups::Groups) -> Self {
        self.groups = groups;
        self
    }

    /// Its writer group and the book's count.
    pub fn groups(&self) -> meridian_changes::groups::Groups {
        self.groups
    }

    /// The same store, keeping a snapshot every `interval` entries (W9.10).
    pub fn with_snapshot_interval(mut self, interval: u64) -> Self {
        self.snapshot_interval = interval.max(1);
        self
    }

    /// Apply every migration not yet recorded, under a lock. Run once per
    /// release by `meridian-bor migrate`, never by a starting process.
    pub fn migrate(&self, clock: &dyn meridian_clock::Clock) -> Result<()> {
        self.migrate_within(clock, meridian_changes::SCHEMA_LOCK_WAITS_AT_MOST)
    }

    /// [`Self::migrate`], its schema lock waited for at most `lock_waits`:
    /// what is left of the migration's bound when it is applied again
    /// (meridian_member::migrate_once_it_answers; review c5s L3).
    pub fn migrate_within(
        &self,
        clock: &dyn meridian_clock::Clock,
        lock_waits: std::time::Duration,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        meridian_changes::take_schema_lock(&mut *conn, SCHEMA_LOCK, lock_waits)
            .map_err(unavailable)?;
        let outcome = apply_migrations(&mut conn, clock).and_then(|()| chain(&mut conn));
        let _ = conn.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK]);
        outcome
    }

    /// Re-read the record (step 3b, integrity at rest): [`scrub_chain`].
    pub fn scrub(&self) -> Result<meridian_changes::integrity::Scrubbed> {
        scrub_chain(&mut self.conn()?)
    }

    /// Keep a scrub's findings and its run (`IntegrityFinding`).
    pub fn record_scrub(
        &self,
        scrubbed: &meridian_changes::integrity::Scrubbed,
        member: &str,
        started_at_ns: i64,
        finished_at_ns: i64,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        meridian_changes::integrity::record(
            &mut conn,
            "book",
            scrubbed,
            member,
            started_at_ns,
            finished_at_ns,
            // The book's control partition is its journal: its findings
            // stay in book_integrity_finding alone for now (stage D).
            meridian_changes::integrity::unlogged,
        )
        .map_err(unavailable)
    }

    /// What a start does instead: one read, no lock.
    pub fn verify(&self) -> Result<()> {
        let mut conn = self.conn()?;
        let exists = conn
            .query_opt(
                "SELECT 1 FROM information_schema.tables
                  WHERE table_schema = current_schema() AND table_name = 'book_schema_migration'",
                &[],
            )
            .map_err(unavailable)?
            .is_some();
        let applied = if exists {
            conn.query_one("SELECT max(version) FROM book_schema_migration", &[])
                .map_err(unavailable)?
                .get::<_, Option<i64>>(0)
        } else {
            None
        };
        migrations::verify(applied)
    }

    fn conn(&self) -> Result<Connection> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        // A connection opened on a new database timeline: the epoch raised
        // before this one commits anything there (contract v30, stage C).
        // Following it can take the seat again through the ownership
        // record (M2 4.6), but only for a store that writes under an
        // epoch: `follow_on` answers at once while this store's fence is
        // still zero, and it is zero until its member's raise answers: one
        // that fails drops what a store took (`forget_taken`). So the
        // `reach` and the naming of owners of an attempt at a seat, which
        // come here, send the record no take, and its Lease may be let go
        // of under them (`meridian_member`'s taking.rs, `let_go_reaching`).
        // After it the same calls can re-take: no attempt follows it.
        if self.watch.moved() {
            match self.follow_on(&mut conn) {
                Err(failed) => {
                    self.watch.unsettled();
                    return Err(failed);
                }
                // Not taken again through the record: nothing committed on
                // the new timeline (M2 4.6), and the next connection looks
                // again.
                Ok(meridian_changes::timeline::Timeline::NotRetaken(why)) => {
                    return Err(StoreError::Unavailable(format!(
                        "{}: {why}",
                        meridian_changes::timeline::NOT_RETAKEN
                    )));
                }
                Ok(_) => {}
            }
        }
        Ok(conn)
    }

    /// Follow the database's timeline on `conn` for this writer (contract
    /// v30, stage C): on a new one every partition's epoch raised as a
    /// takeover raises it, adopted, and the takeover recorded with that
    /// cause. Nothing where it writes under no epoch.
    fn follow_on(&self, conn: &mut Connection) -> Result<meridian_changes::timeline::Timeline> {
        self.follow_from(conn, None)
    }

    /// [`Self::follow_on`] from the partition a look read as this group's
    /// just before (tests: read before a move's switch committed).
    #[doc(hidden)]
    pub fn follow_timeline_from(
        &self,
        anchor: &str,
    ) -> Result<meridian_changes::timeline::Timeline> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        self.follow_from(&mut conn, Some(anchor))
    }

    fn follow_from(
        &self,
        conn: &mut Connection,
        seen: Option<&str>,
    ) -> Result<meridian_changes::timeline::Timeline> {
        use meridian_changes::timeline::Timeline;
        let _alone = self.watch.alone();
        let mine = self.fence.epoch();
        if mine == 0 {
            return Ok(Timeline::Same);
        }
        let mut by = meridian_changes::TookOver {
            member: meridian_changes::member().to_string(),
            previous: String::new(),
            why: meridian_changes::timeline::DATABASE_TIMELINE.to_string(),
            at_ns: meridian_changes::now_ns(),
            token: None,
            items: Vec::new(),
        };
        // Where this process's writer holds its seat through the record, a
        // new timeline re-takes it there, under a fresh epoch, before the
        // heads are raised to it (M2 4.6): read with no lock, before the
        // store's transaction, none held across the record's call. Not
        // taken again: nothing raised, nothing settled, and the next look
        // tries again. Taken again, this look raises, whatever moves before
        // its transaction: `left` stands there.
        let mut left = None;
        if let Some(retake) = meridian_changes::seat::retake_of(self.retakes_as) {
            let anchor = match seen {
                Some(seen) => Some(seen.to_string()),
                None => anchor_of(&mut **conn, self.groups, Some(&self.fence))?,
            };
            if let Some(anchor) = anchor {
                left = self.timeline_left(&mut **conn, &anchor)?;
                if left.is_some() {
                    match retake(&by, mine) {
                        Ok(token) => by.token = Some(token),
                        Err(why) => {
                            self.watch.unsettled();
                            return Ok(Timeline::NotRetaken(why));
                        }
                    }
                }
            }
        }
        // How a look ends: nothing kept, or committed, an epoch adopted
        // around the commit where the look raised it.
        enum Looked {
            NoneOwned,
            Left,
            Same(String),
            Found(Timeline, String, Option<meridian_changes::token::Token>),
        }
        transaction::write_ending(
            conn,
            unavailable,
            |tx| {
                let anchor = match seen {
                    Some(seen) => Some(seen.to_string()),
                    None => anchor_of(&mut **tx, self.groups, Some(&self.fence))?,
                };
                let Some(anchor) = anchor else {
                    return Ok(Looked::NoneOwned);
                };
                // A group past the first anchors on a partition it writes: held
                // here against a move's switch while it is followed, and read again
                // under that hold (step 3d; CI 43621875619). A partition moved away
                // after it was read carries its new group's epoch, which is never
                // this member's deposer: looked at again at the next look.
                if !self.groups.holds_control() {
                    // As it is, with no lock: the same, as it nearly always is,
                    // takes none, as the first group's look takes none
                    // (`timeline::follow`). One statement reads whose it is, its
                    // epoch and the identity kept, so a move's switch is wholly
                    // before it or after it.
                    let identity = meridian_changes::timeline::database_identity(&mut **tx)
                        .map_err(unavailable)?;
                    let as_it_is = tx
                        .query_opt(
                            "SELECT partition, writer_group, epoch, database_identity
                       FROM book_partition_head WHERE partition = $1 AND state = 'open'",
                            &[&anchor],
                        )
                        .map_err(unavailable)?
                        .filter(|row| owned_in_row(self.groups, row));
                    let Some(as_it_is) = as_it_is else {
                        return Ok(Looked::Left);
                    };
                    if left.is_none()
                        && !identity.is_empty()
                        && as_it_is.get::<_, i64>(2) as u64 == self.looks_at(&anchor)
                        && as_it_is.get::<_, String>(3) == identity
                    {
                        return Ok(Looked::Same(identity));
                    }
                    // Not the same: this look may raise, and `raise` takes the
                    // control head, then this group's own row, then the heads. So
                    // both are taken here, in the lock order (`raise`), before
                    // the anchor, a head, is held (the review of 6ff9564e, finding
                    // 1, case D: the look held the anchor and waited for the
                    // group's row, its group's takeover the other way round).
                    tx.execute(
                        "SELECT 1 FROM book_partition_head WHERE partition = $1 FOR UPDATE",
                        &[&CONTROL_PARTITION],
                    )
                    .map_err(unavailable)?;
                    tx.execute(
                        "SELECT 1 FROM book_writer_group WHERE writer_group = $1 FOR UPDATE",
                        &[&(self.groups.mine() as i32)],
                    )
                    .map_err(unavailable)?;
                    let still = tx
                        .query_opt(
                            "SELECT partition, writer_group FROM book_partition_head
                      WHERE partition = $1 AND state = 'open' FOR SHARE",
                            &[&anchor],
                        )
                        .map_err(unavailable)?
                        .is_some_and(|row| owned_in_row(self.groups, &row));
                    if !still {
                        return Ok(Looked::Left);
                    }
                }
                let left = match &left {
                    Some(left) => Some(left.clone()),
                    None => self.timeline_left(&mut **tx, &anchor)?,
                };
                if let Some(left) = left {
                    self.follow_from_left(tx, &anchor, &left)?;
                }
                let (groups, here) = (self.groups, self.database_number());
                let (found, identity, raised) = meridian_changes::timeline::follow(
                    tx,
                    "book_partition_head",
                    &anchor,
                    self.looks_at(&anchor),
                    |tx| raise(tx, &by, groups, self.retakes_as, here),
                )
                .map_err(unavailable)?;
                Ok(Looked::Found(found, identity, raised))
            },
            |looked, commit| match looked {
                Looked::NoneOwned => Ok(Timeline::Same),
                // Its partition moved away while it looked: on a timeline
                // met and not settled, no connection is handed out to write
                // the group's others at their old token.
                Looked::Left if self.watch.moved() => Err(StoreError::Unavailable(
                    "the database is on a new timeline, and the partition this writer's look \
                     read moved away while it looked: ask again"
                        .into(),
                )),
                Looked::Left => Ok(Timeline::Same),
                Looked::Same(identity) => {
                    commit.commit().map_err(unavailable)?;
                    self.watch.settled(&identity);
                    Ok(Timeline::Same)
                }
                Looked::Found(found, identity, raised) => {
                    // Its own raise is its token, whole as the raise
                    // answered it, before the raise can be read (R9).
                    match raised {
                        Some(token) => self.fence.adopt_committing(token, || commit.commit()),
                        None => commit.commit(),
                    }
                    .map_err(unavailable)?;
                    if let Timeline::Moved(epoch) = found {
                        tracing::warn!(
                            epoch,
                            identity,
                            "the book's database is on a new timeline: the epoch is raised, and followers past it reload"
                        );
                    }
                    self.watch.settled(&identity);
                    Ok(found)
                }
            },
        )
    }

    /// The start-up's snapshots (v26's core; W9.10's note "when a snapshot
    /// is taken", decided 2026-10-18): every account -- `only` that one --
    /// whose journal since its latest snapshot of this format reaches the
    /// interval, an upgraded account's included, its book kept as at its
    /// latest entry, each in its own transaction under its partition's lock.
    /// Says how many were kept.
    pub fn backfill_snapshots(&self, only: Option<&str>) -> Result<usize> {
        // Every account's, at start: without the serving session's
        // statement_timeout (section 10a).
        let mut conn = self.conn()?;
        let due: Vec<(String, String)> = transaction::read(&mut conn, unavailable, |looking| {
            meridian_changes::serving::unbounded(looking).map_err(unavailable)?;
            Ok(looking
                .query(
                    "SELECT a.account_id, a.partition FROM book_account a
                   LEFT JOIN LATERAL (
                        SELECT s.last_sequence FROM book_snapshot s
                          JOIN book_entry e
                            ON e.entry_id = s.last_entry_id AND e.first_sequence = s.last_sequence
                           AND e.account_id = s.account_id
                         WHERE s.account_id = a.account_id AND s.format = $1
                         ORDER BY s.last_sequence DESC LIMIT 1) s ON true
                  WHERE ($3::text IS NULL OR a.account_id = $3)
                    AND (SELECT count(*) FROM book_entry e
                          WHERE e.account_id = a.account_id
                            AND e.first_sequence > COALESCE(s.last_sequence, -1)) >= $2
                  ORDER BY a.account_id COLLATE \"C\"",
                    &[
                        &crate::snapshot::FORMAT,
                        &(self.snapshot_interval as i64),
                        &only,
                    ],
                )
                .map_err(unavailable)?
                .into_iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect())
        })?;
        drop(conn);
        let mut kept = 0;
        // Each writer group its own partitions' (step 3d).
        for (account, partition) in due.into_iter().filter(|(_, p)| self.groups.owns(p)) {
            let mut conn = self.conn()?;
            transaction::write(&mut conn, unavailable, |tx| {
                meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
                tx.execute(
                    "SELECT pg_advisory_xact_lock($1)",
                    &[&partition_lock(&partition)],
                )
                .map_err(unavailable)?;
                let (book, replayed) = book_from(&mut **tx, &account, &partition)?;
                if replayed.entries as u64 >= self.snapshot_interval {
                    keep_snapshot(&mut **tx, &book, replayed.last_committed_at_ns)?;
                    kept += 1;
                }
                Ok(())
            })?;
        }
        Ok(kept)
    }

    /// The expand's sender backfill (M8 3.8 step 3): every entry kept
    /// before its sender was, its sender from its cause's instance -- the
    /// book's own entries `book`, as the book keeps them from the expand on:
    /// a book-shaped key, or a cause naming `book_member`, the book member's
    /// instance (review F10) -- `only` those accounts where named, each
    /// account's in batches of `batch`, every
    /// batch in its own transaction under its account's partition lock, as
    /// a command's commit takes it. Left empty: an entry whose cause names no
    /// instance or cannot be read, and one whose (account, sender, key) or
    /// (account, sender, message) another entry already holds (a re-send
    /// across the upgrade with other bytes). The empty-sender match answers
    /// both until N+1. Says how many were filled, how many left, and how
    /// many accounts were skipped until the next start.
    ///
    /// TODO(contract-32 freeze, row 26): journal `SenderBackfilled` on
    /// `~control` per partition, naming what was filled and the rows left
    /// (3.8 step 4); the record has no message until the freeze rules it.
    pub fn backfill_senders(
        &self,
        only: Option<&[String]>,
        batch: i64,
        book_member: &str,
    ) -> Result<(usize, usize, usize)> {
        let mut conn = self.conn()?;
        let due: Vec<String> = transaction::read(&mut conn, unavailable, |looking| {
            meridian_changes::serving::unbounded(looking).map_err(unavailable)?;
            Ok(looking
                .query(
                    "SELECT account_id FROM book_entry
                      WHERE sender = '' AND ($1::text[] IS NULL OR account_id = ANY($1))
                      GROUP BY account_id ORDER BY account_id COLLATE \"C\"",
                    &[&only],
                )
                .map_err(unavailable)?
                .into_iter()
                .map(|row| row.get(0))
                .collect())
        })?;
        drop(conn);
        // One account's failure -- its batch's transaction, or its move
        // while the batch waited for its partition's lock -- is counted and
        // skipped, never the end of the run; the next start takes it again
        // (review F12; 1051).
        let (mut counts, mut skipped) = ((0, 0), 0);
        for account in due {
            if let Err(failed) = self.backfill_account(&account, batch, book_member, &mut counts) {
                tracing::warn!(
                    account,
                    %failed,
                    "an account's sender backfill is skipped until the next start"
                );
                skipped += 1;
            }
        }
        Ok((counts.0, counts.1, skipped))
    }

    /// One account's part of [`Self::backfill_senders`], adding to its
    /// counts of entries filled and left as each batch commits.
    fn backfill_account(
        &self,
        account: &str,
        batch: i64,
        book_member: &str,
        counts: &mut (usize, usize),
    ) -> Result<()> {
        let placed = |tx: &mut Transaction<'_>| -> Result<Option<String>> {
            Ok(tx
                .query_opt(
                    "SELECT partition FROM book_account WHERE account_id = $1",
                    &[&account],
                )
                .map_err(unavailable)?
                .map(|row| row.get(0)))
        };
        let mut after = String::new();
        loop {
            let mut conn = self.conn()?;
            let (done, last, filled, left) = transaction::write(&mut conn, unavailable, |tx| {
                meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
                let Some(partition) = placed(tx)? else {
                    return Ok((true, String::new(), 0, 0));
                };
                if !self.groups.owns(&partition) {
                    return Ok((true, String::new(), 0, 0));
                }
                tx.execute(
                    "SELECT pg_advisory_xact_lock($1)",
                    &[&partition_lock(&partition)],
                )
                .map_err(unavailable)?;
                // Read again under the lock: an account moved meanwhile has
                // its acts under another partition's lock (review F12).
                if placed(tx)?.as_deref() != Some(partition.as_str()) {
                    return Err(StoreError::Unavailable(format!(
                        "account {account} moved from {partition} while its sender backfill \
                         waited for that partition's lock"
                    )));
                }
                let rows = tx
                    .query(
                        "SELECT entry_id, idempotency_key, message_id, cause FROM book_entry
                          WHERE account_id = $1 AND sender = '' AND entry_id > $2
                          ORDER BY entry_id COLLATE \"C\" LIMIT $3",
                        &[&account, &after, &batch],
                    )
                    .map_err(unavailable)?;
                let (mut filled, mut left, mut last) = (0, 0, String::new());
                for row in &rows {
                    let (entry_id, key, message): (String, String, String) =
                        (row.get(0), row.get(1), row.get(2));
                    let cause: Vec<u8> = row.get(3);
                    let sender = if crate::store::is_book_key(&key) {
                        crate::store::BOOK_SENDER.to_string()
                    } else {
                        // A cause it cannot read is left, a gap, as one
                        // naming no instance is.
                        match ChangeCause::decode(cause.as_slice()) {
                            Ok(cause)
                                if !cause.instance_id.is_empty()
                                    && cause.instance_id == book_member =>
                            {
                                crate::store::BOOK_SENDER.to_string()
                            }
                            Ok(cause) => cause.instance_id,
                            Err(failed) => {
                                tracing::warn!(
                                    entry_id,
                                    %failed,
                                    "an entry's cause cannot be read: its sender is left empty"
                                );
                                String::new()
                            }
                        }
                    };
                    // Each probe matches its own partial index: (account,
                    // sender, key) and (account, sender, message).
                    let held = |tx: &mut Transaction<'_>, column: &str, id: &str| -> Result<bool> {
                        if id.is_empty() {
                            return Ok(false);
                        }
                        Ok(tx
                            .query_opt(
                                &format!(
                                    "SELECT 1 FROM book_entry
                                      WHERE account_id = $1 AND sender = $2
                                        AND {column} = $3 AND {column} <> ''"
                                ),
                                &[&account, &sender, &id],
                            )
                            .map_err(unavailable)?
                            .is_some())
                    };
                    let taken = !sender.is_empty()
                        && !held(tx, "idempotency_key", &key)?
                        && !held(tx, "message_id", &message)?
                        && tx
                            .execute(
                                "UPDATE book_entry SET sender = $2
                                  WHERE entry_id = $1 AND sender = ''",
                                &[&entry_id, &sender],
                            )
                            .map_err(unavailable)?
                            == 1;
                    if taken {
                        filled += 1;
                    } else {
                        left += 1;
                    }
                    last = entry_id;
                }
                Ok(((rows.len() as i64) < batch, last, filled, left))
            })?;
            counts.0 += filled;
            counts.1 += left;
            if done {
                return Ok(());
            }
            after = last;
        }
    }

    /// A read's transaction: every record and the heads as of one snapshot.
    fn reading<T>(&self, read: impl FnOnce(&mut Transaction<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            // Its heads from this snapshot, where its thread asked (stage C2).
            if stamping() {
                note_snapshot(tx)?;
            }
            read(tx)
        })
    }
}

/// Every table holding an account's rows by its `account_id`: what a move
/// between databases copies, its row first (step 3d; section 6.4).
const ACCOUNT_TABLES: &[&str] = &[
    "book_account",
    "book_entry",
    "book_snapshot",
    "book_position",
    "book_lot",
    "book_pending",
    "book_break",
    "book_figures",
    "book_attributes",
    "book_order",
    "book_placement",
    "book_execution",
    "book_unplaced",
    "book_locate",
    "book_instruction",
    "book_change_request",
    "book_order_entry",
    "book_booking",
    "book_alert",
    "book_block_member",
];

/// Follow every partition's chain (step 3b, integrity at rest): each
/// entry's digest taken again of its canonical form after the digest it
/// names, and the digest it names the one before it in its partition, so a
/// changed entry and a missing one are each named by sequence -- the first
/// bad one in each partition.
pub fn scrub_chain(conn: &mut Connection) -> Result<meridian_changes::integrity::Scrubbed> {
    let mut scrubbed = meridian_changes::integrity::Scrubbed::default();
    // Each partition's chain as far as its head here commits to it: an
    // account moved in from another database brings entries of a partition
    // this one does not write, which that database's own chain holds (step
    // 3d; section 6.4).
    let partitions: Vec<(String, i64)> = conn
        .query(
            "SELECT partition, sequence FROM book_partition_head ORDER BY partition",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    for (partition, head) in partitions {
        let mut after: i64 = 0;
        let mut previous: Option<Vec<u8>> = None;
        'partition: loop {
            let rows = conn
                .query(
                    &format!(
                        "SELECT {ENTRY_COLUMNS}, committed_at_ns FROM book_entry
                          WHERE partition = $1 AND first_sequence > $2 AND first_sequence <= $3
                          ORDER BY first_sequence LIMIT 500"
                    ),
                    &[&partition, &after, &head],
                )
                .map_err(unavailable)?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                scrubbed.checked += 1;
                after = row.get::<_, i64>(3);
                let last_sequence = row.get::<_, i64>(4) as u64;
                let at: i64 = row.get(12);
                let (_, entry_previous, entry_digest) = stored_of(row);
                let broken = |what: &str| meridian_changes::integrity::Finding {
                    partition: partition.clone(),
                    sequence: last_sequence,
                    committed_at_ns: at,
                    what: what.to_string(),
                };
                if entry_digest.is_empty() {
                    previous = None;
                    continue;
                }
                if previous.as_ref().is_some_and(|p| *p != entry_previous) {
                    scrubbed.findings.push(broken(
                        "an entry does not follow the one before it: one was changed or removed",
                    ));
                    break 'partition;
                }
                if !stored_verifies(row) {
                    scrubbed.findings.push(broken(
                        "an entry does not match its digest: it changed beneath the book",
                    ));
                    break 'partition;
                }
                previous = Some(entry_digest);
            }
        }
    }
    Ok(scrubbed)
}

/// Chain every entry kept before digests (step 3b, integrity at rest;
/// migration 9): each partition's entries in their order, each given the
/// previous one's digest and its own, and the partition's head its last.
/// Run by `migrate`, under its lock; an entry already chained is left as it
/// is, so it may run again, and a partition chained whole is passed over.
fn chain(conn: &mut Connection) -> Result<()> {
    let partitions: Vec<String> = conn
        .query(
            "SELECT DISTINCT partition FROM book_entry WHERE digest IS NULL",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| row.get(0))
        .collect();
    for partition in partitions {
        transaction::write(&mut *conn, unavailable, |tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT {ENTRY_COLUMNS} FROM book_entry WHERE partition = $1
                          ORDER BY first_sequence"
                    ),
                    &[&partition],
                )
                .map_err(unavailable)?;
            let mut previous: Vec<u8> = Vec::new();
            // Each entry as it is stored, never decoded: an entry the book could
            // not read is chained all the same, and never stops the upgrade.
            for row in &rows {
                let entry_id: String = row.get(0);
                let digest: Option<Vec<u8>> = row.get(11);
                let digest = match digest {
                    Some(digest) => digest,
                    None => {
                        let canonical = crate::journal::Stored {
                            entry_id: &entry_id,
                            account_id: row.get(1),
                            first_sequence: row.get::<_, i64>(3) as u64,
                            last_sequence: row.get::<_, i64>(4) as u64,
                            message_id: row.get(5),
                            idempotency_key: row.get(6),
                            meta: row.get(7),
                            cause: row.get(8),
                            body: row.get(9),
                            previous_digest: &previous,
                        }
                        .canonical();
                        let digest = meridian_changes::integrity::chained(&previous, &canonical);
                        tx.execute(
                            "UPDATE book_entry SET previous_digest = $2, digest = $3 WHERE entry_id = $1",
                            &[&entry_id, &previous, &digest],
                        )
                        .map_err(unavailable)?;
                        digest
                    }
                };
                previous = digest;
            }
            tx.execute(
                "UPDATE book_partition_head SET last_digest = $2 WHERE partition = $1",
                &[&partition, &previous],
            )
            .map_err(unavailable)?;
            Ok(())
        })?;
    }
    Ok(())
}

const ENTRY_COLUMNS: &str = "entry_id, account_id, partition, first_sequence, last_sequence,
        message_id, idempotency_key, meta, cause, body, previous_digest, digest";

/// A row of [`ENTRY_COLUMNS`] as its digest is taken, never decoded:
/// its canonical form, its previous digest and its digest.
fn stored_of(row: &Row) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let previous: Vec<u8> = row.get::<_, Option<Vec<u8>>>(10).unwrap_or_default();
    let digest: Vec<u8> = row.get::<_, Option<Vec<u8>>>(11).unwrap_or_default();
    let canonical = crate::journal::Stored {
        entry_id: row.get(0),
        account_id: row.get(1),
        first_sequence: row.get::<_, i64>(3) as u64,
        last_sequence: row.get::<_, i64>(4) as u64,
        message_id: row.get(5),
        idempotency_key: row.get(6),
        meta: row.get(7),
        cause: row.get(8),
        body: row.get(9),
        previous_digest: &previous,
    }
    .canonical();
    (canonical, previous, digest)
}

/// Whether a row is the entry its digest was taken of; one kept before
/// digests is taken as it is.
fn stored_verifies(row: &Row) -> bool {
    let (canonical, previous, digest) = stored_of(row);
    digest.is_empty() || meridian_changes::integrity::chained(&previous, &canonical) == digest
}

/// The partition `account_id`'s newest move entry in `partition` closes it
/// toward, read in the act's own transaction under the partition's lock:
/// the account has left `partition` (M2 4.5; "the source partition keeps
/// the close entry for good"). None where its newest is an open, or it has
/// none here.
fn left_toward(
    tx: &mut Transaction<'_>,
    account_id: &str,
    partition: &str,
) -> Result<Option<String>> {
    let Some(row) = tx
        .query_opt(
            &format!(
                "SELECT {ENTRY_COLUMNS} FROM book_entry
                  WHERE account_id = $1 AND partition = $2 AND kind = $3
                  ORDER BY first_sequence DESC LIMIT 1"
            ),
            &[&account_id, &partition, &crate::journal::ACCOUNT_MOVED],
        )
        .map_err(unavailable)?
    else {
        return Ok(None);
    };
    Ok(crate::journal::closes(&entry_of(&row)?).filter(|to| to != partition))
}

fn entry_of(row: &Row) -> Result<Entry> {
    let meta: Vec<u8> = row.get(7);
    let cause: Vec<u8> = row.get(8);
    let body: Vec<u8> = row.get(9);
    Ok(Entry {
        entry_id: row.get(0),
        account_id: row.get(1),
        partition: row.get(2),
        first_sequence: row.get::<_, i64>(3) as u64,
        last_sequence: row.get::<_, i64>(4) as u64,
        message_id: row.get(5),
        idempotency_key: row.get(6),
        meta: EntryMeta::decode(meta.as_slice()).map_err(unreadable)?,
        cause: ChangeCause::decode(cause.as_slice()).map_err(unreadable)?,
        body: Body::from_bytes(&body)?,
        previous_digest: row.get::<_, Option<Vec<u8>>>(10).unwrap_or_default(),
        digest: row.get::<_, Option<Vec<u8>>>(11).unwrap_or_default(),
    })
}

fn journal_of(client: &mut impl GenericClient, account_id: &str) -> Result<Vec<Entry>> {
    journal_rows(client, account_id).map(crate::journal::in_order)
}

/// An account's entries as its partitions hold them, by sequence: across a
/// move, [`crate::journal::in_order`] puts them in the order written.
fn journal_rows(client: &mut impl GenericClient, account_id: &str) -> Result<Vec<Entry>> {
    client
        .query(
            &format!(
                "SELECT {ENTRY_COLUMNS} FROM book_entry WHERE account_id = $1
                  ORDER BY first_sequence"
            ),
            &[&account_id],
        )
        .map_err(unavailable)?
        .iter()
        .map(verified_entry)
        .collect()
}

/// Each entry replayed is the one its digest was taken of (step 3b): a
/// record changed beneath the book fails the replay loudly.
fn verified_entry(row: &Row) -> Result<Entry> {
    if !stored_verifies(row) {
        let (_, _, digest) = stored_of(row);
        return Err(StoreError::Unavailable(format!(
            "entry {} of partition {} (account {}) does not match its digest {}: the \
             record changed beneath the book, and it is not replayed from it",
            row.get::<_, i64>(4),
            row.get::<_, String>(2),
            row.get::<_, String>(1),
            meridian_changes::integrity::short(&digest)
        )));
    }
    entry_of(row)
}

/// The entries of an account's journal numbered above `after`, in order.
fn journal_after(
    client: &mut impl GenericClient,
    account_id: &str,
    kept: &Book,
    current: &str,
) -> Result<Vec<Entry>> {
    let Some(last) = kept.entries.last().map(|entry| entry.first.clone()) else {
        return journal_of(client, account_id);
    };
    let tail: Vec<Entry> = client
        .query(
            &format!(
                "SELECT {ENTRY_COLUMNS} FROM book_entry
                  WHERE account_id = $1 AND partition = $2 AND first_sequence > $3
                  ORDER BY first_sequence"
            ),
            &[&account_id, &last.partition, &(last.sequence as i64)],
        )
        .map_err(unavailable)?
        .iter()
        .map(entry_of)
        .collect::<Result<_>>()?;
    // The account moved since the snapshot (step 3d; W9.8): its tail is
    // the rest of its journal in the order written, across partitions.
    let moved = current != last.partition
        || tail
            .iter()
            .any(|entry| crate::journal::closes(entry).is_some());
    if !moved {
        return Ok(tail);
    }
    let whole = journal_of(client, account_id)?;
    let after = whole
        .iter()
        .position(|entry| {
            entry.partition == last.partition && entry.first_sequence == last.sequence
        })
        .map_or(0, |at| at + 1);
    Ok(whole.into_iter().skip(after).collect())
}

/// An account's latest usable snapshot (contract v25, W9.10): of this
/// book's format, whose latest entry the journal still has there, at or
/// below `at` where a read names a watermark, and holding no entry effective
/// after `until` where it names a date. None where none is: the caller
/// replays from the first entry. A snapshot that does not read is passed
/// over, never trusted.
fn snapshot_of(
    client: &mut impl GenericClient,
    account_id: &str,
    at: Option<u64>,
    until: Option<&str>,
) -> Result<Option<Book>> {
    let rows = client
        .query(
            "SELECT s.snapshot FROM book_snapshot s
               JOIN book_entry e
                 ON e.entry_id = s.last_entry_id AND e.first_sequence = s.last_sequence
                AND e.account_id = s.account_id
              WHERE s.account_id = $1 AND s.format = $2 AND s.last_sequence <= $3
                AND ($4::text IS NULL OR s.latest_effective_date <= $4)
              ORDER BY s.last_sequence DESC",
            &[
                &account_id,
                &crate::snapshot::FORMAT,
                &(at.map(|at| at as i64).unwrap_or(i64::MAX)),
                &until,
            ],
        )
        .map_err(unavailable)?;
    for row in rows {
        let bytes: Vec<u8> = row.get(0);
        match crate::snapshot::decode(&bytes) {
            Ok(book) => return Ok(Some(book)),
            Err(failed) => {
                tracing::warn!(account = account_id, %failed, "a snapshot passed over; replayed")
            }
        }
    }
    Ok(None)
}

/// What a build of an account's book replayed: how many entries, and the
/// deployment's time of the last, which a snapshot made of it is taken at.
#[derive(Debug, Clone, Copy, Default)]
struct Replayed {
    entries: usize,
    last_committed_at_ns: i64,
}

impl Replayed {
    fn of(entries: &[Entry]) -> Replayed {
        Replayed {
            entries: entries.len(),
            last_committed_at_ns: entries
                .last()
                .map(|entry| entry.cause.committed_at_ns)
                .unwrap_or_default(),
        }
    }
}

/// An account's book now: its latest snapshot and the journal's tail, or the
/// whole journal; and what was replayed for it.
fn book_from(
    client: &mut impl GenericClient,
    account_id: &str,
    partition: &str,
) -> Result<(Book, Replayed)> {
    let (mut book, replayed) = match snapshot_of(client, account_id, None, None)? {
        Some(kept) => {
            let tail = journal_after(client, account_id, &kept, partition)?;
            (crate::snapshot::resume(kept, &tail)?, Replayed::of(&tail))
        }
        None => {
            let entries = journal_of(client, account_id)?;
            let replayed = Replayed::of(&entries);
            (
                Book::replay_lean(account_id, partition, &entries)?,
                replayed,
            )
        }
    };
    // Acted on in the partition its placement names, read under that
    // partition's lock (section 6.3), whichever its last entry is in.
    book.partition = partition.to_string();
    Ok((book, replayed))
}

/// A read's snapshot (v26's core; W9.10's note "when a snapshot is taken",
/// decided 2026-10-18): a book a read built by replaying past the interval
/// is kept as at its latest entry, so a quiet account -- one no command
/// writes to -- is not replayed whole on every read. A failure to keep it is
/// logged and the read answered: a snapshot is derived, never the record.
fn keep_read_snapshot(
    client: &mut impl GenericClient,
    book: &Book,
    replayed: Replayed,
    interval: u64,
) {
    if (replayed.entries as u64) < interval {
        return;
    }
    if let Err(failed) = keep_snapshot(client, book, replayed.last_committed_at_ns) {
        tracing::warn!(account = book.account_id, %failed, "a read's snapshot was not kept");
    }
}

/// The bodies of the named entries of an account's journal (contract v26,
/// W9.10), each with its entry: what a decision asked for that the book
/// does not hold.
fn bodies_of(
    client: &mut impl GenericClient,
    account_id: &str,
    entry_ids: &[String],
) -> Result<Vec<(String, Body)>> {
    client
        .query(
            "SELECT entry_id, body FROM book_entry WHERE account_id = $1 AND entry_id = ANY($2)",
            &[&account_id, &entry_ids],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| {
            let body: Vec<u8> = row.get(1);
            Ok((row.get(0), Body::from_bytes(&body)?))
        })
        .collect()
}

/// Keep a snapshot of an account's book as at its latest entry, and drop all
/// but the latest few (W9.10). One already kept as at the same entry is made
/// again: of an older format (an upgraded account's, contract v26) or
/// unreadable, it would otherwise stand in the new one's place and be passed
/// over on every read.
fn keep_snapshot(client: &mut impl GenericClient, book: &Book, taken_at_ns: i64) -> Result<()> {
    let Some(last) = book.entries.last() else {
        return Ok(());
    };
    client
        .execute(
            "INSERT INTO book_snapshot (account_id, last_sequence, last_entry_id, entries,
                                        latest_effective_date, format, taken_at_ns, snapshot)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (account_id, last_sequence) DO UPDATE
                SET last_entry_id = EXCLUDED.last_entry_id, entries = EXCLUDED.entries,
                    latest_effective_date = EXCLUDED.latest_effective_date,
                    format = EXCLUDED.format, taken_at_ns = EXCLUDED.taken_at_ns,
                    snapshot = EXCLUDED.snapshot",
            &[
                &book.account_id,
                &(last.first.sequence as i64),
                &last.entry_id,
                &(book.entries.len() as i64),
                &crate::snapshot::latest_effective_date(book),
                &crate::snapshot::FORMAT,
                &taken_at_ns,
                &crate::snapshot::encode(book),
            ],
        )
        .map_err(unavailable)?;
    client
        .execute(
            "DELETE FROM book_snapshot WHERE account_id = $1 AND last_sequence NOT IN (
                 SELECT last_sequence FROM book_snapshot WHERE account_id = $1
                  ORDER BY last_sequence DESC LIMIT $2)",
            &[&book.account_id, &(crate::snapshot::KEPT as i64)],
        )
        .map_err(unavailable)?;
    Ok(())
}

/// The accounts the book holds, in order.
fn accounts_of(client: &mut impl GenericClient) -> Result<Vec<String>> {
    let written = written_here("account_id");
    Ok(client
        .query(
            &format!(
                "SELECT account_id FROM book_account WHERE account_id NOT LIKE '~%' {written}
                  ORDER BY account_id COLLATE \"C\""
            ),
            &[],
        )
        .map_err(unavailable)?
        .into_iter()
        .map(|row| row.get(0))
        .collect())
}

/// An account's book as of `at` (and `until`), from its latest snapshot
/// holding nothing later, with the entries replayed and the sequence it was
/// held to in its partition.
fn book_as_of_in(
    client: &mut impl GenericClient,
    account_id: &str,
    at: &Mark,
    until: Option<&str>,
) -> Result<(Book, (Vec<Entry>, u64))> {
    let partition: String = client
        .query_opt(
            "SELECT partition FROM book_account WHERE account_id = $1",
            &[&account_id],
        )
        .map_err(unavailable)?
        .map(|row| row.get(0))
        .unwrap_or_else(|| FIRST_PARTITION.to_string());
    let at = at.get(&partition).copied().unwrap_or(0);
    let (book, entries) = match snapshot_of(client, account_id, Some(at), until)? {
        Some(kept) => {
            let tail = journal_after(client, account_id, &kept, &partition)?;
            (kept.resume_as_of(&tail, Some(at), until)?, tail)
        }
        None => {
            let entries = journal_of(client, account_id)?;
            let book = Book::as_of(account_id, &partition, &entries, Some(at), until)?;
            (book, entries)
        }
    };
    Ok((book, (entries, at)))
}

fn heads_of(client: &mut impl GenericClient) -> Result<Mark> {
    Ok(client
        .query("SELECT partition, sequence FROM book_partition_head", &[])
        .map_err(unavailable)?
        .into_iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1).max(0) as u64))
        .collect())
}

/// A 32-bit hash of a partition's name, stable across releases (FNV-1a).
/// The advisory lock a partition's batches and its move's switch take:
/// what a test holds to stand for a batch that never finishes.
pub fn partition_lock_key(partition: &str) -> i64 {
    partition_lock(partition)
}

fn partition_lock(partition: &str) -> i64 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in partition.bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(0x0100_0193);
    }
    PARTITION_LOCKS | hash as i64
}

/// A number as Postgres keeps it: text, read by `::numeric` at the scale it
/// was stated with.
fn numeric(value: &Option<meridian_pb::v1::Decimal>) -> Option<String> {
    value
        .as_ref()
        .and_then(|wire| meridian_domain::exact::Exact::from_wire(wire).ok())
        .map(|exact| exact.to_string())
}

/// Who answered for an act, as a person reads it.
/// The repeat check of an act's transaction (M8 3.2, 3.9): under the
/// (account, sender, key) the same request by the same actor is answered with
/// the first's reply, another request or another actor refused; then the
/// key's old forms; then under the (account, sender, message) the same
/// request answered, another refused. An entry kept before its sender was
/// (empty) is matched by the same request alone, until N+1 (3.8 step 6); for
/// a caller of no sender it is in its own scope, so other bytes conflict
/// (review F14). The book's own acts compare no actor.
fn repeated(
    tx: &mut Transaction<'_>,
    account_id: &str,
    caller: &crate::store::Caller,
    idempotency_key: &str,
    message_id: &str,
    request: &[u8],
) -> Result<Option<Result<Acted>>> {
    if let Some(answer) = repeated_under(
        tx,
        account_id,
        caller,
        "idempotency_key",
        idempotency_key,
        request,
    )? {
        return Ok(Some(answer));
    }
    if let Some(answer) = repeated_under_old_forms(tx, account_id, caller)? {
        return Ok(Some(answer));
    }
    repeated_under(tx, account_id, caller, "message_id", message_id, request)
}

/// The repeat check under one column, the key or the message.
fn repeated_under(
    tx: &mut Transaction<'_>,
    account_id: &str,
    caller: &crate::store::Caller,
    column: &str,
    id: &str,
    request: &[u8],
) -> Result<Option<Result<Acted>>> {
    if id.is_empty() {
        return Ok(None);
    }
    let rows = tx
        .query(
            &format!(
                "SELECT reply, request, meta, sender FROM book_entry
                  WHERE account_id = $1 AND {column} = $2 AND sender IN ($3, '')
                  ORDER BY sender DESC"
            ),
            &[&account_id, &id, &caller.sender],
        )
        .map_err(unavailable)?;
    for row in rows {
        let held: Vec<u8> = row.get(1);
        let sender: String = row.get(3);
        if held != request {
            if sender.is_empty() && !caller.sender.is_empty() {
                continue;
            }
            return Ok(Some(Err(if column == "message_id" {
                StoreError::conflict_of_message(id, account_id)
            } else {
                StoreError::conflict(id, account_id)
            })));
        }
        if column == "idempotency_key" && caller.sender != crate::store::BOOK_SENDER {
            let meta: Vec<u8> = row.get(2);
            let meta = EntryMeta::decode(&meta[..]).map_err(unreadable)?;
            let actor = meta.actor.as_ref().map(crate::store::actor_key);
            if actor.as_deref().unwrap_or("system") != caller.actor {
                return Ok(Some(Err(StoreError::conflict_of_actor(id, account_id))));
            }
        }
        return Ok(Some(Ok(Acted::Duplicate(row.get(0)))));
    }
    Ok(None)
}

/// A key's old form, kept before the cut-over by the same sender at the new
/// form's level, is the new form's act (M8 24.1 item 3; review F9): answered
/// as it was. Part of the key's check, so before the message's (3.9; review
/// F15). An entry the sender backfill has not reached yet -- one kept before
/// the expand, its sender still empty -- is the sender's where its cause
/// names it, as the backfill will make it (review F8): the memory store
/// answers so.
// INTERIM(v33): the old key forms of a fact key are matched for one release, expand-phase code N+1 drops (M8 24.1 item 3)
fn repeated_under_old_forms(
    tx: &mut Transaction<'_>,
    account_id: &str,
    caller: &crate::store::Caller,
) -> Result<Option<Result<Acted>>> {
    for old in &caller.old_keys {
        let rows = tx
            .query(
                "SELECT reply, request, sender, cause FROM book_entry
                  WHERE account_id = $1 AND idempotency_key = $2 AND sender IN ($3, '')
                  ORDER BY sender DESC",
                &[&account_id, old, &caller.sender],
            )
            .map_err(unavailable)?;
        for row in rows {
            let sender: String = row.get(2);
            if sender.is_empty() {
                let cause: Vec<u8> = row.get(3);
                let named = ChangeCause::decode(cause.as_slice()).map(|cause| cause.instance_id);
                if named.ok().as_deref() != Some(caller.sender.as_str()) {
                    continue;
                }
            }
            let held: Vec<u8> = row.get(1);
            if crate::execution_id::held_at_old_forms_level(&held) {
                return Ok(Some(Ok(Acted::Duplicate(row.get(0)))));
            }
        }
    }
    Ok(None)
}

pub fn actor_named(actor: Option<&meridian_domain::v1::Actor>) -> String {
    use meridian_domain::v1::actor::Kind;
    match actor.and_then(|actor| actor.kind.as_ref()) {
        Some(Kind::Person(person)) => person.subject.clone(),
        Some(Kind::ServiceAccount(account)) => {
            format!(
                "service account {} owned by {}",
                account.subject, account.owner_subject
            )
        }
        Some(Kind::System(system)) if !system.instance_id.is_empty() => {
            format!("instance {}", system.instance_id)
        }
        _ => "book".into(),
    }
}

/// A break's subject, as a person reads it.
fn subject_named(record: &Break) -> (String, String) {
    match record.subject.as_ref() {
        Some(meridian_domain::v1::r#break::Subject::Position(key)) => (
            key.instrument_id.clone(),
            format!(
                "{}|{}",
                key.instrument_id,
                crate::book::side_named(key.side)
            ),
        ),
        Some(meridian_domain::v1::r#break::Subject::Figure(key)) => (
            key.instrument_id.clone(),
            format!(
                "figure {}{}",
                key.figure,
                if key.instrument_id.is_empty() {
                    String::new()
                } else {
                    format!(" of {}", key.instrument_id)
                }
            ),
        ),
        // An unrecognized security names neither (contract v24, W9.3).
        None => (String::new(), "unrecognized security".into()),
    }
}

/// Write the records an entry changed into the projections.
fn project(tx: &mut Transaction<'_>, account_id: &str, changes: &Changes) -> Result<()> {
    for (record, _) in &changes.positions {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_position
                    (account_id, instrument_id, side, partition, sequence, removed,
                     trade_date_quantity, settled_quantity, not_stated_quantity, effective_date,
                     record, sleeve)
             VALUES ($1, $2, $3, $4, $5, $6, $7::text::numeric, $8::text::numeric,
                     $9::text::numeric, $10, $11, $12)
             ON CONFLICT (account_id, instrument_id, side, sleeve) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    removed = EXCLUDED.removed,
                    trade_date_quantity = EXCLUDED.trade_date_quantity,
                    settled_quantity = EXCLUDED.settled_quantity,
                    not_stated_quantity = EXCLUDED.not_stated_quantity,
                    effective_date = EXCLUDED.effective_date, record = EXCLUDED.record",
            &[
                &account_id,
                &record.instrument_id,
                &record.side,
                &change.partition,
                &(change.sequence as i64),
                &record.removed,
                &numeric(&record.trade_date_quantity).unwrap_or_else(|| "0".into()),
                &numeric(&record.settled_quantity),
                &numeric(&record.not_stated_quantity).unwrap_or_else(|| "0".into()),
                &record.effective_date,
                &record.encode_to_vec(),
                &record.sleeve,
            ],
        )
        .map_err(unavailable)?;
        tx.execute(
            "DELETE FROM book_lot
              WHERE account_id = $1 AND instrument_id = $2 AND side = $3 AND sleeve = $4",
            &[
                &account_id,
                &record.instrument_id,
                &record.side,
                &record.sleeve,
            ],
        )
        .map_err(unavailable)?;
        tx.execute(
            "DELETE FROM book_pending
              WHERE account_id = $1 AND instrument_id = $2 AND side = $3 AND sleeve = $4",
            &[
                &account_id,
                &record.instrument_id,
                &record.side,
                &record.sleeve,
            ],
        )
        .map_err(unavailable)?;
        for (ordinal, lot) in record.lots.iter().enumerate() {
            let terms = lot.terms.clone().unwrap_or_default();
            let cost = terms.cost.as_ref();
            tx.execute(
                "INSERT INTO book_lot
                        (account_id, instrument_id, side, lot_id, ordinal, open_quantity,
                         original_quantity, cost, cost_currency, acquired_date, source, sleeve)
                 VALUES ($1, $2, $3, $4, $5, $6::text::numeric, $7::text::numeric,
                         $8::text::numeric, $9, $10, $11, $12)",
                &[
                    &account_id,
                    &record.instrument_id,
                    &record.side,
                    &lot.lot_id,
                    &(ordinal as i32),
                    &numeric(&lot.open_quantity).unwrap_or_else(|| "0".into()),
                    &numeric(&lot.original_quantity).unwrap_or_else(|| "0".into()),
                    &cost.and_then(|cost| numeric(&cost.amount)),
                    &cost.map(|cost| cost.currency_code.clone()),
                    &terms.acquired_date,
                    &terms.source,
                    &record.sleeve,
                ],
            )
            .map_err(unavailable)?;
        }
        for pending in &record.pending {
            tx.execute(
                "INSERT INTO book_pending
                        (account_id, instrument_id, side, value_date, quantity, failing, sleeve)
                 VALUES ($1, $2, $3, $4, $5::text::numeric, $6, $7)",
                &[
                    &account_id,
                    &record.instrument_id,
                    &record.side,
                    &pending.value_date,
                    &numeric(&pending.quantity).unwrap_or_else(|| "0".into()),
                    &pending.state.as_ref().is_some_and(|state| state.failing),
                    &record.sleeve,
                ],
            )
            .map_err(unavailable)?;
        }
    }
    for record in &changes.breaks {
        let change = record.last_change.clone().unwrap_or_default();
        let (instrument, subject) = subject_named(record);
        let resolution = match record.resolution.as_ref() {
            _ if record.state == BreakState::Open as i32 => "",
            Some(held) if held.cleared_at.is_some() => "cleared",
            Some(held) if !held.explanation.is_empty() => "explanation",
            Some(_) => "entries",
            None => "",
        };
        tx.execute(
            "INSERT INTO book_break
                    (account_id, break_id, state, instrument_id, partition, sequence, category,
                     subject, first_seen, last_seen, recorded_by, cause, resolution, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             ON CONFLICT (account_id, break_id) DO UPDATE
                SET state = EXCLUDED.state, instrument_id = EXCLUDED.instrument_id,
                    partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    category = EXCLUDED.category, subject = EXCLUDED.subject,
                    first_seen = EXCLUDED.first_seen, last_seen = EXCLUDED.last_seen,
                    recorded_by = EXCLUDED.recorded_by, cause = EXCLUDED.cause,
                    resolution = EXCLUDED.resolution, record = EXCLUDED.record",
            &[
                &account_id,
                &record.break_id,
                &record.state,
                &instrument,
                &change.partition,
                &(change.sequence as i64),
                &record.category,
                &subject,
                &record.first_seen_date,
                &record.last_seen_date,
                &actor_named(record.recorded_by.as_ref()),
                &record
                    .confirmed_cause
                    .as_ref()
                    .map(|cause| cause.category)
                    .unwrap_or_default(),
                &resolution,
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for record in &changes.figures {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_figures
                    (account_id, agreement_key, business_date, partition, sequence, statement_id,
                     record)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (account_id, agreement_key, business_date) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    statement_id = EXCLUDED.statement_id, record = EXCLUDED.record",
            &[
                &account_id,
                &agreement_key(record.agreement.as_ref()),
                &record.business_date,
                &change.partition,
                &(change.sequence as i64),
                &record
                    .source
                    .as_ref()
                    .map(|source| source.statement_id.clone())
                    .unwrap_or_default(),
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    if let Some(record) = &changes.attributes {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_attributes
                    (account_id, partition, sequence, base_currency_code, lot_relief_default,
                     opening_as_of, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (account_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    base_currency_code = EXCLUDED.base_currency_code,
                    lot_relief_default = EXCLUDED.lot_relief_default,
                    opening_as_of = EXCLUDED.opening_as_of, record = EXCLUDED.record",
            &[
                &account_id,
                &change.partition,
                &(change.sequence as i64),
                &record.base_currency_code,
                &record.lot_relief_default,
                &record
                    .opening_balance
                    .as_ref()
                    .map(|opening| opening.as_of_date.clone())
                    .unwrap_or_default(),
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    project_orders(tx, account_id, changes)?;
    Ok(())
}

/// The order path's records an entry changed (W11.13, contract v22).
fn project_orders(tx: &mut Transaction<'_>, account_id: &str, changes: &Changes) -> Result<()> {
    for (record, _) in &changes.orders {
        let change = record.last_change.clone().unwrap_or_default();
        let status = record.status.clone().unwrap_or_default();
        let ordered = status
            .quantities
            .as_ref()
            .and_then(|quantities| numeric(&quantities.ordered));
        let expires_at = changes
            .order_expiries
            .get(&record.order_id)
            .copied()
            .flatten();
        tx.execute(
            "INSERT INTO book_order
                    (account_id, order_id, partition, sequence, state, instrument_id, side,
                     sleeve, ordered, parent_order_id, expires_at_ns, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::text::numeric, $10, $11, $12)
             ON CONFLICT (account_id, order_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    state = EXCLUDED.state, ordered = EXCLUDED.ordered,
                    expires_at_ns = EXCLUDED.expires_at_ns, record = EXCLUDED.record",
            &[
                &account_id,
                &record.order_id,
                &change.partition,
                &(change.sequence as i64),
                &status.state,
                &record.instrument_id,
                &record.side,
                &record.sleeve,
                &ordered,
                &record
                    .link
                    .as_ref()
                    .map(|link| link.parent_order_id.clone())
                    .unwrap_or_default(),
                &expires_at,
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for (record, _) in &changes.placements {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_placement
                    (account_id, placement_id, order_id, connectivity_instance_id, partition,
                     sequence, state, quantity, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8::text::numeric, $9)
             ON CONFLICT (account_id, placement_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    state = EXCLUDED.state, quantity = EXCLUDED.quantity,
                    record = EXCLUDED.record",
            &[
                &account_id,
                &record.placement_id,
                &record.order_id,
                &record.connectivity_instance_id,
                &change.partition,
                &(change.sequence as i64),
                &record
                    .status
                    .as_ref()
                    .map(|status| status.state)
                    .unwrap_or_default(),
                &numeric(&record.quantity),
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for record in &changes.executions {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_execution
                    (account_id, execution_id, order_id, placement_id, partition, sequence,
                     quantity, price, trade_date, supersedes, record, state)
             VALUES ($1, $2, $3, $4, $5, $6, $7::text::numeric, $8::text::numeric, $9, $10, $11,
                     $12)
             ON CONFLICT (account_id, execution_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    order_id = EXCLUDED.order_id, placement_id = EXCLUDED.placement_id,
                    state = EXCLUDED.state, record = EXCLUDED.record",
            &[
                &account_id,
                &record.execution_id,
                &record.order_id,
                &record.placement_id,
                &change.partition,
                &(change.sequence as i64),
                &numeric(&record.quantity),
                &record
                    .price
                    .as_ref()
                    .and_then(|price| numeric(&price.amount)),
                &record.trade_date,
                &record.supersedes,
                &record.encode_to_vec(),
                &record.state,
            ],
        )
        .map_err(unavailable)?;
    }
    for record in &changes.unplaced {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_unplaced
                    (account_id, unplaced_id, partition, sequence, fact_kind, reason,
                     instance_id, placed, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (account_id, unplaced_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    placed = EXCLUDED.placed, record = EXCLUDED.record",
            &[
                &account_id,
                &record.unplaced_id,
                &change.partition,
                &(change.sequence as i64),
                &record.fact_kind,
                &record.reason,
                &record
                    .raw_record
                    .as_ref()
                    .map(|raw| raw.instance_id.clone())
                    .unwrap_or_default(),
                &record.placed_by.is_some(),
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for record in &changes.locates {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_locate
                    (account_id, locate_record_id, partition, sequence, locate_id, record)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (account_id, locate_record_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    locate_id = EXCLUDED.locate_id, record = EXCLUDED.record",
            &[
                &account_id,
                &record.locate_record_id,
                &change.partition,
                &(change.sequence as i64),
                &record.locate_id,
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for record in &changes.instructions {
        let change = record.last_change.clone().unwrap_or_default();
        let target = record.target.clone().unwrap_or_default();
        let level = meridian_domain::v1::SetterLevel::try_from(record.setter_level)
            .unwrap_or(meridian_domain::v1::SetterLevel::Unspecified);
        tx.execute(
            "INSERT INTO book_instruction
                    (instruction_key, account_id, partition, sequence, value, setter_level, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (instruction_key) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    value = EXCLUDED.value, record = EXCLUDED.record",
            &[
                &crate::order_decide::instruction_key(&target, level),
                &account_id,
                &change.partition,
                &(change.sequence as i64),
                &record.value,
                &record.setter_level,
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    // Contract v24: bookings, alerts and a block's members (W11.1, W11.30,
    // W11.35).
    for record in &changes.bookings {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_booking
                    (account_id, booking_id, partition, sequence, state, order_id, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (account_id, booking_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    state = EXCLUDED.state, record = EXCLUDED.record",
            &[
                &account_id,
                &record.booking_id,
                &change.partition,
                &(change.sequence as i64),
                &record.state,
                &record.order_id,
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for record in &changes.alerts {
        let change = record.last_change.clone().unwrap_or_default();
        tx.execute(
            "INSERT INTO book_alert
                    (account_id, alert_id, partition, sequence, state, kind, record)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (account_id, alert_id) DO UPDATE
                SET partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                    state = EXCLUDED.state, record = EXCLUDED.record",
            &[
                &account_id,
                &record.alert_id,
                &change.partition,
                &(change.sequence as i64),
                &record.state,
                &record.kind,
                &record.encode_to_vec(),
            ],
        )
        .map_err(unavailable)?;
    }
    for (record, _) in &changes.orders {
        // A block's members, and from contract v27 a net's: in no other
        // live block or net (W11.1).
        for member in &crate::booking::joined_members(record) {
            tx.execute(
                "INSERT INTO book_block_member (block_order_id, member_order_id, account_id)
                 VALUES ($1, $2, $3) ON CONFLICT (block_order_id, member_order_id) DO NOTHING",
                &[&record.order_id, member, &account_id],
            )
            .map_err(unavailable)?;
        }
    }
    for (change_request_id, order_id, placement_id) in &changes.change_requests {
        tx.execute(
            "INSERT INTO book_change_request (change_request_id, account_id, order_id, placement_id)
             VALUES ($1, $2, $3, $4) ON CONFLICT (change_request_id) DO NOTHING",
            &[change_request_id, &account_id, order_id, placement_id],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// Each order an entry changed, with the entry: an order's history.
fn project_order_entries(
    tx: &mut Transaction<'_>,
    account_id: &str,
    entry_id: &str,
    first_sequence: u64,
    changes: &Changes,
) -> Result<()> {
    for (record, _) in &changes.orders {
        tx.execute(
            "INSERT INTO book_order_entry (account_id, order_id, entry_id, first_sequence)
             VALUES ($1, $2, $3, $4) ON CONFLICT (order_id, entry_id) DO NOTHING",
            &[
                &account_id,
                &record.order_id,
                &entry_id,
                &(first_sequence as i64),
            ],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// Every record of an account, as one replay of its journal makes them: what
/// a rebuild writes.
fn all_changes(book: &Book) -> Result<Changes> {
    let mut changes = Changes::default();
    for position in book.positions.values() {
        changes.positions.push((
            position.record(&book.account_id)?,
            meridian_domain::exact::Exact::ZERO,
        ));
    }
    changes.breaks = book.breaks.values().cloned().collect();
    changes.figures = book.figures.values().cloned().collect();
    changes.attributes = book.attributes.clone();
    let ledger = &book.ledger;
    for (id, held) in &ledger.orders {
        changes
            .orders
            .push((ledger.order_record(id, true)?, Vec::new()));
        changes
            .order_expiries
            .insert(id.clone(), crate::orders::due_at(held));
    }
    for id in ledger.placements.keys() {
        changes
            .placements
            .push((ledger.placement_record(id)?, Vec::new()));
    }
    changes.executions = ledger
        .executions
        .values()
        .map(|held| held.execution.clone())
        .collect();
    changes.unplaced = ledger.unplaced.values().cloned().collect();
    for id in ledger.locates.keys() {
        changes.locates.push(ledger.locate_record(id)?);
    }
    changes.instructions = ledger.instructions.values().cloned().collect();
    for id in ledger.bookings.keys() {
        changes.bookings.push(ledger.booking_record(id)?);
    }
    changes.alerts = ledger.alerts.values().cloned().collect();
    changes.change_requests = ledger
        .changes
        .values()
        .map(|request| {
            (
                request.change_request_id.clone(),
                request.order_id.clone(),
                request.placement_id.clone(),
            )
        })
        .collect();
    Ok(changes)
}

/// The scope as a parameter: `None` for everything, else the accounts.
fn scope_param(scope: &Scope) -> Option<Vec<String>> {
    match scope {
        Scope::Everything => None,
        Scope::Within(accounts) => Some(accounts.iter().cloned().collect()),
    }
}

/// A watermark as two arrays, for `unnest`.
fn mark_params(mark: &Mark) -> (Vec<String>, Vec<i64>) {
    (
        mark.keys().cloned().collect(),
        mark.values().map(|sequence| *sequence as i64).collect(),
    )
}

const ABOVE: &str =
    "sequence > COALESCE((SELECT w.s FROM unnest($3::text[], $4::bigint[]) AS w(p, s)
                                         WHERE w.p = partition), 0)";

/// Without a watermark the arrays are still named, or Postgres cannot type
/// the parameters.
const UNUSED_MARK: &str = "$3::text[] IS NOT NULL AND $4::bigint[] IS NOT NULL";
const UNUSED_MARK_AND_NOT_REMOVED: &str =
    "$3::text[] IS NOT NULL AND $4::bigint[] IS NOT NULL AND NOT removed";

fn decoded<M: Message + Default>(rows: Vec<Row>, column: usize) -> Result<Vec<M>> {
    rows.into_iter()
        .map(|row| {
            let bytes: Vec<u8> = row.get(column);
            M::decode(bytes.as_slice()).map_err(unreadable)
        })
        .collect()
}

/// How many times an act follows its account to another partition before it
/// is refused: a move between the guess and the lock is rare, two rarer.
const MOVES_FOLLOWED: usize = 4;

/// A batch's transaction that did not commit.
enum Unbatched {
    /// Nothing in it can commit now -- no connection, the epoch fenced, the
    /// commit itself failed -- so each command is answered this.
    Whole(StoreError),
    /// An unexpected database error mid-batch: the batch is tried again one
    /// command at a time, so it is refused only for the command it was.
    Broken(StoreError),
    /// Its head let go here, and the record's row names this writer's
    /// group and this database, open (M2 4.2 step 5; DL 2026-12-20, ruling
    /// A): opened by this writer from the record outside the batch's
    /// transaction, then the batch tried again.
    Opens(meridian_changes::assignment::Assigned),
}

impl Unbatched {
    /// An open owed once more after this writer's own open from the
    /// record: held, to be asked again, never opened twice in one batch.
    fn settled(self) -> Self {
        match self {
            Unbatched::Opens(_) => Unbatched::Whole(StoreError::Held(
                "a partition moved into this writer group is opening: ask again in a moment".into(),
            )),
            other => other,
        }
    }

    /// What each command of the batch is answered.
    fn refusal(self) -> StoreError {
        match self.settled() {
            Unbatched::Whole(failed) | Unbatched::Broken(failed) => failed,
            Unbatched::Opens(_) => StoreError::Held(String::new()),
        }
    }
}

/// The same refusal again, for each command of a batch.
fn again(failed: &StoreError) -> StoreError {
    match failed {
        StoreError::Fenced(fenced) => StoreError::Fenced(*fenced),
        StoreError::Unavailable(words) => StoreError::Unavailable(words.clone()),
        StoreError::Held(words) => StoreError::Held(words.clone()),
        StoreError::ShardFenced(fenced) => StoreError::ShardFenced(fenced.clone()),
        StoreError::NotOwned { partition, group } => StoreError::NotOwned {
            partition: partition.clone(),
            group: *group,
        },
        other => StoreError::Unavailable(other.to_string()),
    }
}

/// Where the record holds an account, as [`PostgresStore::found`] read it.
enum Found {
    /// In the partition this database's row names.
    Here(String),
    /// In no database's row: the partition an account starts in -- or,
    /// where the record placed it first and the book's row was not made,
    /// the record's (DL 2026-12-20, rows part 5 item 4, Q1). Its act makes
    /// its row there.
    Nowhere(String),
    /// In the partition another database's row names, that database its
    /// home: placed or opened there.
    Elsewhere(String),
    /// Closed in another database toward this partition, and not opened
    /// in it yet.
    Opening(String),
    /// Closed here toward this partition, another database's, and its row
    /// in the ownership record not switched yet: the record still names
    /// the partition it was closed in, this group's.
    Switching(String),
}

/// An account's placement not read from every database of the book: its
/// act is refused to be asked again, never decided on what was read.
fn unread(account_id: &str, why: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(format!(
        "account {account_id}'s placement was not read from every database of the book ({why}): ask again in a moment"
    ))
}

impl PostgresStore {
    /// The partition `account_id` was last found in by this store; where it
    /// has not been, the partition an account starts in.
    fn placed(&self, account_id: &str) -> String {
        self.placed
            .lock()
            .expect("placements poisoned")
            .get(account_id)
            .cloned()
            .unwrap_or_else(|| first_partition_of(account_id).to_string())
    }

    /// Where the record holds `account_id` now (section 6.8: a writer
    /// group hands a command on only after reading the record). Its row
    /// here is the record where it names a partition this database is home
    /// to. A row naming another database's partition is a close's: toward
    /// it and not opened there yet, or opened there and not let go here (a
    /// let-go that failed) -- so that database's row is read, and of two
    /// rows that each name the other's database the one whose close no
    /// database holds an open of is the account's (the review of
    /// 2026-11-24, finding 2). Asked before any batch's transaction, never
    /// under a partition's lock, and each other database for
    /// [`HEAD_CHECKOUT`] at most (finding 3); one that does not answer
    /// refuses the act to be asked again, never taken for holding no row
    /// (finding 1).
    fn found(&self, account_id: &str) -> Result<Found> {
        let here: Option<String> = self
            .conn()?
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0));
        // Only an account moves between partitions, and only where the
        // book has several: any other key's row here, or none, is its
        // record, and no other database is asked for it.
        if !crate::store::is_account(account_id) || self.partitions < 2 {
            return Ok(match here {
                Some(here) => Found::Here(here),
                None => Found::Nowhere(first_partition_of(account_id).to_string()),
            });
        }
        let others = self.other_databases();
        let Some(here) = here else {
            // No row here. Where the record is wired, it decides, no other
            // database asked (M2 4.5; DL 2026-12-20, rows part 5 item 4, Q1
            // and Q3): another group's
            // partition is that group's to answer for -- it reads its own
            // rows, so a row the record has not moved yet costs one more
            // hand-on, never a wrong answer -- and one of this group's by
            // the cause of its newest change.
            if let Some(found) = self.found_in_record(account_id)? {
                return Ok(found);
            }
            // INTERIM(v32): every other database is asked for an account where no record is wired -- compose adopts with none -- until rows PR 1b deletes this probe and the record alone answers (DL 2026-12-21, rows PR 1 scope)
            let mut held = Vec::new();
            for other in &others {
                if let Some(named) = other.account_row_asked(account_id)? {
                    held.push((other, named));
                }
            }
            if held.is_empty() {
                return Ok(Found::Nowhere(first_partition_of(account_id).to_string()));
            }
            if let Some((_, named)) = held.iter().find(|(other, named)| other.is_home_of(named)) {
                return Ok(Found::Elsewhere(named.clone()));
            }
            // Closes' rows alone: the one not opened is where it goes.
            if held.len() == 1 {
                return Ok(Found::Opening(held.remove(0).1));
            }
            for (other, named) in &held {
                if other.closed_unopened(account_id, named)? {
                    return Ok(Found::Opening(named.clone()));
                }
            }
            return Err(unread(
                account_id,
                "its databases' rows name no one partition",
            ));
        };
        let Some(home) = self
            .home_of(&here)
            .filter(|home| !std::ptr::eq(home.as_ref(), self))
        else {
            return Ok(Found::Here(here));
        };
        // Closed here toward another database's partition, and the record
        // still names a partition of this group's: its switch in the
        // record, this group's to make, is not made yet (M2 4.2, between
        // steps 2 and 4: the account has no writer). Held here for it --
        // the record's group answers for it, and the other group hands a
        // write of it here by the record's row -- never handed to the
        // group it goes to, which would hand it back by that row until
        // its caller's deadline.
        //
        // Where the record is wired, its row decides and no other
        // database is asked (M2 4.5, "which wins: the record's row"; DL
        // 2026-12-20, rows part 5 item 4, Q3; T11): switched, the account
        // is the group's whose partition the record names, opened there or
        // not -- that group holds a write of it for its open. A record
        // that does not answer refuses, to be asked again, naming the
        // control database: never taken for no row, nor the other
        // databases asked in its place (M2 section 5 rule 8). The record
        // holding no row of it, this database's own row is all that is
        // known: its partition's writer decides under its lock.
        match self.recorded(account_id)? {
            Some(Some(named)) if named != here && self.groups.owns(&named) => {
                return Ok(Found::Switching(here))
            }
            Some(Some(named)) => return Ok(Found::Elsewhere(named)),
            Some(None) => return Ok(Found::Here(here)),
            // No record wired: the other databases' rows, as before it.
            None => {}
        }
        match home.account_row_asked(account_id)? {
            // Closed toward it, not opened there yet.
            None => Ok(Found::Here(here)),
            // Opened there, not let go here.
            Some(there) if home.is_home_of(&there) => Ok(Found::Elsewhere(there)),
            // Each names another's: the close not opened is the account's.
            Some(_) if self.closed_unopened(account_id, &here)? => Ok(Found::Here(here)),
            Some(there) if home.closed_unopened(account_id, &there)? => Ok(Found::Opening(there)),
            Some(_) => Err(unread(
                account_id,
                "its databases' rows name no one partition",
            )),
        }
    }

    /// The book's other databases' stores; none where it has one database.
    fn other_databases(&self) -> Vec<Arc<PostgresStore>> {
        self.databases
            .get()
            .map(|linked| {
                linked
                    .iter()
                    .filter_map(std::sync::Weak::upgrade)
                    .filter(|store| !std::ptr::eq(store.as_ref(), self))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The store of the database `partition` is written in: the one the
    /// record named for it, else its writer group's home
    /// ([`Self::database_of_partition`]; M2 2.3, A11). None where the book
    /// has one database.
    fn home_of(&self, partition: &str) -> Option<Arc<PostgresStore>> {
        let linked = self.databases.get().filter(|linked| linked.len() > 1)?;
        linked
            .get(self.database_of_partition(partition, None) as usize)?
            .upgrade()
    }

    /// Whether this database is the one `partition` is written in
    /// ([`Self::home_of`]).
    fn is_home_of(&self, partition: &str) -> bool {
        self.home_of(partition)
            .is_some_and(|home| std::ptr::eq(home.as_ref(), self))
    }

    /// A read asked of this database for another's act (the review of
    /// 2026-11-24, findings 1 and 3): on a connection waited for
    /// [`HEAD_CHECKOUT`] at most, each statement given as long, and any
    /// failure the act's refusal to be asked again -- never an answer.
    fn asked<T>(
        &self,
        account_id: &str,
        read: impl FnOnce(&mut Transaction<'_>) -> std::result::Result<T, postgres::Error>,
    ) -> Result<T> {
        let failed = |failed: &dyn std::fmt::Display| unread(account_id, failed);
        let mut conn = self
            .pool
            .get_timeout(HEAD_CHECKOUT)
            .map_err(|refused| failed(&refused))?;
        transaction::read(
            &mut conn,
            |refused| failed(&refused),
            |tx| {
                tx.batch_execute(&format!(
                    "SET LOCAL statement_timeout = {}",
                    HEAD_CHECKOUT.as_millis()
                ))
                .map_err(|refused| failed(&refused))?;
                read(tx).map_err(|refused| failed(&refused))
            },
        )
    }

    /// [`Self::account_row`], asked for another database's act.
    fn account_row_asked(&self, account_id: &str) -> Result<Option<String>> {
        self.asked(account_id, |tx| {
            Ok(tx
                .query_opt(
                    "SELECT partition FROM book_account WHERE account_id = $1",
                    &[&account_id],
                )?
                .map(|row| row.get(0)))
        })
    }

    /// Whether this database holds a close of `account_id` toward
    /// `partition` that no database of the book holds the open of: the
    /// account is between that close and its open. A close is an entry of
    /// the account-moved kind, read by what it carries -- never told by
    /// its key's shape, which a caller's command kept before such keys
    /// were refused may have (the second review of #149, 2026-11-24).
    fn closed_unopened(&self, account_id: &str, partition: &str) -> Result<bool> {
        let rows = self.asked(account_id, |tx| {
            tx.query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry WHERE account_id = $1 AND kind = $2"
                ),
                &[&account_id, &crate::journal::ACCOUNT_MOVED],
            )
        })?;
        let mut closes = Vec::new();
        for row in &rows {
            let entry = entry_of(row)?;
            if crate::journal::closes(&entry).as_deref() != Some(partition) {
                continue;
            }
            if let Some(moved) = crate::journal::moved_of(&entry) {
                closes.push((moved.from_partition, moved.closing_sequence));
            }
        }
        if closes.is_empty() {
            return Ok(false);
        }
        let Some(linked) = self.databases.get() else {
            return Ok(false);
        };
        let databases: Vec<Arc<PostgresStore>> =
            linked.iter().filter_map(std::sync::Weak::upgrade).collect();
        for (from, closing) in closes {
            let key = crate::moves::open_key(account_id, &from, closing);
            let mut opened = false;
            for database in &databases {
                opened |= database.asked(account_id, |tx| {
                    Ok(tx
                        .query_opt(
                            "SELECT 1 FROM book_entry
                              WHERE account_id = $1 AND idempotency_key = $2 AND kind = $3
                                AND sender IN ('book', '')",
                            &[&account_id, &key, &crate::journal::ACCOUNT_MOVED],
                        )?
                        .is_some())
                })?;
            }
            if !opened {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn place(&self, account_id: &str, partition: &str) {
        let mut placed = self.placed.lock().expect("placements poisoned");
        if placed.get(account_id).map(String::as_str) != Some(partition) {
            placed.insert(account_id.to_string(), partition.to_string());
        }
    }

    /// `partition`'s lane: the commands waiting for its transaction in flight.
    fn lane(&self, partition: &str) -> Arc<Lane> {
        Arc::clone(
            self.lanes
                .lock()
                .expect("lanes poisoned")
                .entry(partition.to_string())
                .or_default(),
        )
    }

    /// How many commands wait in `partition`'s lane for its transaction in
    /// flight (section 6.5): what a test of group commit waits on, never a
    /// sleep.
    pub fn waiting(&self, partition: &str) -> usize {
        self.lane(partition).waiting()
    }

    /// One batch of `partition`'s commands in one transaction (section 6.5),
    /// each answered its own outcome in order. An unexpected database error
    /// mid-batch tries the batch again one command at a time.
    fn batch(
        &self,
        partition: &str,
        batch: &[Pending],
        decider: &mut Decider<'_, '_>,
    ) -> Vec<Result<Acted>> {
        // How long the partition's lane was busy (step 3d; the profile's
        // advice on writer groups, approved 2026-11-14).
        let began = std::time::Instant::now();
        let outcomes = self.batch_timed(partition, batch, decider);
        meridian_changes::busy::record(partition, began.elapsed(), meridian_changes::now_ns());
        outcomes
    }

    fn batch_timed(
        &self,
        partition: &str,
        batch: &[Pending],
        decider: &mut Decider<'_, '_>,
    ) -> Vec<Result<Acted>> {
        let tried = match self.try_batch(partition, batch, decider) {
            // Moved into this writer's group and not opened yet: opened
            // here from the record, then the batch again (M2 4.2 step 5).
            Err(Unbatched::Opens(row)) => match self.open_moved_in(partition, &row) {
                Ok(_) => self.try_batch(partition, batch, decider),
                Err(failed) => Err(Unbatched::Whole(failed)),
            },
            tried => tried,
        };
        // Each outcome with the epoch its transaction committed under: the
        // head row's, as its commit read it under the row's lock, carried
        // out with the batch (M2 3.3; 7.1 I1). What its entries say in the
        // store, so what its changes are told under: never the seat's, read
        // after the commit, which a partition moved into this group is held
        // above (2.3).
        let (epochs, outcomes): (Vec<u64>, Vec<Result<Acted>>) =
            match tried.map_err(Unbatched::settled) {
                Ok((epoch, outcomes)) => (vec![epoch; outcomes.len()], outcomes),
                Err(Unbatched::Broken(failed)) if batch.len() > 1 => {
                    tracing::warn!(
                        partition,
                        commands = batch.len(),
                        %failed,
                        "a batch's transaction failed: each of its commands is tried alone"
                    );
                    batch
                        .iter()
                        .map(|pending| {
                            match self
                                .try_batch(partition, std::slice::from_ref(pending), decider)
                                .map_err(Unbatched::settled)
                            {
                                Ok((epoch, mut alone)) => {
                                    (epoch, alone.pop().unwrap_or_else(|| Err(again(&failed))))
                                }
                                Err(unbatched) => (0, Err(unbatched.refusal())),
                            }
                        })
                        .unzip()
                }
                Err(unbatched) => {
                    let failed = unbatched.refusal();
                    return batch.iter().map(|_| Err(again(&failed))).collect();
                }
            };
        // Its commits told in their order, the batch's whole page at once:
        // a page for each run of them committed under one epoch (commands
        // tried alone each have their own transaction).
        if let Some(observer) = self.committed.lock().expect("observer poisoned").as_ref() {
            let mut run: Vec<&Decided> = Vec::new();
            let mut under = 0;
            for (outcome, epoch) in outcomes.iter().zip(&epochs) {
                if let Ok(Acted::Committed(decided)) = outcome {
                    if !run.is_empty() && *epoch != under {
                        observer(under, &run);
                        run.clear();
                    }
                    under = *epoch;
                    run.push(decided.as_ref());
                }
            }
            if !run.is_empty() {
                observer(under, &run);
            }
        }
        outcomes
    }

    /// Answers, with the outcomes, the epoch the batch's entries were
    /// committed under: the head row's, read under its lock.
    fn try_batch(
        &self,
        partition: &str,
        batch: &[Pending],
        decider: &mut Decider<'_, '_>,
    ) -> std::result::Result<(u64, Vec<Result<Acted>>), Unbatched> {
        let whole = |failed: postgres::Error| Unbatched::Whole(unavailable(failed));
        let mut conn = self.conn().map_err(Unbatched::Whole)?;
        transaction::write_ending(
            &mut conn,
            whole,
            |tx| {
                // Held while a move switches the partition (step 3d; section 6.8):
                // its switch holds the lock, and a batch waits for it at most
                // `moves.holdSeconds`, then is answered OVERLOADED with a
                // retry-after.
                // The bound set in the same statement as the lock, so a batch takes
                // no more round trips than it did.
                // Never past the caller's deadline (section 6.8).
                let hold_ms = crate::moves::hold_now().as_millis().max(1).to_string();
                tx.execute(
            "SELECT pg_advisory_xact_lock($1)
               FROM (SELECT set_config('lock_timeout', $2, true)) AS bounded",
            &[&partition_lock(partition), &hold_ms],
        )
        .map_err(|failed| match failed.code() {
            Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE) => {
                Unbatched::Whole(StoreError::Held(format!(
                    "partition {partition} is switching to another writer group: ask again in a moment"
                )))
            }
            _ => whole(failed),
        })?;
                // The head under its lock, its epoch the writer's (step 3a), checked
                // once for the batch (section 6.5): a batch commits only while the
                // head row's epoch is its own.
                let read_head = |tx: &mut postgres::Transaction<'_>| {
                    tx.query_opt(
                        "SELECT sequence, epoch, last_digest, writer_group, generation, state
                   FROM book_partition_head WHERE partition = $1 FOR UPDATE",
                        &[&partition],
                    )
                    .map_err(whole)
                };
                let held = match read_head(tx)? {
                    Some(held) => held,
                    // None at this database: made here, empty, under N1's
                    // check, in this transaction, nothing read elsewhere
                    // (DL 2026-12-19, the absent-head consensus); then read
                    // as any head is.
                    None => {
                        self.make_absent_head(tx, partition)
                            .map_err(Unbatched::Whole)?;
                        read_head(tx)?.ok_or_else(|| {
                            Unbatched::Whole(StoreError::Unavailable(format!(
                                "the book has no partition {partition}"
                            )))
                        })?
                    }
                };
                // A head let go here, or held above this writer's token for
                // it: the record's row decides, where the record is wired
                // (M2 4.2 step 5; 7.1: the refreshed map is the learn; DL
                // 2026-12-20, ruling A). Open naming this writer's group and
                // this database, this member's seat still its own: its token
                // learnt, and a head let go opened by this writer from the
                // record before the batch. Open naming another group, the
                // head let go: not the owner, naming the row's group. Open
                // naming this group in another database, the head let go:
                // learnt, and routed there by its book (R5 F3). Any
                // other row -- moving, or none -- leaves the head to decide
                // as before. Not read, this partition's batch alone is
                // refused, to be asked again, naming the control database:
                // never compared, so never fenced (M2 6.1; rule 8; T12).
                let let_go = held.get::<_, &str>(5) == meridian_changes::moves::LET_GO;
                let above = meridian_changes::token::Token {
                    generation: u32::try_from(held.get::<_, i32>(4)).unwrap_or_default(),
                    epoch: held.get::<_, i64>(1) as u64,
                } > self.fence.token_of(partition);
                if (let_go || above) && self.looks_up_in_record() {
                    if let Some(row) = self.row_in_record(partition).map_err(Unbatched::Whole)? {
                        if self
                            .mine_to_learn(partition, &row)
                            .map_err(Unbatched::Whole)?
                        {
                            self.fence.learn(partition, row.token, row.database);
                            self.groups.assign(partition, Some(row.writer_group));
                            if let_go {
                                return Err(Unbatched::Opens(row));
                            }
                        } else if let_go
                            && self
                                .learnt_elsewhere(partition, &row)
                                .map_err(Unbatched::Whole)?
                        {
                            return Err(Unbatched::Whole(StoreError::NotOwned {
                                partition: partition.to_string(),
                                group: row.writer_group,
                            }));
                        } else if let_go
                            && row.moving_to.is_none()
                            && row.writer_group != self.groups.mine()
                            && row.writer_group < self.groups.count()
                        {
                            self.groups.assign(partition, Some(row.writer_group));
                            return Err(Unbatched::Whole(StoreError::NotOwned {
                                partition: partition.to_string(),
                                group: row.writer_group,
                            }));
                        }
                    }
                }
                // Another writer group named the partition's owner (step 3d; ruled
                // 2026-11-14): moved to it, so the batch is handed to it -- read
                // before the epoch, as a move is never a fence.
                let named = held.get::<_, Option<i32>>(3).map(|group| group as u32);
                self.groups.assign(partition, named);
                if let Some(group) = named.filter(|group| *group != self.groups.mine()) {
                    if group < self.groups.count() {
                        return Err(Unbatched::Whole(StoreError::NotOwned {
                            partition: partition.to_string(),
                            group,
                        }));
                    }
                }
                // An item its member holds and does not serve -- its
                // database's raise not committed for it (M2 4.1, the new
                // owner's side, per item; E3) -- is refused by name, never
                // decided without it, and never looked for or raised elsewhere.
                if let Err(why) = self.fence.serves(partition) {
                    return Err(Unbatched::Whole(StoreError::Unavailable(why)));
                }
                // Written where its head is (step 3d; ruled 2026-11-14): another
                // of the book's databases holding it further on under this group --
                // the database count was raised and it is not moved home yet, or a
                // move home has just switched it -- and the batch is this group's
                // to write there: NotOwned naming this group, which its book routes
                // again by head, never begun or committed twice.
                if self.headed_elsewhere(partition, held.get::<_, i64>(0).max(0) as u64)? {
                    return Err(Unbatched::Whole(StoreError::NotOwned {
                        partition: partition.to_string(),
                        group: self.groups.mine(),
                    }));
                }
                let mut epoch = held.get::<_, i64>(1) as u64;
                // Let go (M2 3.3): a move between databases let it go here and
                // its target has not opened it yet, or opened it elsewhere --
                // admitting nothing under any token, never a fence (the
                // review's C3). The write waits.
                if held.get::<_, &str>(5) == meridian_changes::moves::LET_GO {
                    return Err(Unbatched::Whole(StoreError::Held(format!(
                        "partition {partition} is moving between databases: ask again in a moment"
                    ))));
                }
                // The compare under the head's lock (M2 3.3): lower than the
                // head, refused; equal, it passes; higher -- a head this
                // writer's takeover did not reach, as one never written,
                // made at the control partition's epoch for a partition
                // another group owned (make_partitions, a raised
                // `bor.partitions`; CI 43626539705) -- raised to this
                // writer's epoch, and it passes. Only a head this group owns
                // and holds its epoch for: one that names another group
                // (one past this member's count, section 6.3), one another
                // group's takeover raised (`raised_by_a_takeover`), or one
                // of a group whose own epoch is no longer this writer's,
                // refuses, as before. And a head never written ABOVE this
                // writer's epoch -- made at the control partition's after
                // another group's later takeover -- is taken at this
                // writer's own under the same guards, its own group's row
                // holding exactly this epoch: no entry is under it, and no
                // takeover's record names it (step 3d; section 6.8; the
                // review of 1dffd174, point 1; PR CI 46568176771). It is
                // read before the compare, which says a lower epoch to the
                // process and steps its member down.
                // Compared as tokens, generation then epoch (M2 3.1).
                // One read of the fence: the token compared is the token
                // written, both parts (R6; M2 2.3).
                // This writer's token for this item (M2 2.3: a token per
                // item), the seat's unless the record answered one above it.
                let token = self.fence.token_of(partition);
                let mine = token.epoch;
                let head_token = meridian_changes::token::Token {
                    generation: u32::try_from(held.get::<_, i32>(4)).unwrap_or_default(),
                    epoch,
                };
                let fenced = || {
                    Unbatched::Whole(
                        meridian_changes::Fenced {
                            mine: token,
                            head: head_token,
                        }
                        .into(),
                    )
                };
                // Only an epoch above at this writer's own generation: a
                // head at a later generation is never brought down to an
                // earlier one, whatever its epoch and written or not (R2;
                // M2 3.3, 4.7 step 4; restore 5.5, 5.7).
                let unwritten_above = held.get::<_, i64>(0) == 0
                    && head_token > token
                    && head_token.generation == token.generation
                    && mine != 0
                    && !self.fence.stopped()
                    && self.groups.several();
                let to = if unwritten_above {
                    Some(token)
                } else {
                    match self.fence.compare_item(partition, head_token) {
                        Ok(meridian_changes::Admitted::Held) => None,
                        Ok(meridian_changes::Admitted::Raises(to)) => Some(to),
                        Err(refused) => return Err(Unbatched::Whole(refused.into())),
                    }
                };
                if let Some(to) = to {
                    let own = own_epoch(&mut **tx, self.groups.mine()).map_err(Unbatched::Whole)?;
                    // The group's own epoch is its seat's: compared with the
                    // seat's token this writer holds, never an item's above
                    // it, which a move raised past the seat (M2 2.3; T17
                    // per item).
                    let seat = self.fence.token().epoch;
                    let ours = self.groups.owns(partition)
                        && named.is_none_or(|group| group == self.groups.mine())
                        && if unwritten_above {
                            own == Some(seat)
                        } else {
                            own.is_none_or(|own| own == seat)
                        }
                        && !raised_by_a_takeover(&mut **tx, partition, head_token)
                            .map_err(Unbatched::Whole)?;
                    if !ours {
                        // Above it and not this writer's to take: refused as
                        // the compare refuses a lower epoch, said to the process.
                        if unwritten_above {
                            if let Err(refused) = self.fence.compare_item(partition, head_token) {
                                return Err(Unbatched::Whole(refused.into()));
                            }
                        }
                        return Err(fenced());
                    }
                    tx.execute(
                        "UPDATE book_partition_head SET epoch = $2, generation = $3
                          WHERE partition = $1",
                        &[
                            &partition,
                            &(to.epoch as i64),
                            &i32::try_from(to.generation).unwrap_or(i32::MAX),
                        ],
                    )
                    .map_err(whole)?;
                    epoch = to.epoch;
                }
                // The epoch the entries are committed under: the head row's, which
                // the fence has just admitted as the writer's own -- never one read
                // before the connection was taken, which a connection opened on a
                // new database timeline raises (contract v30, stage C; failover-
                // repeat 43015006850, torn-write).
                let mut head = held.get::<_, i64>(0).max(0) as u64;
                // The partition's last digest, its chain's end (step 3b).
                let mut last_digest: Vec<u8> =
                    held.get::<_, Option<Vec<u8>>>(2).unwrap_or_default();
                let began = head;
                // Each command's plugin shard's epoch, checked once for the batch
                // under the head's lock (step 3d, checkpoint 5, item 32): a command
                // under a lower one refused alone, its row held for the batch.
                let stamps: Vec<Option<&crate::store::ShardStamp>> = batch
                    .iter()
                    .map(|pending| pending.command.shard.as_ref())
                    .collect();
                let mut fenced = if stamps.iter().all(Option::is_none) {
                    vec![Ok(()); batch.len()]
                } else {
                    meridian_changes::shard_fence::check(
                        tx,
                        meridian_changes::shard_fence::BOOK,
                        &stamps,
                    )
                    .map_err(whole)?
                }
                .into_iter();
                let mut outcomes = Vec::with_capacity(batch.len());
                for pending in batch {
                    if let Some(Err(refused)) = fenced.next() {
                        tracing::warn!(
                            detail = refused.detail(),
                            "a command refused by its shard's epoch"
                        );
                        outcomes.push(Err(StoreError::ShardFenced(refused)));
                        continue;
                    }
                    let outcome = self
                        .one(
                            tx,
                            partition,
                            epoch,
                            (&mut head, &mut last_digest),
                            pending,
                            decider,
                        )
                        .map_err(Unbatched::Broken)?;
                    outcomes.push(outcome);
                }
                if head != began {
                    tx.execute(
                "UPDATE book_partition_head SET sequence = $1, last_digest = $3 WHERE partition = $2",
                &[&(head as i64), &partition, &last_digest],
            )
            .map_err(|failed| Unbatched::Broken(unavailable(failed)))?;
                }
                Ok((epoch, outcomes))
            },
            // The batch's COMMIT, its outcome its own: what C2a maps (the
            // record-store spec's 3.5, "the sync helper maps a COMMIT error to
            // not known"). Reached only once every statement answered and the
            // transaction is whole.
            |outcomes, commit| {
                // INTERIM(v32): a COMMIT that fails here is answered unavailable, in words, and reaches the plugin as ABORTED, a final refusal, though the entry may be recorded (the record-store spec's section 13, row 3), until v32 item 2 codes it, with v32 item 10
                commit.commit().map_err(whole)?;
                Ok(outcomes)
            },
        )
    }

    /// One command of a batch, in its transaction: its outcome, or the
    /// database error that broke the batch. A refusal is its own and
    /// writes nothing; the batch goes on.
    fn one(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        epoch: u64,
        (head, last_digest): (&mut u64, &mut Vec<u8>),
        pending: &Pending,
        decider: &mut Decider<'_, '_>,
    ) -> Result<Result<Acted>> {
        let Command {
            account_id,
            message_id,
            idempotency_key,
            request,
            caller,
            ..
        } = &pending.command;
        // Its account's partition read again under the partition's lock
        // (section 6.3): an account found in another is acted on there.
        let here: Option<String> = tx
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[account_id],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0));
        // No row here, and the book has other databases (step 3d; section
        // 6.8; PR CI 45339243058): closed in another toward this partition
        // and not opened here yet -- this database holds no row of it
        // until its open copies it -- or in none. Which, the other
        // databases' rows say, and they are read before a transaction,
        // never under this partition's lock (the review of 2026-11-24,
        // findings 1 and 3): so it is answered moved to no partition,
        // and its act asks them and comes again. Never taken for one in
        // its first partition unasked.
        if here.is_none()
            && !pending.command.nowhere_else
            && !crate::moves::is_book_open(idempotency_key, &caller.sender)
            && crate::store::is_account(account_id)
            && self.partitions > 1
            && self.databases.get().is_some_and(|linked| linked.len() > 1)
        {
            // Left this partition, its close here and its row not -- the
            // partition moved into this database after the account left it
            // (M2 4.5): answered from the close, naming the partition the
            // close names. No other database or the record is asked.
            if let Some(to) = left_toward(tx, account_id, partition)? {
                return Ok(Err(StoreError::Left(to)));
            }
            return Ok(Err(StoreError::Moved(String::new())));
        }
        // In no database's row: where it was found to start (`found`) --
        // its first partition, or the record's first placement of it.
        let now = here.unwrap_or_else(|| {
            if pending.command.nowhere_else {
                partition.to_string()
            } else {
                first_partition_of(account_id).to_string()
            }
        });
        if now != partition {
            return Ok(Err(StoreError::Moved(now)));
        }
        // A duplicate is answered with the first's reply, nothing applied
        // (M8 3.2, 3.9): the same command by the same actor under the same
        // (account, sender, key); else the same command under the same
        // (account, sender, message). Another command under either, or the
        // same by another actor under the key, is refused. An entry kept
        // before its sender was (the expand, 3.8 step 6) is matched by the
        // same request alone. A batch's earlier command is seen: it is in
        // this transaction.
        if let Some(acted) = repeated(tx, account_id, caller, idempotency_key, message_id, request)?
        {
            return Ok(acted);
        }

        // From its latest snapshot and the journal's tail (contract v25,
        // W9.10), never the whole journal once one is kept.
        let (book, replayed) = book_from(tx, account_id, partition)?;
        // Between its move's close and its open, the account is held but
        // for the open (step 3d; the resilience spec's section 6.8).
        if let Some(to) = &book.moved_to {
            // Closed toward another partition this database does not see
            // opened (a move between databases, step 3d): acted on there.
            if to != partition {
                return Ok(Err(StoreError::Moved(to.clone())));
            }
            if !crate::moves::is_book_open(idempotency_key, &caller.sender) {
                return Ok(Err(StoreError::Held(format!(
                    "account {account_id} is moving to {to}: ask again in a moment"
                ))));
            }
        }
        // Decided by its own caller, each entry's body the decision asks for
        // read in this transaction (contract v26, W9.10). A read that failed
        // broke the transaction, and so the batch.
        let mut broke = None;
        let decided = pending.decide(decider, book, *head, |account, ids| {
            bodies_of(tx, account, ids).inspect_err(|failed| broke = Some(again(failed)))
        });
        if let Some(failed) = broke {
            return Err(failed);
        }
        let mut decided = match decided {
            Ok(decided) => decided,
            Err(refused) => return Ok(Err(refused)),
        };
        // Its place in the partition's chain (step 3b, integrity at rest).
        decided.entry.previous_digest = last_digest.clone();
        decided.entry.digest = meridian_changes::integrity::chained(
            &decided.entry.previous_digest,
            &decided.entry.canonical(),
        );
        let entry = &decided.entry;

        tx.execute(
            "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)
             ON CONFLICT (account_id) DO NOTHING",
            &[account_id, &partition],
        )
        .map_err(unavailable)?;
        tx.execute(
            "INSERT INTO book_entry (entry_id, account_id, partition, first_sequence, last_sequence,
                                     kind, effective_date, message_id, idempotency_key,
                                     committed_at_ns, meta, cause, body, reply, actor, request,
                                     epoch, previous_digest, digest, sender)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
                     $18, $19, $20)",
            &[
                &entry.entry_id,
                &entry.account_id,
                &entry.partition,
                &(entry.first_sequence as i64),
                &(entry.last_sequence as i64),
                &entry.meta.kind,
                &entry.meta.effective_date,
                &entry.message_id,
                &entry.idempotency_key,
                &entry.cause.committed_at_ns,
                &entry.meta.encode_to_vec(),
                &entry.cause.encode_to_vec(),
                &entry.body.to_bytes(),
                &decided.reply,
                &actor_named(entry.meta.actor.as_ref()),
                request,
                &(epoch as i64),
                &entry.previous_digest,
                &entry.digest,
                &pending.command.caller.sender,
            ],
        )
        .map_err(unavailable)?;
        // A move's close moves the account's placement with it, in its own
        // transaction (step 3d): its next act is the new partition's.
        if let Some(to) = crate::journal::closes(entry) {
            tx.execute(
                "UPDATE book_account SET partition = $2 WHERE account_id = $1",
                &[account_id, &to],
            )
            .map_err(unavailable)?;
        }
        project(tx, account_id, &decided.changes)?;
        project_order_entries(
            tx,
            account_id,
            &entry.entry_id,
            entry.first_sequence,
            &decided.changes,
        )?;
        // A snapshot once the tail since the last one reaches the interval,
        // as at this entry, in the same transaction.
        if replayed.entries as u64 + 1 >= self.snapshot_interval {
            keep_snapshot(tx, &decided.book, entry.cause.committed_at_ns)?;
        }
        *head = entry.last_sequence;
        last_digest.clone_from(&entry.digest);
        Ok(Ok(Acted::Committed(Box::new(decided))))
    }
}

impl PostgresStore {
    /// The writer's epoch, adopted from the control partition (step 3a)
    /// -- with several writer groups, its group's, or its partitions taken
    /// over where they were assigned to it (step 3d) -- where `starting`, at
    /// the writer's start, else at a store's first act or rebuild.
    fn adopt_epoch(&self, starting: bool) -> Result<u64> {
        let mut conn = self.conn()?;
        // Each head made with no origin -- a raised `bor.partitions`' new
        // ones (`make_partitions`) -- stamped with this deployment's. In
        // the lock order (`raise`): the control head, step 1, held
        // before the heads stamped, step 3, which the statement takes as
        // the table holds them, not by partition. So a takeover, a look
        // that raises or a rebuild, which take the heads by partition, is
        // wholly before the stamp or after it (the re-review of b496c411,
        // finding 1: with no lock before it, the stamp held `P4` and
        // waited for `P10`, a takeover the other way round).
        // Asked first with no lock, and the control head taken only where
        // there is one to stamp: at nearly every start, first act and
        // rebuild there is none, and it waits for nothing (the review of
        // df147bbd, finding 5). A head made after the asking is stamped by
        // the next adopt.
        let origin = meridian_changes::origin();
        let unstamped = !origin.is_empty()
            && conn
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM book_partition_head WHERE origin = '')",
                    &[],
                )
                .map_err(unavailable)?
                .get::<_, bool>(0);
        if unstamped {
            transaction::write(&mut conn, unavailable, |tx| {
                tx.execute(
                    "SELECT 1 FROM book_partition_head WHERE partition = $1 FOR UPDATE",
                    &[&CONTROL_PARTITION],
                )
                .map_err(unavailable)?;
                tx.execute(
                    "UPDATE book_partition_head SET origin = $1 WHERE origin = ''",
                    &[&origin],
                )
                .map_err(unavailable)?;
                Ok(())
            })?;
        }
        if !self.groups.several() {
            let control = conn
                .query_one(
                    "SELECT epoch, generation FROM book_partition_head WHERE partition = $1",
                    &[&CONTROL_PARTITION],
                )
                .map_err(unavailable)?;
            let epoch: i64 = control.get(0);
            let generation: i32 = control.get(1);
            // One group, its writer starting (ruled 2026-11-18): a
            // partition held at an epoch not the control partition's was
            // another group's before the count was lowered, and is this
            // writer's now. It takes them over, as several groups' adopt
            // does, so it writes them under its own epoch and the writer
            // that held them is fenced. Never at a store's first act: a
            // store a tool opens at one group takes nothing over.
            // INTERIM(v32): it can't tell a lowered count from a raised one
            // with this member the stale one (run 46082830508); gone when
            // v32 items 1 and 3 record the count, ordered, in the ownership
            // record.
            let _alone = starting.then(|| self.adopting.lock().expect("adopting poisoned"));
            if starting && self.fence.epoch() == 0 {
                let held_apart: bool = conn
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM book_partition_head
                                         WHERE epoch <> $1 AND state = 'open')",
                        &[&epoch],
                    )
                    .map_err(unavailable)?
                    .get(0);
                if held_apart {
                    drop(conn);
                    return self.take_over(&by_this_member(meridian_changes::groups::ASSIGNED));
                }
            }
            return Ok(self
                .fence
                .adopt_once_token(meridian_changes::captured::stored(generation, epoch))
                .epoch);
        }
        // Several groups (step 3d; section 6.3): the epoch its partitions
        // share, where no other group's partition holds it; else they were
        // assigned to it -- the count changed -- and it takes them over, so
        // the writer that held them before is fenced.
        let _alone = self.adopting.lock().expect("adopting poisoned");
        if self.fence.epoch() != 0 {
            return Ok(self.fence.epoch());
        }
        let (mine, others) = epochs_of(&mut *conn, self.groups)?;
        // The group's own epoch (`book_writer_group`, step 3d): the control
        // partition's for group 0; a later group's row, kept while it owns
        // nothing, so a partition moved back to it carries its epoch.
        let anchor = own_epoch(&mut *conn, self.groups.mine())?;
        let shared = mine.iter().min() == mine.iter().max();
        let adopted = match (anchor, mine.first()) {
            // Its row, and every partition it owns under it.
            (Some(epoch), _) if mine.iter().all(|e| *e == epoch) && !others.contains(&epoch) => {
                Some(epoch)
            }
            // No row yet (a group writing before `book_writer_group`): its
            // partitions' shared epoch, recorded as its own.
            (None, Some(epoch)) if shared && !others.contains(epoch) => {
                keep_own_epoch(&mut *conn, self.groups.mine(), *epoch)?;
                Some(*epoch)
            }
            _ => None,
        };
        // An epoch no takeover recorded -- one an earlier release's move
        // made for this group (CI 43820357549), or its partitions' shared
        // one no takeover raised -- recorded now as this member's, before
        // anything commits under it (review t7, M1 and L3).
        // Recorded at the generation the epoch is adopted with: a takeover
        // is a token's (R4; M2 2.4).
        let generation = match adopted {
            Some(epoch) => generation_at(&mut *conn, epoch)?,
            None => 0,
        };
        if let Some(epoch) = adopted {
            record_adopted(
                &mut *conn,
                self.groups,
                meridian_changes::token::Token { generation, epoch },
            )?;
        }
        drop(conn);
        match adopted {
            Some(epoch) => Ok(self
                .fence
                .adopt_once_token(meridian_changes::token::Token { generation, epoch })
                .epoch),
            // Its partitions were assigned to it -- the count changed -- or
            // it has no epoch of its own yet: it takes them over, and its
            // row records the epoch.
            None => self.take_over(&by_this_member(meridian_changes::groups::ASSIGNED)),
        }
    }

    /// The partition the record holds `command`'s account in
    /// ([`Self::found`]), for its act. Closed in another database toward a
    /// partition this group writes and not opened in it: held but for the
    /// open, as an account between its close and its open within one
    /// database is (section 6.8). In no database's row: noted on the
    /// command, so its batch takes it for one in the partition found -- its
    /// first, or the one the record placed it first in (DL 2026-12-20,
    /// rows part 5 item 4, Q1).
    fn found_for(&self, command: &mut Command) -> Result<String> {
        command.nowhere_else = false;
        match self.found(&command.account_id)? {
            Found::Opening(to)
                if self.groups.owns(&to)
                    && !crate::moves::is_book_open(
                        &command.idempotency_key,
                        &command.caller.sender,
                    ) =>
            {
                Err(StoreError::Held(format!(
                    "account {} is moving to {to}: ask again in a moment",
                    command.account_id
                )))
            }
            Found::Switching(to)
                if !crate::moves::is_book_open(
                    &command.idempotency_key,
                    &command.caller.sender,
                ) =>
            {
                Err(StoreError::Held(format!(
                    "account {} is moving to {to}: ask again in a moment",
                    command.account_id
                )))
            }
            Found::Nowhere(first) => {
                command.nowhere_else = true;
                Ok(first)
            }
            Found::Here(now)
            | Found::Elsewhere(now)
            | Found::Opening(now)
            | Found::Switching(now) => Ok(now),
        }
    }

    /// One try of [`Store::act`].
    #[allow(clippy::too_many_arguments)]
    fn act_once(
        &self,
        account_id: &str,
        message_id: &str,
        idempotency_key: &str,
        request: &[u8],
        caller: &crate::store::Caller,
        shard: Option<&crate::store::ShardStamp>,
        decide: &mut Decide<'_>,
    ) -> Result<Acted> {
        // The writer's epoch, adopted before a connection is taken, so a
        // store of one connection never waits on itself (step 3a).
        if self.fence.epoch() == 0 {
            self.adopt_epoch(false)?;
        }
        let mut command = Command {
            account_id: account_id.to_string(),
            message_id: message_id.to_string(),
            idempotency_key: idempotency_key.to_string(),
            request: request.to_vec(),
            caller: caller.clone(),
            shard: shard.cloned(),
            nowhere_else: false,
        };
        // An account never placed, with several partitions: placed by its
        // owner label first, never by its ID instead (step 3d; ruled
        // 2026-11-13). The book's writer places it before its act.
        if self.placement_needed(account_id)? {
            return Err(StoreError::NotPlaced(format!(
                "account {account_id} is not placed in a partition yet: its owner label was not read"
            )));
        }
        // The partition the account was last found in: a guess its batch
        // checks under the partition's lock (step 3d; section 6.3), and an
        // account found elsewhere there is acted on in its partition.
        let mut partition = self.placed(account_id);
        for _ in 0..MOVES_FOLLOWED {
            // Another writer group's partition: handed to its owner (step
            // 3d; section 6.7), never committed here.
            //
            // With the record wired, the member's view is its cache of the
            // partitions' owners (M2 2.3; DL 2026-12-20, rows part 5 item
            // 4, Q4): the record's row of the partition is read only where
            // the view holds no entry of it, or the act was handed here and
            // the view names another group. A stale view costs a refusal
            // and one more read, never a wrong write (3.3): the group it is
            // handed to decides under the partition's lock.
            let asks = !self.looks_up_in_record()
                || self.groups.assigned(&partition).is_none()
                || meridian_bus::owners::handed();
            if asks && !self.groups.owns(&partition) {
                // Its owner read again (step 3d; ruled 2026-11-14): a move
                // may have brought it to this group since this member last
                // looked.
                self.read_owner(&partition)?;
            }
            if !self.groups.owns(&partition) {
                // The guess read again from the record before the act is
                // handed on: the account may have moved to this group's.
                let found = self.found_for(&mut command)?;
                if found != partition {
                    self.place(account_id, &found);
                    partition = found;
                    continue;
                }
                let group = self.groups.owner(&partition);
                // The record's word where its head named the group just
                // now; else the rendezvous owner, a guess.
                if self.groups.assigned(&partition).is_some() {
                    meridian_bus::owners::hand_to_named(group);
                } else {
                    meridian_bus::owners::hand_to(group);
                }
                return Err(StoreError::NotOwned { group, partition });
            }
            let lane = self.lane(&partition);
            let acted =
                crate::group_commit::act(&lane, command.clone(), decide, |batch, decider| {
                    self.batch(&partition, batch, decider)
                });
            match acted {
                // No row of it here: where the other databases hold it,
                // read outside its batch's transaction. Or its row here
                // names another of this group's databases' partitions:
                // where the record holds it (R1 F4).
                Err(StoreError::Moved(now))
                    if now.is_empty() || self.closed_toward_another(&now) =>
                {
                    let found = self.found_for(&mut command)?;
                    self.place(account_id, &found);
                    partition = found;
                }
                Err(StoreError::Moved(now)) => {
                    self.place(account_id, &now);
                    command.nowhere_else = false;
                    partition = now;
                }
                // Left this partition by its close (M2 4.5): another
                // group's partition is answered "not the owner" by the
                // view, naming it -- the caller re-routes once; neither the
                // record nor another database is read for an act the view
                // placed. This group's is acted on where it went.
                //
                // A view that placed it here by the record's word, the
                // close saying it left: that close may be older than the
                // record's switch -- moved back, its open here not made
                // yet. The record is read once, as on a miss (4.5, "which
                // wins: the record's row"): naming this partition, the act
                // is held for its open (4.2 step 5; routing 5.3), never
                // sent where the close names; naming another, it is
                // followed; naming the close's, answered from the close.
                Err(StoreError::Left(to)) => {
                    if self.named_by_record(account_id, &partition) {
                        let found = self.found_for(&mut command)?;
                        if found == partition {
                            return Err(StoreError::Held(format!(
                                "account {account_id} is moving in {partition}: ask again in a moment"
                            )));
                        }
                        // In every database's view, so it is read once.
                        self.learn_recorded(account_id, &found);
                        for other in self.other_databases() {
                            other.learn_recorded(account_id, &found);
                        }
                        if found != to {
                            partition = found;
                            continue;
                        }
                    }
                    self.place(account_id, &to);
                    command.nowhere_else = false;
                    if !self.groups.owns(&to) {
                        let group = self.groups.owner(&to);
                        if self.groups.assigned(&to).is_some() {
                            meridian_bus::owners::hand_to_named(group);
                        } else {
                            meridian_bus::owners::hand_to(group);
                        }
                        return Err(StoreError::NotOwned {
                            group,
                            partition: to,
                        });
                    }
                    partition = to;
                }
                other => {
                    // Where it is now: its new partition once a move's
                    // close commits (step 3d).
                    match &other {
                        Ok(Acted::Committed(decided)) => self.place(
                            account_id,
                            &crate::journal::closes(&decided.entry).unwrap_or(partition),
                        ),
                        Ok(_) => self.place(account_id, &partition),
                        // Moved to another group under its lock (step 3d):
                        // handed to it.
                        // Its own group's, in another of its databases
                        // (step 3d): routed again by its book, never handed.
                        Err(StoreError::NotOwned { group, .. }) if *group != self.groups.mine() => {
                            meridian_bus::owners::hand_to_named(*group);
                        }
                        Err(_) => {}
                    }
                    return other;
                }
            }
        }
        Err(StoreError::Unavailable(format!(
            "account {account_id} was found in another partition {MOVES_FOLLOWED} times while it was acted on"
        )))
    }
}

impl Store for PostgresStore {
    fn act_stamped(
        &self,
        account_id: &str,
        message_id: &str,
        idempotency_key: &str,
        request: &[u8],
        caller: &crate::store::Caller,
        shard: Option<&crate::store::ShardStamp>,
        decide: &mut Decide<'_>,
    ) -> Result<Acted> {
        // Held while its move is between its close and its open (step 3d;
        // section 6.8): tried again for at most the hold.
        crate::moves::holding(crate::moves::hold_now(), || {
            self.act_once(
                account_id,
                message_id,
                idempotency_key,
                request,
                caller,
                shard,
                decide,
            )
        })
    }

    fn raise_shard(&self, instance: &str, shard: u32, epoch: u64) -> Result<u64> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held = meridian_changes::shard_fence::raise_to(
                tx,
                meridian_changes::shard_fence::BOOK,
                instance,
                shard,
                epoch,
                // The book takes no write from a stream (review c5a H2).
                None,
            )
            .map_err(unavailable)?;
            Ok(held)
        })
    }

    fn writes(&self, account_id: &str) -> bool {
        self.groups.owns(&self.placed(account_id))
    }

    fn owner_changes(&self) -> u64 {
        (0..self.partitions)
            .map(|n| self.groups.changes_of(&crate::store::partition_named(n)))
            .sum()
    }

    fn keep_finding(
        &self,
        finding: &meridian_changes::integrity::Finding,
        found_at_ns: i64,
    ) -> Result<()> {
        self.keep_conservation_finding(finding, found_at_ns)
    }

    fn owe_control(&self, record: &crate::control::Owed, kept_at_ns: i64) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO book_control_owed (key, kind, body, reason, kept_at_ns)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (key) DO NOTHING",
                &[
                    &record.key,
                    &record.kind,
                    &record.body,
                    &record.reason,
                    &kept_at_ns,
                ],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    fn control_records_owed(&self) -> Result<Vec<crate::control::Owed>> {
        let journalled = self.journalled_keys()?;
        let mut owed: Vec<crate::control::Owed> = self
            .control_records_owed_in(0)?
            .into_iter()
            .filter(|owed| !journalled.contains(&owed.key))
            .collect();
        let mut conn = self.conn()?;
        // Each partition's writer group, where its last assignment named
        // another (none: group 0).
        let mut assigned: std::collections::BTreeMap<String, u32> =
            std::collections::BTreeMap::new();
        for row in conn
            .query(
                "SELECT idempotency_key FROM book_entry
                  WHERE account_id = $1 AND idempotency_key LIKE 'control-record:owner:%'
                    AND sender IN ('book', '')
                  ORDER BY first_sequence",
                &[&crate::store::CONTROL_ACCOUNT],
            )
            .map_err(unavailable)?
        {
            let key: String = row.get(0);
            let mut said = key
                .trim_start_matches("control-record:owner:")
                .rsplitn(3, ':');
            let (_, group, partition) = (said.next(), said.next(), said.next());
            if let (Some(group), Some(partition)) = (group.and_then(|g| g.parse().ok()), partition)
            {
                assigned.insert(partition.to_string(), group);
            }
        }
        for row in conn
            .query(
                "SELECT partition, epoch FROM book_partition_head ORDER BY partition",
                &[],
            )
            .map_err(unavailable)?
        {
            let (partition, epoch): (String, i64) = (row.get(0), row.get(1));
            let group = self.groups.owner(&partition);
            if assigned.get(&partition).copied().unwrap_or(0) == group {
                continue;
            }
            let record = meridian_domain::v1::PartitionOwner {
                component: "bor".into(),
                partition: partition.clone(),
                group,
                writer: String::new(),
                epoch: (epoch as u64).max(1),
            };
            owed.push(crate::control::Owed {
                key: format!("control-record:owner:{partition}:{group}:{epoch}"),
                kind: crate::control::OWNER,
                body: record.encode_to_vec(),
                reason: format!("partition {partition} assigned to writer group {group}"),
            });
        }
        Ok(owed)
    }

    fn placement_needed(&self, account_id: &str) -> Result<bool> {
        if self.partitions < 2
            || !crate::store::is_account(account_id)
            || self
                .placed
                .lock()
                .expect("placements poisoned")
                .contains_key(account_id)
        {
            return Ok(false);
        }
        let found: Option<String> = self
            .conn()?
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0));
        match found {
            Some(partition) => {
                self.place(account_id, &partition);
                Ok(false)
            }
            None => Ok(true),
        }
    }

    fn partition_count(&self) -> u32 {
        self.partitions
    }

    fn partition_of(&self, account_id: &str) -> Option<String> {
        if let Some(partition) = self
            .placed
            .lock()
            .expect("placements poisoned")
            .get(account_id)
        {
            return Some(partition.clone());
        }
        let found: Option<String> = self
            .conn()
            .ok()?
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .ok()?
            .map(|row| row.get(0));
        if let Some(partition) = &found {
            self.place(account_id, partition);
        }
        found
    }

    fn switch_account(&self, account_id: &str, from: &str, to: &str) -> Result<()> {
        self.switched_in_record(account_id, from, to)
    }

    fn place_first(&self, account_id: &str, key: &str) -> Result<String> {
        // In the record first, where it is wired (M2 4.5): its answer, the
        // first placement's, is the partition.
        let partition = self.placed_in_record(
            account_id,
            &crate::store::placement_of(key, self.partitions),
        )?;
        self.place_first_at(account_id, key, &partition)
    }

    fn writer_group_of(&self, account_id: &str) -> Option<u32> {
        if !self.groups.several() {
            return None;
        }
        // Where this member has seen it, else where the record holds it,
        // learnt (step 3d): a guess from the partition an account starts in
        // routes it wrong once the book has several partitions. An account
        // not placed yet is no group's to route to: the member it reaches
        // places it, and hands it on where it landed.
        let cached = self
            .placed
            .lock()
            .expect("placements poisoned")
            .get(account_id)
            .cloned();
        let partition = match cached {
            Some(partition) => partition,
            None if !crate::store::is_account(account_id) => {
                first_partition_of(account_id).to_string()
            }
            None => {
                let found: Option<String> = self
                    .conn()
                    .ok()?
                    .query_opt(
                        "SELECT partition FROM book_account WHERE account_id = $1",
                        &[&account_id],
                    )
                    .ok()?
                    .map(|row| row.get(0));
                match found {
                    Some(partition) => {
                        self.place(account_id, &partition);
                        partition
                    }
                    None if self.partitions > 1 => return None,
                    None => first_partition_of(account_id).to_string(),
                }
            }
        };
        Some(self.groups.owner(&partition))
    }

    fn on_commit(&self, observer: Committed) -> bool {
        *self.committed.lock().expect("observer poisoned") = Some(observer);
        true
    }

    fn journal(&self, account_id: &str) -> Result<Vec<Entry>> {
        if stamping() {
            // A read replica's: one snapshot, its heads beside (stage C2).
            return self.reading(|tx| journal_of(tx, account_id));
        }
        journal_of(&mut *self.conn()?, account_id)
    }

    fn adopt(&self) -> Result<u64> {
        self.adopt_epoch(true)
    }

    fn epoch(&self) -> u64 {
        self.fence.epoch()
    }

    fn group_of_partition(&self, partition: &str) -> u32 {
        self.groups.owner(partition)
    }

    fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        let mut conn = self.conn()?;
        let epoch = transaction::write(&mut conn, unavailable, |tx| {
            // A deposed writer stopped mid-entry holds the head row it took.
            if self.groups.several() {
                // Only its own group's deposed writer: another group's sessions
                // hold their own partitions, never this group's.
                end_deposed_holders(tx, self.groups).map_err(unavailable)?;
            } else {
                meridian_changes::end_deposed_writers(&mut **tx, &["book_partition_head"])
                    .map_err(unavailable)?;
            }
            raise(tx, by, self.groups, self.retakes_as, self.database_number()).map_err(unavailable)
        })?;
        self.fence.adopt_token(epoch);
        // A token per item, as the record answered them (M2 2.3).
        self.fence.adopt_taken(by);
        Ok(epoch.epoch)
    }

    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        self.follow_on(&mut conn)
    }

    fn token(&self) -> meridian_changes::token::Token {
        self.fence.token()
    }

    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        use meridian_changes::held::Shown;
        // A token outside the stored range is never one held.
        let Ok((generation, epoch)) = held.stored() else {
            return Ok(Shown::Other);
        };
        let mut conn = self.conn()?;
        // A take raises the control partition's head where the record names
        // it alone: in another database, the head of one of the items the
        // record names there speaks for the seat.
        if self.groups.holds_control()
            && self
                .fence
                .placed_in(CONTROL_PARTITION)
                .is_some_and(|d| d != self.database_number())
        {
            return self.item_head_shows(&mut *conn, held);
        }
        // The whole token compared in the statement (review-b2-part1 F8);
        // neither row is one a move lets go.
        let row = if self.groups.several() && !self.groups.holds_control() {
            // A group past the first: its own row's (step 3d).
            conn.query_opt(
                "SELECT (generation, epoch) = ($1::integer, $2::bigint), \
                        (generation, epoch) > ($1::integer, $2::bigint) \
                 FROM book_writer_group WHERE writer_group = $3",
                &[&generation, &epoch, &(self.groups.mine() as i32)],
            )
            .map_err(unavailable)?
        } else {
            let Some(anchor) = anchor_of(&mut *conn, self.groups, None)? else {
                return Ok(Shown::Other);
            };
            conn.query_opt(
                "SELECT (generation, epoch) = ($1::integer, $2::bigint), \
                        (generation, epoch) > ($1::integer, $2::bigint) \
                 FROM book_partition_head WHERE partition = $3",
                &[&generation, &epoch, &anchor],
            )
            .map_err(unavailable)?
        };
        Ok(row.map_or(Shown::Other, |row| {
            Shown::from_compared(row.get(0), row.get(1))
        }))
    }

    fn head_epoch(&self) -> Result<u64> {
        let mut conn = self.conn()?;
        if self.groups.several() && !self.groups.holds_control() {
            // A group past the first: its own row's (step 3d).
            return Ok(own_epoch(&mut *conn, self.groups.mine())?.unwrap_or(0));
        }
        let anchor = anchor_of(&mut *conn, self.groups, None)?;
        let Some(anchor) = anchor else {
            return Ok(0);
        };
        let epoch: i64 = conn
            .query_one(
                "SELECT epoch FROM book_partition_head WHERE partition = $1",
                &[&anchor],
            )
            .map_err(unavailable)?
            .get(0);
        Ok(epoch as u64)
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        use meridian_changes::{ReadChangesReply, ReadError};
        let failed = |failed: StoreError| ReadError::Unavailable(failed.to_string());
        let mut conn = self.conn().map_err(failed)?;
        let (page, head, lowest_kept, epoch) = transaction::read_ending(
            &mut conn,
            |e| failed(unavailable(e)),
            |tx| {
                let held = tx
            .query_opt(
                "SELECT sequence, epoch, origin FROM book_partition_head WHERE partition = $1",
                &[&partition],
            )
            .map_err(|e| failed(unavailable(e)))?
            .ok_or_else(|| ReadError::UnknownPartition(partition.to_string()))?;
                let head = held.get::<_, i64>(0) as u64;
                let epoch = held.get::<_, i64>(1) as u64;
                let own_origin: String = held.get(2);
                // The journal is kept for good: nothing is ever behind it.
                let lowest_kept = u64::from(head > 0);
                const BATCH: i64 = 256;
                let mut page = meridian_changes::Page::new(most_bytes);
                let mut from = after;
                'pages: while from < head {
                    let rows = tx
                        .query(
                            &format!(
                                "SELECT {ENTRY_COLUMNS}, epoch, origin FROM book_entry
                          WHERE partition = $1 AND last_sequence > $2
                          ORDER BY last_sequence LIMIT $3"
                            ),
                            &[&partition, &(from as i64), &BATCH],
                        )
                        .map_err(|e| failed(unavailable(e)))?;
                    if rows.is_empty() {
                        break;
                    }
                    for row in &rows {
                        let entry = entry_of(row).map_err(failed)?;
                        let origin: Option<String> = row.get(13);
                        let change = entry.to_change(
                            row.get::<_, i64>(12) as u64,
                            &origin.unwrap_or_else(|| own_origin.clone()),
                        );
                        from = change.sequence;
                        if !page.take(change) {
                            break 'pages;
                        }
                    }
                    if page.is_full() {
                        break;
                    }
                }
                Ok((page, head, lowest_kept, epoch))
            },
            // What the snapshot read stands whatever its end answers.
            |read, commit| {
                let _ = commit.commit();
                Ok(read)
            },
        )?;
        Ok(ReadChangesReply {
            changes: page.changes,
            head,
            lowest_kept,
            epoch,
            after_sequence: 0,
        })
    }

    fn bodies(&self, account_id: &str, entry_ids: &[String]) -> Result<Vec<(String, Body)>> {
        if stamping() {
            return self.reading(|tx| bodies_of(tx, account_id, entry_ids));
        }
        bodies_of(&mut *self.conn()?, account_id, entry_ids)
    }

    fn book_health(
        &self,
        only: Option<&str>,
        after: &str,
        limit: usize,
    ) -> Result<Vec<meridian_domain::v1::AccountBookHealth>> {
        // Each account's journal and its latest snapshot of this format, in
        // the order accounts are listed.
        let written = written_here("a.account_id");
        Ok(self
            .conn()?
            .query(
                &format!(
                    "SELECT a.account_id,
                        (SELECT count(*) FROM book_entry e WHERE e.account_id = a.account_id),
                        (SELECT count(*) FROM book_entry e WHERE e.account_id = a.account_id
                            AND e.first_sequence > COALESCE(s.last_sequence, -1)),
                        COALESCE(s.taken_at_ns, 0)
                   FROM book_account a
                   LEFT JOIN LATERAL (
                        SELECT last_sequence, taken_at_ns FROM book_snapshot
                         WHERE account_id = a.account_id AND format = $3
                         ORDER BY last_sequence DESC LIMIT 1) s ON true
                  WHERE a.account_id NOT LIKE '~%'
                    AND a.account_id COLLATE \"C\" > $1
                    AND ($4::text IS NULL OR a.account_id = $4)
                    {written}
                  ORDER BY a.account_id COLLATE \"C\"
                  LIMIT $2"
                ),
                &[&after, &(limit as i64), &crate::snapshot::FORMAT, &only],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| meridian_domain::v1::AccountBookHealth {
                account_id: row.get(0),
                journal_entries: row.get::<_, i64>(1).max(0) as u64,
                entries_since_snapshot: row.get::<_, i64>(2).max(0) as u64,
                last_snapshot_at_ns: row.get(3),
            })
            .collect())
    }

    fn book(&self, account_id: &str) -> Result<Book> {
        let mut conn = self.conn()?;
        let partition: String = conn
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0))
            .unwrap_or_else(|| first_partition_of(account_id).to_string());
        let (book, replayed) = book_from(&mut *conn, account_id, &partition)?;
        keep_read_snapshot(&mut *conn, &book, replayed, self.snapshot_interval);
        Ok(book)
    }

    fn book_as_of(&self, account_id: &str, at: &Mark, until: Option<&str>) -> Result<Book> {
        if stamping() {
            // A read replica's: replayed in one snapshot, its heads beside,
            // and no read's snapshot kept -- a replica writes nothing.
            return self
                .reading(|tx| book_as_of_in(tx, account_id, at, until).map(|(book, _)| book));
        }
        let mut conn = self.conn()?;
        let (book, (entries, at)) = book_as_of_in(&mut *conn, account_id, at, until)?;
        // A read that reached the journal's end with no date is the book
        // now, kept as a read's snapshot where it replayed past the interval
        // (v26's core).
        if until.is_none() && entries.last().is_none_or(|last| last.first_sequence <= at) {
            keep_read_snapshot(
                &mut *conn,
                &book,
                Replayed::of(&entries),
                self.snapshot_interval,
            );
        }
        Ok(book)
    }

    fn heads(&self) -> Result<Mark> {
        if stamping() {
            return self.reading(|tx| heads_of(tx));
        }
        heads_of(&mut *self.conn()?)
    }

    fn accounts(&self) -> Result<Vec<String>> {
        if stamping() {
            return self.reading(|tx| accounts_of(tx));
        }
        accounts_of(&mut *self.conn()?)
    }

    fn accounts_holding(&self, instrument_id: &str) -> Result<Vec<String>> {
        let written = written_here("account_id");
        Ok(self
            .conn()?
            .query(
                &format!(
                    "SELECT account_id FROM book_position WHERE instrument_id = $1 AND NOT removed {written}
                     UNION
                     SELECT account_id FROM book_break WHERE instrument_id = $1 AND state = $2 {written}
                     ORDER BY 1"
                ),
                &[&instrument_id, &(BreakState::Open as i32)],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    fn instruments_held(&self) -> Result<Vec<String>> {
        let written = written_here("account_id");
        Ok(self
            .conn()?
            .query(
                &format!(
                    "SELECT instrument_id FROM book_position WHERE NOT removed {written}
                     UNION
                     SELECT instrument_id FROM book_break WHERE instrument_id <> '' AND state = $1 {written}
                     ORDER BY 1"
                ),
                &[&(BreakState::Open as i32)],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    fn positions(&self, read: &PositionsRead) -> Result<Page<BookPosition>> {
        read.scope.admit(&read.account_id)?;
        if !read.business_date.is_empty() || read.at.is_some() {
            return reads::positions_as_of(self, read);
        }
        let after = if read.cursor.is_empty() {
            (String::new(), String::new(), -1, String::new())
        } else {
            reads::from_position_cursor(&read.cursor)?
        };
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK_AND_NOT_REMOVED
        };
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT record FROM book_position
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND {filter}
                            AND (account_id COLLATE \"C\", instrument_id COLLATE \"C\", side,
                                 sleeve COLLATE \"C\")
                                > ($5 COLLATE \"C\", $6 COLLATE \"C\", $7, $8 COLLATE \"C\")
                          ORDER BY account_id COLLATE \"C\", instrument_id COLLATE \"C\", side,
                                   sleeve COLLATE \"C\"
                          LIMIT $9"
                    ),
                    &[
                        &scope_param(&read.scope),
                        &read.account_id,
                        &partitions,
                        &sequences,
                        &after.0,
                        &after.1,
                        &after.2,
                        &after.3,
                        &(read.limit as i64 + 1),
                    ],
                )
                .map_err(unavailable)?;
            let records = decoded::<BookPosition>(rows, 0)?;
            Ok(reads::paged(
                records,
                read.limit,
                reads::position_cursor,
                heads_of(tx)?,
            ))
        })
    }

    fn breaks(&self, read: &BreaksRead) -> Result<Page<Break>> {
        read.scope.admit(&read.account_id)?;
        let after = if read.cursor.is_empty() {
            (String::new(), String::new())
        } else {
            let held = reads::parts(&read.cursor, 2)?;
            (held[0].clone(), held[1].clone())
        };
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let states: Vec<i32> = read.states.iter().map(|state| *state as i32).collect();
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT record FROM book_break
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND {filter}
                            AND (cardinality($5::integer[]) = 0 OR state = ANY($5))
                            AND (account_id COLLATE \"C\", break_id COLLATE \"C\")
                                > ($6 COLLATE \"C\", $7 COLLATE \"C\")
                          ORDER BY account_id COLLATE \"C\", break_id COLLATE \"C\"
                          LIMIT $8"
                    ),
                    &[
                        &scope_param(&read.scope),
                        &read.account_id,
                        &partitions,
                        &sequences,
                        &states,
                        &after.0,
                        &after.1,
                        &(read.limit as i64 + 1),
                    ],
                )
                .map_err(unavailable)?;
            let records = decoded::<Break>(rows, 0)?;
            Ok(reads::paged(
                records,
                read.limit,
                reads::break_cursor,
                heads_of(tx)?,
            ))
        })
    }

    fn figures(&self, read: &FiguresRead) -> Result<Page<AccountFigures>> {
        read.scope.admit(&read.account_id)?;
        if read.at.is_some() {
            return reads::figures_as_of(self, read);
        }
        let after = if read.cursor.is_empty() {
            (String::new(), String::new(), String::new())
        } else {
            let held = reads::parts(&read.cursor, 3)?;
            (held[0].clone(), held[1].clone(), held[2].clone())
        };
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let agreement = agreement_key(read.agreement.as_ref());
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT record FROM book_figures
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND {filter}
                            AND ($5 = '' OR agreement_key = $5)
                            AND ($6 = '' OR business_date >= $6)
                            AND ($7 = '' OR business_date <= $7)
                            AND (account_id COLLATE \"C\", agreement_key COLLATE \"C\",
                                 business_date COLLATE \"C\")
                                > ($8 COLLATE \"C\", $9 COLLATE \"C\", $10 COLLATE \"C\")
                          ORDER BY account_id COLLATE \"C\", agreement_key COLLATE \"C\",
                                   business_date COLLATE \"C\"
                          LIMIT $11"
                    ),
                    &[
                        &scope_param(&read.scope),
                        &read.account_id,
                        &partitions,
                        &sequences,
                        &agreement,
                        &read.from_date,
                        &read.to_date,
                        &after.0,
                        &after.1,
                        &after.2,
                        &(read.limit as i64 + 1),
                    ],
                )
                .map_err(unavailable)?;
            let records = decoded::<AccountFigures>(rows, 0)?;
            Ok(reads::paged(
                records,
                read.limit,
                reads::figures_cursor,
                heads_of(tx)?,
            ))
        })
    }

    fn attributes(&self, read: &AttributesRead) -> Result<Page<AccountAttributes>> {
        read.scope.admit(&read.account_id)?;
        let after = if read.cursor.is_empty() {
            String::new()
        } else {
            reads::parts(&read.cursor, 1)?.remove(0)
        };
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT record FROM book_attributes
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND {filter}
                            AND account_id COLLATE \"C\" > $5 COLLATE \"C\"
                          ORDER BY account_id COLLATE \"C\"
                          LIMIT $6"
                    ),
                    &[
                        &scope_param(&read.scope),
                        &read.account_id,
                        &partitions,
                        &sequences,
                        &after,
                        &(read.limit as i64 + 1),
                    ],
                )
                .map_err(unavailable)?;
            let records = decoded::<AccountAttributes>(rows, 0)?;
            Ok(reads::paged(
                records,
                read.limit,
                reads::attributes_cursor,
                heads_of(tx)?,
            ))
        })
    }

    fn rebuild(&self) -> Result<usize> {
        if self.fence.epoch() == 0 {
            self.adopt_epoch(false)?;
        }
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // The whole book, however large: without the serving session's
            // statement_timeout (section 10a).
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            // Every partition's writer held off for the length of it.
            let partitions: Vec<String> = tx
                .query(
                    "SELECT partition FROM book_partition_head ORDER BY partition",
                    &[],
                )
                .map_err(unavailable)?
                .into_iter()
                .map(|row| row.get(0))
                .collect();
            for partition in &partitions {
                tx.execute(
                    "SELECT pg_advisory_xact_lock($1)",
                    &[&partition_lock(partition)],
                )
                .map_err(unavailable)?;
            }
            // Rebuilt only by the writer whose epoch every partition holds.
            let epochs = tx
                // The lock order (`raise`): the control head first, by
                // name, then the other heads by partition, as `raise` takes
                // them.
                .query(
                    "SELECT epoch, generation, partition, state FROM book_partition_head
                      ORDER BY partition <> $1, partition FOR UPDATE",
                    &[&CONTROL_PARTITION],
                )
                .map_err(unavailable)?;
            // Each head at the writer's token for its item (M2 2.3: a token
            // per item), exactly: one below it is not raised here, and
            // refuses the rebuild as one above it does.
            for row in epochs {
                let held = meridian_changes::captured::stored(row.get(1), row.get(0));
                let partition: String = row.get(2);
                // A head a move let go is held by no writer: it refuses the
                // rebuild, as its pointer epoch did.
                let let_go = row.get::<_, &str>(3) == meridian_changes::moves::LET_GO;
                if let_go
                    || self.fence.compare_item(&partition, held)?
                        != meridian_changes::Admitted::Held
                {
                    let mine = self.fence.token_of(&partition);
                    return Err(meridian_changes::Fenced { mine, head: held }.into());
                }
            }
            tx.batch_execute(
                "DELETE FROM book_snapshot;
                 DELETE FROM book_position; DELETE FROM book_lot; DELETE FROM book_pending;
                 DELETE FROM book_break; DELETE FROM book_figures; DELETE FROM book_attributes;
                 DELETE FROM book_order; DELETE FROM book_placement; DELETE FROM book_execution;
                 DELETE FROM book_unplaced; DELETE FROM book_locate; DELETE FROM book_instruction;
                 DELETE FROM book_change_request; DELETE FROM book_order_entry;
                 DELETE FROM book_booking; DELETE FROM book_alert; DELETE FROM book_block_member;",
            )
            .map_err(unavailable)?;
            let accounts: Vec<(String, String)> = tx
                .query("SELECT account_id, partition FROM book_account", &[])
                .map_err(unavailable)?
                .into_iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect();
            let mut replayed = 0;
            for (account, partition) in accounts {
                let entries = journal_of(&mut **tx, &account)?;
                replayed += entries.len();
                let book = Book::replay_lean(&account, &partition, &entries)?;
                project(tx, &account, &all_changes(&book)?)?;
                // Snapshots made again from the journal (contract v25, W9.10):
                // as at the latest entry, where the journal reaches the interval.
                if entries.len() as u64 >= self.snapshot_interval {
                    let taken = entries
                        .last()
                        .map(|entry| entry.cause.committed_at_ns)
                        .unwrap_or_default();
                    keep_snapshot(&mut **tx, &book, taken)?;
                }
                // Each order's history, entry by entry, as the journal holds it.
                for (order_id, entry_ids) in &book.ledger.order_entries {
                    for entry in entries
                        .iter()
                        .filter(|entry| entry_ids.contains(&entry.entry_id))
                    {
                        tx.execute(
                            "INSERT INTO book_order_entry (account_id, order_id, entry_id, first_sequence)
                             VALUES ($1, $2, $3, $4) ON CONFLICT (order_id, entry_id) DO NOTHING",
                            &[&account, order_id, &entry.entry_id, &(entry.first_sequence as i64)],
                        )
                        .map_err(unavailable)?;
                    }
                }
            }
            // The heads stand where the journal ends: a head behind its journal
            // would number a change twice.
            let ends: Vec<(String, i64, i64)> = tx
                .query(
                    "SELECT h.partition, h.sequence, COALESCE(max(e.last_sequence), 0)
                       FROM book_partition_head h LEFT JOIN book_entry e USING (partition)
                      GROUP BY h.partition, h.sequence",
                    &[],
                )
                .map_err(unavailable)?
                .into_iter()
                .map(|row| (row.get(0), row.get(1), row.get(2)))
                .collect();
            for (partition, head, end) in ends {
                if head != end {
                    return Err(StoreError::Unavailable(format!(
                        "partition {partition}'s head is {head} and its journal ends at {end}"
                    )));
                }
            }
            Ok(replayed)
        })
    }

    fn owner(&self, record: Record, id: &str) -> Result<Option<String>> {
        let query = match record {
            Record::Order => "SELECT account_id FROM book_order WHERE order_id = $1",
            Record::Placement => "SELECT account_id FROM book_placement WHERE placement_id = $1",
            Record::ChangeRequest => {
                "SELECT account_id FROM book_change_request WHERE change_request_id = $1"
            }
            Record::Locate => "SELECT account_id FROM book_locate WHERE locate_record_id = $1",
            Record::Execution => "SELECT account_id FROM book_execution WHERE execution_id = $1",
            Record::Booking => "SELECT account_id FROM book_booking WHERE booking_id = $1",
            Record::Alert => "SELECT account_id FROM book_alert WHERE alert_id = $1",
        };
        Ok(self
            .conn()?
            .query_opt(query, &[&id])
            .map_err(unavailable)?
            .map(|row| row.get(0)))
    }

    fn orders(&self, read: &OrdersRead) -> Result<OrdersPage> {
        read.scope.admit(&read.account_id)?;
        let after = if read.cursor.is_empty() {
            (0usize, String::new(), String::new())
        } else {
            order_reads::from_stream_cursor(&read.cursor)?
        };
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let tables = [
            ("book_order", "order_id"),
            ("book_placement", "placement_id"),
            ("book_execution", "execution_id"),
            ("book_unplaced", "unplaced_id"),
        ];
        let scope = scope_param(&read.scope);
        // Contract v23 (W11.17): filtered by an execution's state, the read
        // answers executions alone; unmatched, those still waiting for an
        // answer -- neither superseded nor a bust.
        let state_filter = match read.execution_state {
            0 => String::new(),
            1 => "AND state = 1
                  AND NOT (supersedes <> '' AND COALESCE(quantity, 0) = 0)
                  AND NOT EXISTS (SELECT 1 FROM book_execution s
                                   WHERE s.account_id = book_execution.account_id
                                     AND s.supersedes = book_execution.execution_id)"
                .to_string(),
            state => format!("AND state = {state}"),
        };
        let written = written_here("account_id");
        self.reading(|tx| {
            let mut items = Vec::new();
            for (kind, (table, id)) in tables.iter().enumerate() {
                if kind < after.0 {
                    continue;
                }
                if read.execution_state != 0 && kind != 2 {
                    continue;
                }
                let state_filter = if kind == 2 { state_filter.as_str() } else { "" };
                let (from_account, from_id) = if kind == after.0 && !read.cursor.is_empty() {
                    (after.1.clone(), after.2.clone())
                } else {
                    (String::new(), String::new())
                };
                let rows = tx
                    .query(
                        &format!(
                            "SELECT account_id, {id}, record FROM {table}
                              WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                                AND ($2 = '' OR account_id = $2)
                                AND {filter}
                                {state_filter}
                                AND (account_id COLLATE \"C\", {id} COLLATE \"C\")
                                    > ($5 COLLATE \"C\", $6 COLLATE \"C\")
                              ORDER BY account_id COLLATE \"C\", {id} COLLATE \"C\"
                              LIMIT $7"
                        ),
                        &[
                            &scope,
                            &read.account_id,
                            &partitions,
                            &sequences,
                            &from_account,
                            &from_id,
                            &(read.limit as i64 + 1),
                        ],
                    )
                    .map_err(unavailable)?;
                for row in rows {
                    let account: String = row.get(0);
                    let record_id: String = row.get(1);
                    let bytes: Vec<u8> = row.get(2);
                    let item = match kind {
                        0 => order_reads::Item::Order(Box::new(
                            meridian_domain::v1::Order::decode(bytes.as_slice())
                                .map_err(unreadable)?,
                        )),
                        1 => order_reads::Item::Placement(Box::new(
                            meridian_domain::v1::Placement::decode(bytes.as_slice())
                                .map_err(unreadable)?,
                        )),
                        2 => order_reads::Item::Execution(Box::new(
                            meridian_domain::v1::Execution::decode(bytes.as_slice())
                                .map_err(unreadable)?,
                        )),
                        _ => order_reads::Item::Unplaced(Box::new(
                            meridian_domain::v1::UnplacedFact::decode(bytes.as_slice())
                                .map_err(unreadable)?,
                        )),
                    };
                    items.push(((kind, account, record_id), item));
                }
                if items.len() > read.limit {
                    break;
                }
            }
            let mut unpaged = read.clone();
            unpaged.cursor = String::new();
            order_reads::orders_page(items, &unpaged, heads_of(tx)?)
        })
    }

    fn order_history(&self, read: &HistoryRead) -> Result<Page<meridian_domain::v1::EntryMeta>> {
        read.scope.admit(&read.account_id)?;
        let scope = scope_param(&read.scope);
        let written = written_here("o.account_id");
        let entries = self.reading(|tx| {
            tx.query(
                &format!(
                    "SELECT e.meta FROM book_order_entry o JOIN book_entry e USING (entry_id)
                      WHERE o.order_id = $1
                        AND ($2::text[] IS NULL OR o.account_id = ANY($2))
                        AND ($3 = '' OR o.account_id = $3)
                        {written}
                      ORDER BY e.first_sequence"
                ),
                &[&read.order_id, &scope, &read.account_id],
            )
            .map_err(unavailable)
        })?;
        order_reads::history_page(decoded(entries, 0)?, read)
    }

    fn locates(&self, read: &LocatesRead) -> Result<Page<meridian_domain::v1::Locate>> {
        read.scope.admit(&read.account_id)?;
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let scope = scope_param(&read.scope);
        // The page's rows alone, after its cursor, in its key's order (stage
        // M; the store memory audit of 2026-11-09, item 7): never every row
        // decoded and sorted for one page.
        let after = order_reads::keyed_after(&read.cursor)?;
        let rows_read = order_reads::keyed_rows(read.limit);
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT account_id, locate_record_id, record FROM book_locate
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND account_id NOT LIKE '~%'
                            AND {filter}
                            AND ($5 = '' OR (account_id || chr(31) || locate_record_id) COLLATE \"C\" > $5)
                          ORDER BY (account_id || chr(31) || locate_record_id) COLLATE \"C\"
                          LIMIT $6"
                    ),
                    &[&scope, &read.account_id, &partitions, &sequences, &after, &rows_read],
                )
                .map_err(unavailable)?;
            let mut records = Vec::new();
            for row in rows {
                let account: String = row.get(0);
                let id: String = row.get(1);
                let bytes: Vec<u8> = row.get(2);
                records.push((
                    format!("{account}\u{1f}{id}"),
                    meridian_domain::v1::Locate::decode(bytes.as_slice()).map_err(unreadable)?,
                ));
            }
            order_reads::keyed_page(records, &read.cursor, read.limit, heads_of(tx)?)
        })
    }

    fn instructions(
        &self,
        read: &InstructionsRead,
    ) -> Result<Page<meridian_domain::v1::TradingInstruction>> {
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE.replace("$3", "$1").replace("$4", "$2")
        } else {
            "$1::text[] IS NOT NULL AND $2::bigint[] IS NOT NULL".to_string()
        };
        // The page's rows alone (stage M; audit item 7).
        let after = order_reads::keyed_after(&read.cursor)?;
        let rows_read = order_reads::keyed_rows(read.limit);
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT instruction_key, record FROM book_instruction
                          WHERE {filter} {written}
                            AND ($3 = '' OR instruction_key COLLATE \"C\" > $3)
                          ORDER BY instruction_key COLLATE \"C\"
                          LIMIT $4"
                    ),
                    &[&partitions, &sequences, &after, &rows_read],
                )
                .map_err(unavailable)?;
            let mut records = Vec::new();
            for row in rows {
                let key: String = row.get(0);
                let bytes: Vec<u8> = row.get(1);
                records.push((
                    key,
                    meridian_domain::v1::TradingInstruction::decode(bytes.as_slice())
                        .map_err(unreadable)?,
                ));
            }
            order_reads::keyed_page(records, &read.cursor, read.limit, heads_of(tx)?)
        })
    }

    fn expiring(&self, now_ns: i64) -> Result<Vec<(String, String)>> {
        Ok(self
            .conn()?
            .query(
                &format!(
                    "SELECT account_id, order_id FROM book_order
                      WHERE expires_at_ns IS NOT NULL AND expires_at_ns <= $1 AND state = ANY($2)
                        {}
                      ORDER BY expires_at_ns, order_id",
                    written_here("account_id")
                ),
                &[
                    &now_ns,
                    &vec![
                        meridian_domain::v1::OrderState::Proposed as i32,
                        meridian_domain::v1::OrderState::Released as i32,
                        meridian_domain::v1::OrderState::Working as i32,
                    ],
                ],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect())
    }

    fn bookings(
        &self,
        read: &crate::store::BookingsRead,
    ) -> Result<Page<meridian_domain::v1::Booking>> {
        read.scope.admit(&read.account_id)?;
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let scope = scope_param(&read.scope);
        // The page's rows alone (stage M; audit item 7).
        let after = order_reads::keyed_after(&read.cursor)?;
        let rows_read = order_reads::keyed_rows(read.limit);
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT account_id, booking_id, record FROM book_booking
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND account_id NOT LIKE '~%'
                            AND ($5 = 0 OR state = $5)
                            AND {filter}
                            AND ($6 = '' OR (account_id || chr(31) || booking_id) COLLATE \"C\" > $6)
                          ORDER BY (account_id || chr(31) || booking_id) COLLATE \"C\"
                          LIMIT $7"
                    ),
                    &[
                        &scope,
                        &read.account_id,
                        &partitions,
                        &sequences,
                        &read.state,
                        &after,
                        &rows_read,
                    ],
                )
                .map_err(unavailable)?;
            let mut records = Vec::new();
            for row in rows {
                let account: String = row.get(0);
                let id: String = row.get(1);
                let bytes: Vec<u8> = row.get(2);
                records.push((
                    format!("{account}\u{1f}{id}"),
                    meridian_domain::v1::Booking::decode(bytes.as_slice()).map_err(unreadable)?,
                ));
            }
            order_reads::keyed_page(records, &read.cursor, read.limit, heads_of(tx)?)
        })
    }

    fn alerts(&self, read: &crate::store::AlertsRead) -> Result<Page<meridian_domain::v1::Alert>> {
        read.scope.admit(&read.account_id)?;
        let (partitions, sequences) = mark_params(&read.since.clone().unwrap_or_default());
        let filter = if read.since.is_some() {
            ABOVE
        } else {
            UNUSED_MARK
        };
        let scope = scope_param(&read.scope);
        // The page's rows alone (stage M; audit item 7).
        let after = order_reads::keyed_after(&read.cursor)?;
        let rows_read = order_reads::keyed_rows(read.limit);
        let written = written_here("account_id");
        self.reading(|tx| {
            let rows = tx
                .query(
                    &format!(
                        "SELECT account_id, alert_id, record FROM book_alert
                          WHERE ($1::text[] IS NULL OR account_id = ANY($1)) {written}
                            AND ($2 = '' OR account_id = $2)
                            AND account_id NOT LIKE '~%'
                            AND ($5 = 0 OR state = $5)
                            AND ($6 = 0 OR kind = $6)
                            AND {filter}
                            AND ($7 = '' OR (account_id || chr(31) || alert_id) COLLATE \"C\" > $7)
                          ORDER BY (account_id || chr(31) || alert_id) COLLATE \"C\"
                          LIMIT $8"
                    ),
                    &[
                        &scope,
                        &read.account_id,
                        &partitions,
                        &sequences,
                        &read.state,
                        &read.kind,
                        &after,
                        &rows_read,
                    ],
                )
                .map_err(unavailable)?;
            let mut records = Vec::new();
            for row in rows {
                let account: String = row.get(0);
                let id: String = row.get(1);
                let bytes: Vec<u8> = row.get(2);
                records.push((
                    format!("{account}\u{1f}{id}"),
                    meridian_domain::v1::Alert::decode(bytes.as_slice()).map_err(unreadable)?,
                ));
            }
            order_reads::keyed_page(records, &read.cursor, read.limit, heads_of(tx)?)
        })
    }

    fn blocks_naming(&self, member_order_id: &str) -> Result<Vec<(String, String)>> {
        Ok(self
            .conn()?
            .query(
                &format!(
                    "SELECT m.account_id, m.block_order_id
                   FROM book_block_member m
                   JOIN book_order o ON o.order_id = m.block_order_id
                  WHERE m.member_order_id = $1 AND o.state = ANY($2) {}
                  ORDER BY 2",
                    written_here("m.account_id")
                ),
                &[
                    &member_order_id,
                    &vec![
                        meridian_domain::v1::OrderState::Proposed as i32,
                        meridian_domain::v1::OrderState::Released as i32,
                        meridian_domain::v1::OrderState::Working as i32,
                    ],
                ],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect())
    }

    fn live_order_instruments(&self) -> Result<Vec<String>> {
        Ok(self
            .conn()?
            .query(
                &format!(
                    "SELECT instrument_id FROM book_order
                      WHERE account_id NOT LIKE '~%' AND state = ANY($1) {}",
                    written_here("account_id")
                ),
                &[&vec![
                    meridian_domain::v1::OrderState::Proposed as i32,
                    meridian_domain::v1::OrderState::Released as i32,
                    meridian_domain::v1::OrderState::Working as i32,
                ]],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    fn cash_instruments(&self) -> Result<Vec<meridian_domain::money::Resolution>> {
        Ok(self
            .conn()?
            .query(
                "SELECT currency_code, instrument_id, resolved_at_ns, backfilled
                   FROM book_cash_instrument ORDER BY currency_code",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| meridian_domain::money::Resolution {
                code: row.get(0),
                instrument_id: row.get(1),
                resolved_at_ns: row.get(2),
                backfilled: row.get(3),
            })
            .collect())
    }

    fn keep_cash_instrument(&self, resolution: &meridian_domain::money::Resolution) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO book_cash_instrument
                        (currency_code, instrument_id, resolved_at_ns, backfilled)
                 VALUES ($1, $2, $3, $4) ON CONFLICT (currency_code) DO NOTHING",
                &[
                    &resolution.code,
                    &resolution.instrument_id,
                    &resolution.resolved_at_ns,
                    &resolution.backfilled,
                ],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    fn currency_codes(&self) -> Result<Vec<String>> {
        use meridian_domain::money::{codes, is_iso4217};
        let mut conn = self.conn()?;
        let mut found = std::collections::BTreeSet::new();
        for row in conn
            .query(
                "SELECT cost_currency FROM book_lot WHERE cost_currency IS NOT NULL
                 UNION SELECT base_currency_code FROM book_attributes",
                &[],
            )
            .map_err(unavailable)?
        {
            let code: String = row.get(0);
            if is_iso4217(&code) {
                found.insert(code);
            }
        }
        for row in conn
            .query("SELECT record FROM book_figures", &[])
            .map_err(unavailable)?
        {
            let bytes: Vec<u8> = row.get(0);
            found.extend(codes(
                &AccountFigures::decode(bytes.as_slice()).map_err(unreadable)?,
            ));
        }
        for row in conn
            .query("SELECT record FROM book_break", &[])
            .map_err(unavailable)?
        {
            let bytes: Vec<u8> = row.get(0);
            found.extend(codes(&Break::decode(bytes.as_slice()).map_err(unreadable)?));
        }
        Ok(found.into_iter().collect())
    }
}

fn apply_migrations(conn: &mut Connection, clock: &dyn meridian_clock::Clock) -> Result<()> {
    conn.batch_execute(migrations::HISTORY)
        .map_err(unavailable)?;
    let applied: Option<i64> = conn
        .query_one("SELECT max(version) FROM book_schema_migration", &[])
        .map_err(unavailable)?
        .get(0);
    for migration in migrations::MIGRATIONS {
        if applied.is_some_and(|at| at >= migration.version) {
            continue;
        }
        transaction::write(&mut *conn, unavailable, |tx| {
            tx.batch_execute(migration.sql).map_err(unavailable)?;
            migrations::record(tx, migration, clock.now_ns())?;
            Ok(())
        })?;
    }
    Ok(())
}

fn unreadable(failed: prost::DecodeError) -> StoreError {
    StoreError::Unavailable(format!("a record of the book did not read: {failed}"))
}

fn unavailable(failed: impl std::error::Error + 'static) -> StoreError {
    // With each cause, because this driver's own message for most failures
    // is the words "db error" and everything useful is one level down; and
    // its SQLSTATE, so a query cancelled at the serving session's
    // statement_timeout is answered with this component's own refusal for
    // load (the resilience spec's section 10a).
    StoreError::Unavailable(meridian_changes::serving::described(&failed))
}

/// Raise the epoch of every partition `groups`' group owns in `tx` -- every
/// partition and every group's own row, with one group -- past every epoch
/// the book holds, and record
/// who raised it and why (step 3b, `WriterTookOver`): answer the epoch. What
/// a takeover does, and a writer on a new database timeline (contract v30,
/// stage C). Another group's partitions keep theirs (step 3d).
///
/// # The lock order
///
/// The one order in which a transaction of the book takes more than one of
/// the rows that keep an epoch (the review of 6ff9564e, finding 1), kept
/// here and named at each other place that takes them:
///
/// 1. the control partition's head;
/// 2. the `book_writer_group` rows, ascending by group;
/// 3. the other heads, by partition.
///
/// A transaction may pass a step over; it never goes back to an earlier
/// one. The control head is taken by name -- by its own statement, or put
/// first in an `ORDER BY` -- never by where a database's collation sorts
/// `control` among `P0..Pn`: after them in the chart's database, before
/// them under glibc's or ICU's `en_US`.
fn raise(
    tx: &mut postgres::Transaction<'_>,
    by: &meridian_changes::TookOver,
    groups: Groups,
    retakes_as: &str,
    here: u32,
) -> std::result::Result<meridian_changes::token::Token, postgres::Error> {
    // The lock order (above), whichever group raises. First the
    // control partition's head: every raise in a database waits here for
    // the one before it, holding nothing, so no two wait for each other
    // further on (the review of 6ff9564e, finding 1: group 0's raise took
    // it first and another group's last, where the database sorts
    // `control` after `P0`).
    tx.execute(
        "SELECT 1 FROM book_partition_head WHERE partition = $1 FOR UPDATE",
        &[&CONTROL_PARTITION],
    )?;
    // Second, each `book_writer_group` row this raise sets, ascending:
    // every group's at one group, this group's own past group 0 (group
    // 0's epoch is the control head's, held above). A move's open reads
    // its group's epoch under the same lock (`group_epoch_held`), so the
    // two are in order: the open first, and its head is read here and
    // raised; or this first, and the open is at the epoch raised.
    if !groups.several() {
        tx.execute(
            "SELECT 1 FROM book_writer_group ORDER BY writer_group FOR UPDATE",
            &[],
        )?;
    } else if !groups.holds_control() {
        tx.execute(
            "SELECT 1 FROM book_writer_group WHERE writer_group = $1 FOR UPDATE",
            &[&(groups.mine() as i32)],
        )?;
    }
    // Third, the other heads, by partition. The control head is among
    // them wherever the database sorts it, and is held already.
    let owned: Vec<String> = tx
        .query(
            "SELECT partition, writer_group FROM book_partition_head ORDER BY partition FOR UPDATE",
            &[],
        )?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        .map(|row| row.get::<_, String>(0))
        // An item the record names in another database is raised there,
        // where its data lives, not here (M2 2.2, A11; 4.1 step 2).
        .filter(|partition| !by.lives_elsewhere(partition, here))
        .collect();
    let (generation, epoch): (i32, i64) = match by.token {
        // The record's token (M2 2.3, 4.1 step 2): this group's heads and
        // its own row raised to it, generation then epoch (3.1), none
        // minted here. Where they hold it already they are raised; above
        // it, refused, nothing written (3.3, lower).
        Some(token) => {
            // Each item the record answered above the seat's token -- one a
            // move raised past it (M2 2.3) -- is raised to its own below,
            // and compared with its own: one above that is another's.
            let above: Vec<(String, meridian_changes::token::Token)> = owned
                .iter()
                .filter_map(|partition| {
                    by.above_the_seat(partition)
                        .map(|token| (partition.clone(), token))
                })
                .collect();
            let at_the_seat: Vec<&String> = owned
                .iter()
                .filter(|partition| !above.iter().any(|(item, _)| item == *partition))
                .collect();
            let held = tx
                .query_opt(
                    "SELECT generation, epoch FROM (
                        SELECT generation, epoch FROM book_partition_head
                         WHERE partition = ANY($1) AND state = 'open'
                        UNION ALL
                        SELECT generation, epoch FROM book_writer_group
                         WHERE $2 OR writer_group = $3) AS held
                      ORDER BY generation DESC, epoch DESC LIMIT 1",
                    &[&at_the_seat, &!groups.several(), &(groups.mine() as i32)],
                )?
                .map_or_else(meridian_changes::token::Token::default, |row| {
                    meridian_changes::captured::stored(row.get(0), row.get(1))
                });
            meridian_changes::captured::raise_items_above(
                tx,
                "book_partition_head",
                "partition",
                &above,
                "book_writer_took_over",
                &by.member,
            )?;
            // Each let-go head the record gives this group in this
            // database, stamped to its item's token, let go still
            // (`stamp_let_go`: M2 4.1 step 2; DL 2026-12-20, rows 5f's
            // stopped questions, A). Under the heads' locks taken above:
            // an open under a token before this take's (`open_under`) that
            // comes after is refused at the head as fenced, and one that
            // came first is open, and raised with the open heads here.
            meridian_changes::captured::stamp_let_go(
                tx,
                "book_partition_head",
                "partition",
                by,
                here,
            )?;
            let Some(to) = meridian_changes::captured::raise_to_token(
                tx,
                token,
                held,
                "book_writer_took_over",
                &by.member,
            )?
            else {
                return Ok(token);
            };
            tx.execute(
                "UPDATE book_partition_head SET generation = $2, epoch = $3
                  WHERE partition = ANY($1) AND state = 'open'",
                &[&at_the_seat, &to.0, &to.1],
            )?;
            to
        }
        // A sole member's raise on a new timeline (no lease, no seat): one
        // past the greatest head, as before. No member with a lease comes
        // here (`Holding::seated`), and a seated writer's look that does is
        // refused by name (M2 3.2; review-b1-pr2 B-3).
        None => {
            meridian_changes::captured::mints_none_where_seated(tx, retakes_as)?;
            let row = tx.query_one(
                "WITH next AS (
                SELECT greatest((SELECT max(epoch) FROM book_partition_head),
                                (SELECT coalesce(max(epoch), 0) FROM book_writer_group)) + 1
                       AS epoch,
                       greatest((SELECT max(generation) FROM book_partition_head),
                                (SELECT coalesce(max(generation), 0) FROM book_writer_group))
                       AS generation),
             raised AS (
                UPDATE book_partition_head
                   SET epoch = (SELECT epoch FROM next),
                       generation = (SELECT generation FROM next)
                 WHERE partition = ANY($1) AND state = 'open'
                RETURNING epoch)
             SELECT (SELECT generation FROM next),
                    coalesce(max(epoch), (SELECT epoch FROM next))
               FROM raised",
                &[&owned],
            )?;
            (row.get(0), row.get(1))
        }
    };
    // A group past the first keeps its epoch in its own row (step 3d;
    // `book_writer_group`), raised with its partitions'.
    if groups.several() && !groups.holds_control() {
        tx.execute(
            "INSERT INTO book_writer_group (writer_group, epoch, origin, generation)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (writer_group)
             DO UPDATE SET epoch = EXCLUDED.epoch, generation = EXCLUDED.generation",
            &[
                &(groups.mine() as i32),
                &epoch,
                &meridian_changes::origin(),
                &generation,
            ],
        )?;
    }
    // At one writer group, every group's row with the rest (review c5r3,
    // M1), as the lake's raise on a new timeline does: a writer of a group
    // the count was lowered past, not stopped yet, sees the takeover in its
    // own group's row, and its epoch's watch steps it down.
    if !groups.several() {
        tx.execute(
            "UPDATE book_writer_group SET epoch = $1, generation = $2",
            &[&epoch, &generation],
        )?;
    }
    // Who raised it and why, in the same transaction (step 3b).
    tx.execute(
        "INSERT INTO book_writer_took_over
            (epoch, member, partitions, why, origin, at_ns, generation)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        &[
            &epoch,
            &by.member,
            &owned,
            &by.why,
            &meridian_changes::origin(),
            &by.at_ns,
            &generation,
        ],
    )?;
    Ok(meridian_changes::captured::stored(generation, epoch))
}

/// A takeover made by this store's own writer for `why`, named by this
/// process's member (review t7, I1: a record never names nobody).
fn by_this_member(why: &str) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        member: meridian_changes::member().to_string(),
        ..meridian_changes::TookOver::unnamed(why)
    }
}

/// `epoch`, which `groups`' writer adopts, recorded as its takeover of the
/// partitions it owns under it where no takeover recorded it (review t7, M1
/// and L3): every epoch above the first is raised by a recorded takeover
/// (decisions/031; ruling 1105). Named by this member, why the group's
/// partitions were assigned to it, as a takeover at its start is. An epoch
/// recorded already, or the first, is left as it is. Looked up and
/// recorded by the whole token, `adopted`: the same epoch answered at an
/// earlier generation is another takeover (R4, ruled 2026-12-13; M2 2.4).
fn record_adopted(
    client: &mut impl GenericClient,
    groups: Groups,
    adopted: meridian_changes::token::Token,
) -> Result<()> {
    let epoch = adopted.epoch;
    if epoch <= 1 {
        return Ok(());
    }
    let generation = i32::try_from(adopted.generation).unwrap_or(i32::MAX);
    let recorded = client
        .query_opt(
            "SELECT 1 FROM book_writer_took_over WHERE generation = $1 AND epoch = $2",
            &[&generation, &(epoch as i64)],
        )
        .map_err(unavailable)?
        .is_some();
    if recorded {
        return Ok(());
    }
    let partitions: Vec<String> = client
        .query(
            "SELECT partition, writer_group FROM book_partition_head
              WHERE generation = $1 AND epoch = $2
              ORDER BY partition",
            &[&generation, &(epoch as i64)],
        )
        .map_err(unavailable)?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        .map(|row| row.get::<_, String>(0))
        .collect();
    let by = by_this_member(meridian_changes::groups::ASSIGNED);
    client
        .execute(
            "INSERT INTO book_writer_took_over
                (epoch, member, partitions, why, origin, at_ns, generation)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (generation, epoch) DO NOTHING",
            &[
                &(epoch as i64),
                &by.member,
                &partitions,
                &by.why,
                &meridian_changes::origin(),
                &by.at_ns,
                &generation,
            ],
        )
        .map_err(unavailable)?;
    tracing::warn!(
        epoch,
        partitions = partitions.len(),
        "the book's writer adopted an epoch no takeover recorded: recorded now as its takeover"
    );
    Ok(())
}

/// The partition `groups`' group reads its epoch from: `control` with one
/// group or for group 0, else the first partition it owns; none where it
/// owns none.
///
/// For a writer holding `fence`, never a head never written at another
/// epoch than its token for it while its group's own epoch is its seat's
/// (one a move opened at its item's own is its own): made at the control
/// partition's for a partition this group owns (`make_partitions`, a raised
/// `bor.partitions`), it is taken at the group's epoch by its first batch,
/// by this same rule under its head's lock (`try_batch`), and names no
/// deposer until then (step 3d; section 6.8; PR CI 46568176771, failover
/// tolerant: P0 moved to group 0 by hand left P1, never written at the
/// control partition's epoch, the first group 1 owned, and its writer
/// stepped down on "the store's epoch is 1, another writer's"). A takeover
/// of the group raises its own row with every partition it owns, so a
/// writer taken over, its epoch not its group's, still reads that head as
/// another's; and a head another group's takeover raised
/// ([`taken_over`]) is read as that writer's. So is a head that names
/// another group ([`names_no_other`]): one past this member's count, which
/// `owned_in_row` reads as its rendezvous owner's, given it by the switch
/// at its own epoch while a raised count rolls out (section 6.3; the review
/// of 1dffd174, point 2).
fn anchor_of(
    client: &mut impl GenericClient,
    groups: meridian_changes::groups::Groups,
    fence: Option<&meridian_changes::Fence>,
) -> Result<Option<String>> {
    if groups.holds_control() {
        return Ok(Some(CONTROL_PARTITION.to_string()));
    }
    let heads = client
        .query(
            "SELECT partition, writer_group, sequence, epoch, generation
               FROM book_partition_head
              WHERE state = 'open' ORDER BY partition",
            &[],
        )
        .map_err(unavailable)?;
    let owned: Vec<&Row> = heads
        .iter()
        .filter(|head| owned_in_row(groups, head))
        .collect();
    let unwritten_at_another = |head: &Row| {
        head.get::<_, i64>(2) == 0
            && fence.is_some_and(|fence| {
                head.get::<_, i64>(3) as u64 != fence.token_of(head.get(0)).epoch
            })
    };
    // The first head it owns decides, unless it was never written and is
    // at another epoch while the group's own is the writer's: only then
    // are the group's own epoch and the takeovers' records read, once each.
    let Some(first) = owned.first() else {
        return Ok(None);
    };
    if !unwritten_at_another(first)
        || own_epoch(client, groups.mine())? != fence.map(|fence| fence.epoch())
    {
        return Ok(Some(first.get(0)));
    }
    let tokens: Vec<(i32, i64)> = owned
        .iter()
        .filter(|head| unwritten_at_another(head))
        .map(|head| (head.get(4), head.get(3)))
        .collect();
    let taken = taken_over(client, &tokens)?;
    Ok(owned
        .iter()
        .find(|head| {
            !unwritten_at_another(head)
                || !names_no_other(groups, head)
                || taken.contains(&(head.get(4), head.get(3), head.get(0)))
        })
        .map(|head| head.get(0)))
}

/// Whether the head `row` (its partition, then its `writer_group`) names
/// no group but `groups`' own: none, as `make_partitions` makes it, or
/// this one.
fn names_no_other(groups: Groups, row: &Row) -> bool {
    row.get::<_, Option<i32>>(1)
        .is_none_or(|group| group as u32 == groups.mine())
}

/// The heads the recorded takeovers at `tokens` (each a generation and an
/// epoch, as stored) raised, each as its token and its partition: what
/// [`raised_by_a_takeover`] reads of one head, read of a look's every head
/// in one query (the review of 1dffd174, point 6: a raised `bor.partitions`
/// leaves a group tens of heads never written, each asked of at every
/// look). By the whole token, as that is (R4).
fn taken_over(
    client: &mut impl GenericClient,
    tokens: &[(i32, i64)],
) -> Result<std::collections::HashSet<(i32, i64, String)>> {
    let (generations, epochs): (Vec<i32>, Vec<i64>) = tokens.iter().copied().unzip();
    Ok(client
        .query(
            "SELECT generation, epoch, unnest(partitions) FROM book_writer_took_over
              WHERE (generation, epoch) IN (SELECT * FROM unnest($1::integer[], $2::bigint[]))",
            &[&generations, &epochs],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

/// The generation the heads and group rows at `epoch` hold, the greatest:
/// what a writer adopting that epoch at start adopts with it (M2 3.1).
fn generation_at(client: &mut impl GenericClient, epoch: u64) -> Result<u32> {
    let generation: i32 = client
        .query_one(
            "SELECT greatest(
                (SELECT coalesce(max(generation), 0) FROM book_partition_head WHERE epoch = $1),
                (SELECT coalesce(max(generation), 0) FROM book_writer_group WHERE epoch = $1))",
            &[&(epoch as i64)],
        )
        .map_err(unavailable)?
        .get(0);
    Ok(u32::try_from(generation).unwrap_or_default())
}

/// Whether a recorded takeover raised `partition`'s head to `epoch`: the
/// takeover's record at that epoch names the partition
/// (`book_writer_took_over`, written by `raise` with the heads it raises
/// and by `record_adopted`). A head never written at an epoch not its
/// group's writer's is that writer's to take at its own only where none
/// did. Made at the control partition's epoch (`make_partitions`), after
/// that epoch's takeover, it is named by none. Raised by another group's
/// writer -- one at another count, which a lowered count or a raised one's
/// rollout leaves beside this one (section 6.3) and whose takeover raises
/// no row of this group's -- it is named by that writer's, and is its (the
/// review of 9c382a7f, finding 3). A record read, nothing written. By
/// the head's whole token, `held`: a takeover at the same epoch in an
/// earlier generation raised another head, not this one (R4).
fn raised_by_a_takeover(
    client: &mut impl GenericClient,
    partition: &str,
    held: meridian_changes::token::Token,
) -> Result<bool> {
    Ok(client
        .query_opt(
            "SELECT 1 FROM book_writer_took_over
              WHERE generation = $1 AND epoch = $2 AND $3 = ANY (partitions)",
            &[
                &i32::try_from(held.generation).unwrap_or(i32::MAX),
                &(held.epoch as i64),
                &partition,
            ],
        )
        .map_err(unavailable)?
        .is_some())
}

/// Whether `groups`' group owns the head `row` (its partition, then its
/// `writer_group`): the group the row names, else the rendezvous owner
/// (step 3d; ruled 2026-11-14). Read from the row, never the member's view,
/// so an epoch is raised only on what the group owns now -- and never
/// written into that view: a database the partition is not written in
/// holds a head of it at 0 named by its rendezvous owner (a raised
/// `bor.databases`), which is not its owner (PR CI 43648472142, tolerant:
/// group 1 took group 0's P0 for its own and read an account's journal
/// where none is). The view is each partition's furthest head's, as
/// `read_owners_from` and a batch under its head's lock read it.
fn owned_in_row(groups: Groups, row: &Row) -> bool {
    let partition: String = row.get(0);
    if partition == CONTROL_PARTITION {
        return groups.holds_control();
    }
    let owner = row
        .get::<_, Option<i32>>(1)
        .map(|group| group as u32)
        .filter(|group| *group < groups.count())
        .unwrap_or_else(|| meridian_changes::groups::owner(&partition, groups.count()));
    owner == groups.mine()
}

/// The epochs of the partitions `groups`' group owns, sorted, and the set of
/// every other group's.
fn epochs_of(
    client: &mut impl GenericClient,
    groups: meridian_changes::groups::Groups,
) -> Result<(Vec<u64>, std::collections::BTreeSet<u64>)> {
    let mut mine = Vec::new();
    let mut others = std::collections::BTreeSet::new();
    for row in client
        .query(
            "SELECT partition, writer_group, epoch, state FROM book_partition_head",
            &[],
        )
        .map_err(unavailable)?
    {
        let epoch: i64 = row.get(2);
        // A head a move let go is under no writer's epoch.
        if row.get::<_, &str>(3) == meridian_changes::moves::LET_GO {
            continue;
        }
        if owned_in_row(groups, &row) {
            mine.push(epoch as u64);
        } else {
            others.insert(epoch as u64);
        }
    }
    // Every other group's own epoch, kept while it owns nothing (step 3d).
    for row in client
        .query(
            "SELECT writer_group, epoch FROM book_writer_group WHERE writer_group <> $1",
            &[&(groups.mine() as i32)],
        )
        .map_err(unavailable)?
    {
        others.insert(row.get::<_, i64>(1) as u64);
    }
    mine.sort_unstable();
    Ok((mine, others))
}

/// End every other session holding a partition lock of `groups`' group
/// before its takeover raises their epoch (step 3d): its own deposed writer
/// stopped mid-batch, never another group's writer, which holds its own
/// partitions' locks -- and never a session of another database on the
/// same server (two of the book's databases, section 6.4), whose locks
/// carry the same keys.
fn end_deposed_holders(
    tx: &mut postgres::Transaction<'_>,
    groups: meridian_changes::groups::Groups,
) -> std::result::Result<i64, postgres::Error> {
    let partitions: Vec<String> = tx
        .query(
            "SELECT partition, writer_group FROM book_partition_head",
            &[],
        )?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        .map(|row| row.get::<_, String>(0))
        .collect();
    let keys: Vec<i64> = partitions.iter().map(|p| partition_lock(p)).collect();
    let ended: i64 = tx
        .query_one(
            "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid, $2))
               FROM (SELECT DISTINCT l.pid
                       FROM pg_locks l
                      WHERE l.locktype = 'advisory' AND l.granted
                        AND l.pid <> pg_backend_pid()
                        AND l.database = (SELECT oid FROM pg_database
                                           WHERE datname = current_database())
                        AND ((l.classid::bigint << 32) | l.objid::bigint) = ANY($1)) AS held",
            &[&keys, &meridian_changes::DEPOSED_GONE_WITHIN_MS],
        )?
        .get(0);
    if ended > 0 {
        tracing::warn!(
            sessions = ended,
            "ended this writer group's deposed writer's sessions still holding its partitions' locks"
        );
    }
    Ok(ended)
}

/// The book over several databases (step 3d; section 6.4): what its
/// [`crate::spread::Spread`] asks of each database's store.
/// Where a partition stands in one database, as a move reads it (step 3d;
/// section 6.8): its head's sequence and digest, the last entry's sequence,
/// digest and commit time this database holds of it, and the group its
/// head names.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Tip {
    pub head: u64,
    pub head_digest: Vec<u8>,
    pub held: u64,
    pub held_digest: Vec<u8>,
    pub held_at_ns: i64,
    pub writer_group: Option<u32>,
    pub epoch: u64,
    /// Let go by a move (M2 3.3): nothing commits under it.
    pub let_go: bool,
}

fn tip_of(client: &mut impl GenericClient, partition: &str) -> Result<Option<Tip>> {
    let Some(head) = client
        .query_opt(
            "SELECT sequence, last_digest, writer_group, epoch, state FROM book_partition_head
              WHERE partition = $1",
            &[&partition],
        )
        .map_err(unavailable)?
    else {
        return Ok(None);
    };
    let held = client
        .query_opt(
            "SELECT last_sequence, digest, committed_at_ns FROM book_entry
              WHERE partition = $1 ORDER BY last_sequence DESC LIMIT 1",
            &[&partition],
        )
        .map_err(unavailable)?;
    Ok(Some(Tip {
        head: head.get::<_, i64>(0).max(0) as u64,
        head_digest: head.get::<_, Option<Vec<u8>>>(1).unwrap_or_default(),
        writer_group: head.get::<_, Option<i32>>(2).map(|g| g as u32),
        epoch: head.get::<_, i64>(3) as u64,
        let_go: head.get::<_, &str>(4) == meridian_changes::moves::LET_GO,
        held: held
            .as_ref()
            .map_or(0, |row| row.get::<_, i64>(0).max(0) as u64),
        held_digest: held
            .as_ref()
            .and_then(|row| row.get::<_, Option<Vec<u8>>>(1))
            .unwrap_or_default(),
        held_at_ns: held.as_ref().map_or(0, |row| row.get(2)),
    }))
}

/// The epoch writer group `group` commits under in this database (step
/// 3d): the control partition's for group 0; a later group's own row
/// (`book_writer_group`), kept while it owns nothing, so a partition moved
/// back to it carries the epoch its writer holds. A group with no row yet
/// -- its writer has not taken over here -- has none, and a move never
/// makes one: an epoch no takeover recorded (CI 43820357549, reconfigure:
/// "commit(s) at an epoch no takeover recorded"). Its move waits at the
/// gate until its writer has taken over ([`PostgresStore::group_ready`]).
fn group_epoch(client: &mut impl GenericClient, group: u32) -> Result<u64> {
    own_epoch(client, group)?.ok_or_else(|| no_epoch_yet(group))
}

fn no_epoch_yet(group: u32) -> StoreError {
    StoreError::Unavailable(format!(
        "writer group {group} has no epoch in this database yet: its writer has not taken over, \
         so nothing is moved to it"
    ))
}

/// Writer group `group`'s own epoch in this database: the control
/// partition's for group 0, its `book_writer_group` row's past it; none
/// where it has no row yet.
fn own_epoch(client: &mut impl GenericClient, group: u32) -> Result<Option<u64>> {
    epoch_row(client, group, "")
}

/// [`group_epoch`], its row held against a takeover until `tx` ends: read
/// `FOR SHARE`, which waits for a takeover raising it and reads what that
/// committed, and which a takeover's `raise` waits for, locking the row
/// before it reads the heads. So a head written in `tx` at this epoch is
/// never under one a takeover raised meanwhile without raising the head
/// (the review of 9c382a7f, finding 4: a move's open read the epoch, a
/// takeover of its group committed, and the open wrote the head at the
/// epoch before it -- the writer taken over admitted, its successor
/// fenced). Steps 1 and 2 of the lock order (`raise`): group 0's is
/// the control head, a later group's its own row, and the head the caller
/// then writes is step 3. So never asked for while `tx` holds a head.
///
/// The row's whole token, generation and epoch from the one row read: what
/// a head opened under the group is made at (R1; M2 2.3).
/// The book's head tables, each with its generation (M2 3.3, a head first
/// made): each partition's head, control's among them, and each writer
/// group's row. The shard fences keep no generation.
const BOOK_HEADS: &[&str] = &["book_partition_head", "book_writer_group"];

fn group_token_held(
    tx: &mut postgres::Transaction<'_>,
    group: u32,
) -> Result<meridian_changes::token::Token> {
    let row = if group == 0 {
        tx.query_opt(
            "SELECT generation, epoch FROM book_partition_head WHERE partition = $1 FOR SHARE",
            &[&CONTROL_PARTITION],
        )
    } else {
        tx.query_opt(
            "SELECT generation, epoch FROM book_writer_group WHERE writer_group = $1 FOR SHARE",
            &[&(group as i32)],
        )
    }
    .map_err(unavailable)?;
    row.map(|row| meridian_changes::captured::stored(row.get(0), row.get(1)))
        .ok_or_else(|| no_epoch_yet(group))
}

fn epoch_row(client: &mut impl GenericClient, group: u32, held: &str) -> Result<Option<u64>> {
    let row = if group == 0 {
        client.query_opt(
            &format!("SELECT epoch FROM book_partition_head WHERE partition = $1{held}"),
            &[&CONTROL_PARTITION],
        )
    } else {
        client.query_opt(
            &format!("SELECT epoch FROM book_writer_group WHERE writer_group = $1{held}"),
            &[&(group as i32)],
        )
    }
    .map_err(unavailable)?;
    Ok(row.map(|row| row.get::<_, i64>(0) as u64))
}

/// `epoch` recorded as writer group `group`'s own where it has none yet (a
/// group past the first; group 0's is the control partition's), at the
/// generation the heads at that epoch hold: both parts from the heads the
/// epoch was read of, never a live epoch at generation 0 (R1).
fn keep_own_epoch(client: &mut impl GenericClient, group: u32, epoch: u64) -> Result<()> {
    if group == 0 {
        return Ok(());
    }
    client
        .execute(
            "INSERT INTO book_writer_group (writer_group, epoch, origin, generation)
             VALUES ($1, $2, $3,
                     (SELECT coalesce(max(generation), 0) FROM book_partition_head WHERE epoch = $2))
             ON CONFLICT (writer_group) DO NOTHING",
            &[
                &(group as i32),
                &(epoch as i64),
                &meridian_changes::origin(),
            ],
        )
        .map_err(unavailable)?;
    Ok(())
}

/// The ownership record's switch of a move (M2 4.2 step 4), as the mover
/// asks it: the item's new token, or why not.
pub type Switching<'a> =
    dyn Fn() -> std::result::Result<meridian_changes::token::Token, String> + 'a;

/// How a move's switch ended (step 3d; section 6.8).
#[derive(Debug, Clone, PartialEq)]
pub enum Switched {
    /// The target owns the partition from `closing` on, under `epoch`.
    Moved { closing: u64, epoch: u64 },
    /// The target's digest at the source's close differs: the source owns.
    DigestDiffers {
        closing: u64,
        source: Vec<u8>,
        target: Vec<u8>,
        at_ns: i64,
    },
    /// The switch did not finish within its bound: the source owns.
    TimedOut,
    /// The source let go at `closing`, its head naming the target, and the
    /// target's head is not opened yet: moved, its open owed to the control
    /// group's sweep (the review's C3), under `epoch` as read before.
    LetGo { closing: u64, epoch: u64 },
}

/// How long a switch between databases took, part by part (step 3d;
/// section 6.8): what its hold is made of, said in the member's log and
/// asserted by the crate's tests, so the hold stays short whatever the
/// partition's size.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SwitchTimes {
    /// Before the hold: the target's chain taken again as far as warmed,
    /// its accounts' projections copied, and the change log once more.
    pub before: std::time::Duration,
    /// Of `before`: the accounts' projections copied.
    pub warming: std::time::Duration,
    /// Waiting for the partition's lock: the source's batch in flight.
    pub waited: std::time::Duration,
    /// Under the lock: the rest of the change log copied.
    pub tail: std::time::Duration,
    /// Under the lock: the target's chain taken again to the close.
    pub chain: std::time::Duration,
    /// Under the lock: the accounts' rows and projections.
    pub accounts: std::time::Duration,
    /// From the lock taken to the switch's answer: the hold.
    pub held: std::time::Duration,
    /// The accounts whose projections were copied under the lock: those
    /// written since they were copied before it.
    pub copied: usize,
    /// The accounts the partition places.
    pub placed: usize,
}

impl PostgresStore {
    /// `partition` as this database holds it; none where it has no head.
    pub fn tip(&self, partition: &str) -> Result<Option<Tip>> {
        let mut conn = self.conn()?;
        tip_of(&mut *conn, partition)
    }

    /// This database's head of `partition`: its sequence, and whether it is
    /// written here -- never a head a move let go (its state `let-go`);
    /// none where it holds no head of it. The
    /// head row alone, for a read that asks before every answer
    /// ([`crate::spread::Spread`]): it commits nothing, so follows no
    /// timeline first. Asked on a connection waited for as any read's is
    /// where the read is `sent` here -- it reads here next, and a pool busy
    /// for a moment refuses nothing (the review of 2026-11-23 of this
    /// routing, finding 2) -- and for [`HEAD_CHECKOUT`] at most in any
    /// other database.
    ///
    /// INTERIM(v32): asked before every read naming an account only because
    /// a member's view of the writer groups is read on a timer; gone when
    /// v32 holds that a read with `read_after` is never answered from a
    /// copy a move let go.
    pub fn head_at(&self, partition: &str, sent: bool) -> Result<Option<(u64, bool)>> {
        self.head_asks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let conn = if sent {
            self.pool.get()
        } else {
            self.pool.get_timeout(HEAD_CHECKOUT)
        };
        Ok(conn
            .map_err(unavailable)?
            .query_opt(
                "SELECT sequence, state = 'open' FROM book_partition_head WHERE partition = $1",
                &[&partition],
            )
            .map_err(unavailable)?
            .map(|row| (row.get::<_, i64>(0).max(0) as u64, row.get(1))))
    }

    /// How many heads [`Self::head_at`] has been asked here.
    #[doc(hidden)]
    pub fn heads_asked(&self) -> u64 {
        self.head_asks.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The accounts this database places in `partition`.
    pub fn accounts_in(&self, partition: &str) -> Result<Vec<String>> {
        Ok(self
            .conn()?
            .query(
                "SELECT account_id FROM book_account WHERE partition = $1 ORDER BY account_id",
                &[&partition],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }

    /// `partition`'s entries copied from `from`'s database into this one
    /// past the entry at `after` (step 3d; section 6.4, "a snapshot ... then
    /// the change log"): in one snapshot of `from`, the partition's last
    /// sequence read first and its entries up to it alone, so the copy is
    /// whole up to the sequence it answers -- never a later entry ahead of
    /// an earlier one missed (the review's C1). Its accounts are the
    /// switch's to copy ([`Self::switch_partition`]): none is in this
    /// database before the switch commits it under the partition's lock
    /// (C5), each as the source holds it then (C6). From 0, the snapshot;
    /// after, the change log. Answers the last sequence copied.
    pub fn copy_partition_from(
        &self,
        from: &PostgresStore,
        partition: &str,
        after: u64,
    ) -> Result<u64> {
        use std::io::{Read, Write};
        let mut source = from.conn()?;
        let (copied, rows) = transaction::read(&mut source, unavailable, |snapshot| {
            let copied: i64 = snapshot
                .query_one(
                    "SELECT coalesce(max(last_sequence), $2) FROM book_entry WHERE partition = $1",
                    &[&partition, &(after as i64)],
                )
                .map_err(unavailable)?
                .get(0);
            meridian_changes::moves::points::reached("book.copy.accounts", partition)
                .and_then(|_| meridian_changes::moves::points::reached("book.copy.read", partition))
                .map_err(StoreError::Unavailable)?;
            let mut rows = Vec::new();
            snapshot
                .copy_out(&format!(
                "COPY (SELECT * FROM book_entry WHERE partition = '{}' AND last_sequence > {after}
                        AND last_sequence <= {copied}) TO STDOUT (FORMAT binary)",
                partition.replace('\'', "''")
            ))
                .map_err(unavailable)?
                .read_to_end(&mut rows)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            Ok((copied, rows))
        })?;
        drop(source);
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            tx.batch_execute(
                "CREATE TEMP TABLE IF NOT EXISTS moving_partition (LIKE book_entry) ON COMMIT DROP",
            )
            .map_err(unavailable)?;
            let mut writer = tx
                .copy_in("COPY moving_partition FROM STDIN (FORMAT binary)")
                .map_err(unavailable)?;
            writer
                .write_all(&rows)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            writer.finish().map_err(unavailable)?;
            tx.execute(
                "INSERT INTO book_entry SELECT * FROM moving_partition ON CONFLICT DO NOTHING",
                &[],
            )
            .map_err(unavailable)?;
            Ok(copied as u64)
        })
    }

    /// What `source` reads of `accounts` in each of `tables` copied into
    /// `target`'s transaction, a table at a time (step 3d; section 6.4): a
    /// partition's move between databases. What `target` held of them in a
    /// projection's table is replaced; their rows take the source's
    /// placement; their entries are added by their own keys, `partition`'s
    /// left to the change log's copy. `staged` names the transaction's
    /// temporary tables, one name a call.
    fn copy_accounts(
        source: &mut Transaction<'_>,
        target: &mut Transaction<'_>,
        accounts: &[String],
        tables: &[&str],
        partition: &str,
        staged: &str,
    ) -> Result<()> {
        use std::io::{Read, Write};
        if accounts.is_empty() {
            return Ok(());
        }
        let theirs = format!("account_id = ANY({})", text_array(accounts));
        for table in tables {
            let (kept, on_conflict) = match *table {
                "book_account" => (
                    theirs.clone(),
                    "ON CONFLICT (account_id) DO UPDATE SET partition = EXCLUDED.partition",
                ),
                "book_entry" => (
                    format!(
                        "{theirs} AND partition <> '{}'",
                        partition.replace('\'', "''")
                    ),
                    "ON CONFLICT DO NOTHING",
                ),
                _ => {
                    target
                        .execute(
                            &format!("DELETE FROM {table} WHERE account_id = ANY($1)"),
                            &[&accounts],
                        )
                        .map_err(unavailable)?;
                    (theirs.clone(), "ON CONFLICT DO NOTHING")
                }
            };
            let mut rows = Vec::new();
            source
                .copy_out(&format!(
                    "COPY (SELECT * FROM {table} WHERE {kept}) TO STDOUT (FORMAT binary)"
                ))
                .map_err(unavailable)?
                .read_to_end(&mut rows)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            target
                .batch_execute(&format!(
                    "CREATE TEMP TABLE {staged}_{table} (LIKE {table}) ON COMMIT DROP"
                ))
                .map_err(unavailable)?;
            let mut writer = target
                .copy_in(&format!("COPY {staged}_{table} FROM STDIN (FORMAT binary)"))
                .map_err(unavailable)?;
            writer
                .write_all(&rows)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            writer.finish().map_err(unavailable)?;
            target
                .execute(
                    &format!("INSERT INTO {table} SELECT * FROM {staged}_{table} {on_conflict}"),
                    &[],
                )
                .map_err(unavailable)?;
        }
        Ok(())
    }

    /// `partition`'s chain as this database holds it, from the entry after
    /// `after` (whose digest is `previous`) to `upto`, taken again entry by
    /// entry (step 3d; section 6.8, step 4's digest at N; the review's C9):
    /// each entry following the one before it with no sequence missed, and
    /// matching its digest. Answers the digest at `upto`, or what broke.
    pub fn chain_of(
        &self,
        partition: &str,
        after: u64,
        previous: &[u8],
        upto: u64,
    ) -> Result<std::result::Result<Vec<u8>, String>> {
        let mut conn = self.conn()?;
        let mut at = after;
        let mut digest = previous.to_vec();
        while at < upto {
            let rows = conn
                .query(
                    &format!(
                        "SELECT {ENTRY_COLUMNS} FROM book_entry
                          WHERE partition = $1 AND first_sequence > $2 AND first_sequence <= $3
                          ORDER BY first_sequence LIMIT 1000"
                    ),
                    &[&partition, &(at as i64), &(upto as i64)],
                )
                .map_err(unavailable)?;
            if rows.is_empty() {
                return Ok(Err(format!("the entries after sequence {at} are missing")));
            }
            for row in &rows {
                let first = row.get::<_, i64>(3) as u64;
                let last = row.get::<_, i64>(4) as u64;
                if first != at + 1 {
                    return Ok(Err(format!(
                        "sequences {} to {} are missing",
                        at + 1,
                        first.saturating_sub(1)
                    )));
                }
                let (canonical, stored_previous, stored) = stored_of(row);
                if !stored.is_empty() {
                    if !digest.is_empty() && stored_previous != digest {
                        return Ok(Err(format!(
                            "the entry at sequence {last} does not follow the one before it"
                        )));
                    }
                    let taken = meridian_changes::integrity::chained(&stored_previous, &canonical);
                    if taken != stored {
                        return Ok(Err(format!(
                            "the entry at sequence {last} does not match its digest"
                        )));
                    }
                    digest = taken;
                }
                at = last;
            }
        }
        Ok(Ok(digest))
    }

    /// A move's switch of `partition`, held by this database, to writer
    /// group `target` in `to`'s (step 3d; section 6.8, step 4), its target
    /// warmed up to `warmed`: under the partition's lock, so the source's
    /// batch in flight finishes first and the next waits (the hold), the
    /// source's close at its head N; `to` brought to N where it is another
    /// database, its chain taken again to N and compared with the source's
    /// digest there. What grows with the partition is done before the lock
    /// -- the chain as far as warmed, and its accounts' projections, copied
    /// into a transaction of `to`'s that only the switch commits -- and
    /// under it only what was written since: the rest of the change log,
    /// the chain on to N, the accounts with an entry since, and each
    /// account's row. So the hold stays short whatever the partition's
    /// size (PR CI 43675491409: 35 accounts copied whole under the lock
    /// held its writes 5.4 s). Within one database, the head named the target's at
    /// its group's epoch. Across two, never two owners (the review's C3):
    /// the target's head first let go naming the target (its state
    /// `let-go`, under which nothing commits), then the source lets go -- its
    /// head named the target, let go too -- and is committed; only then is the
    /// target's head opened at N under its group's epoch. A failure between
    /// leaves the source let go, the durable intent the control group's sweep
    /// finishes from ([`Switched::LetGo`]). A move to the same group's own
    /// database (a database count raised) opens the target first and lets
    /// the source go after: one group, which writes where its head
    /// is. Within `bound` of its start until the source lets go, else
    /// nothing changes. `differ` makes the digests differ (CI's
    /// MERIDIAN_MOVE_DIGEST_FILE).
    pub fn switch_partition(
        &self,
        to: &PostgresStore,
        partition: &str,
        target: u32,
        bound: std::time::Duration,
        differ: bool,
        warmed: u64,
    ) -> Result<Switched> {
        self.switch_partition_timed(to, partition, target, bound, differ, warmed, None)
            .map(|(switched, _)| switched)
    }

    /// [`Self::switch_partition`], and how long each part of it took.
    ///
    /// `switching`, where the move runs through the ownership record (M2
    /// 4.2): the record's switch, asked once the source has let go at N and
    /// before the target opens; the target's head is opened at N under the
    /// token it answers, both parts, where the target is the mover's own
    /// group -- another group's writer opens it from the record (4.2 step
    /// 5; DL 2026-12-20, ruling A). Refused or failed, nothing opens: the
    /// source stays let go and the record `moving`, for the mover or the
    /// next holder of its seat to finish or undo from the record (4.2,
    /// Crashes).
    #[allow(clippy::too_many_arguments)]
    pub fn switch_partition_timed(
        &self,
        to: &PostgresStore,
        partition: &str,
        target: u32,
        bound: std::time::Duration,
        differ: bool,
        warmed: u64,
        switching: Option<&Switching<'_>>,
    ) -> Result<(Switched, SwitchTimes)> {
        let mut times = SwitchTimes::default();
        let mut locked = None;
        let switched = self.switch_within(
            to,
            partition,
            target,
            bound,
            differ,
            warmed,
            switching,
            &mut times,
            &mut locked,
        );
        if let Some(locked) = locked {
            times.held = locked.elapsed();
        }
        if !std::ptr::eq(self, to) {
            tracing::info!(
                partition,
                target,
                before_ms = times.before.as_millis() as u64,
                warming_ms = times.warming.as_millis() as u64,
                waited_ms = times.waited.as_millis() as u64,
                tail_ms = times.tail.as_millis() as u64,
                chain_ms = times.chain.as_millis() as u64,
                accounts_ms = times.accounts.as_millis() as u64,
                held_ms = times.held.as_millis() as u64,
                copied = times.copied,
                placed = times.placed,
                "a partition's switch between databases: its hold, part by part"
            );
        }
        switched.map(|switched| (switched, times))
    }

    #[allow(clippy::too_many_arguments)]
    fn switch_within(
        &self,
        to: &PostgresStore,
        partition: &str,
        target: u32,
        bound: std::time::Duration,
        differ: bool,
        warmed: u64,
        switching: Option<&Switching<'_>>,
        times: &mut SwitchTimes,
        locked: &mut Option<std::time::Instant>,
    ) -> Result<Switched> {
        let began = std::time::Instant::now();
        let left = |began: std::time::Instant| bound.saturating_sub(began.elapsed());
        let same = std::ptr::eq(self, to);
        let mut conn = self.conn()?;
        let timed_out = |failed: &postgres::Error| {
            matches!(
                failed.code(),
                Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE)
                    | Some(&postgres::error::SqlState::QUERY_CANCELED)
            )
        };
        let copied_tables: Vec<&str> = ACCOUNT_TABLES
            .iter()
            .copied()
            .filter(|table| *table != "book_account")
            .collect();
        // How the source's transaction ends: answered before its commit,
        // nothing of it kept; or committed, its COMMIT's outcome read.
        enum Ending {
            Answered(Switched),
            Same {
                closing: u64,
                epoch: u64,
            },
            // Let go here, the record's switch and the open owed.
            LetGoHere {
                closing: u64,
                head_digest: Vec<u8>,
            },
            Home {
                closing: u64,
                epoch: u64,
            },
            Away {
                closing: u64,
                epoch: u64,
                head_digest: Vec<u8>,
            },
        }
        transaction::write_ending(
            &mut conn,
            unavailable,
            |tx| {
                if same {
                    times.before = began.elapsed();
                    let Some(source) =
                        Self::hold_partition(tx, partition, left(began), times, locked, timed_out)?
                    else {
                        return Ok(Ending::Answered(Switched::TimedOut));
                    };
                    let closing = source.head;
                    let mut target_digest = source.held_digest.clone();
                    if differ {
                        target_digest.push(0xff);
                    }
                    if source.held != closing || target_digest != source.head_digest {
                        return Ok(Ending::Answered(Switched::DigestDiffers {
                            closing,
                            source: source.head_digest,
                            target: target_digest,
                            at_ns: meridian_changes::now_ns(),
                        }));
                    }
                    if switching.is_some() {
                        // Through the record: let go at N here first (4.2
                        // step 2); the switch and the open follow it.
                        tx.execute(
                            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
                            &[&partition],
                        )
                        .map_err(unavailable)?;
                        return Ok(Ending::LetGoHere {
                            closing,
                            head_digest: source.head_digest,
                        });
                    }
                    let epoch = group_epoch(&mut **tx, target)?;
                    tx.execute(
                        "UPDATE book_partition_head SET writer_group = $2, epoch = $3 WHERE partition = $1",
                        &[&partition, &(target as i32), &(epoch as i64)],
                    )
                    .map_err(unavailable)?;
                    return Ok(Ending::Same { closing, epoch });
                }
                // Before the hold, between databases, what grows with the
                // partition (growth is configuration: the hold stays short
                // whatever its size): the target's chain taken again as far
                // as warmed; then its accounts' projections, as one snapshot
                // of the source holds them at its sequence `at`, copied into
                // a transaction of the target's left open -- nothing of them
                // is in the target for any read or any other writer until the
                // switch commits it under the lock, and a switch that ends any
                // other way leaves nothing (the review's C5); then the change
                // log again, and the chain on to it, so the hold begins with a
                // short tail. The target's transaction nests in the source's,
                // and commits before it, as it always did.
                let mut target_conn = to.conn()?;
                let copied = transaction::write(&mut target_conn, unavailable, |warm| {
                    let mut warmed = warmed;
                    let upto = warmed.min(to.tip(partition)?.map_or(0, |tip| tip.held));
                    let mut verified = to
                        .chain_of(partition, 0, &[], upto)?
                        .ok()
                        .map(|digest| (upto, digest));
                    let part = std::time::Instant::now();
                    // The whole partition's accounts, however many: without
                    // the serving session's statement_timeout (section 10a).
                    meridian_changes::serving::unbounded(warm).map_err(unavailable)?;
                    let mut reading = self.conn()?;
                    let (at, warmed_accounts) = transaction::read(
                        &mut reading,
                        unavailable,
                        |snapshot| {
                            meridian_changes::serving::unbounded(snapshot).map_err(unavailable)?;
                            let at = snapshot
                                .query_one(
                                    "SELECT coalesce(max(last_sequence), 0) FROM book_entry WHERE partition = $1",
                                    &[&partition],
                                )
                                .map_err(unavailable)?
                                .get::<_, i64>(0) as u64;
                            let warmed_accounts: Vec<String> = snapshot
                                .query(
                                    "SELECT account_id FROM book_account WHERE partition = $1 ORDER BY account_id",
                                    &[&partition],
                                )
                                .map_err(unavailable)?
                                .iter()
                                .map(|row| row.get(0))
                                .collect();
                            Self::copy_accounts(
                                snapshot,
                                warm,
                                &warmed_accounts,
                                &copied_tables,
                                partition,
                                "warmed",
                            )?;
                            Ok((at, warmed_accounts))
                        },
                    )?;
                    drop(reading);
                    times.warming = part.elapsed();
                    warmed = to.copy_partition_from(self, partition, warmed)?;
                    if let Some((after, previous)) = verified.take() {
                        verified = to
                            .chain_of(partition, after, &previous, warmed)?
                            .ok()
                            .map(|digest| (warmed, digest));
                    }
                    times.before = began.elapsed();
                    let Some(source) =
                        Self::hold_partition(tx, partition, left(began), times, locked, timed_out)?
                    else {
                        warm.undo();
                        return Ok(Err(Switched::TimedOut));
                    };
                    let closing = source.head;
                    // The target at N: the change log copied up to N while the
                    // source is held, its chain taken again from where it was
                    // before the hold.
                    let part = std::time::Instant::now();
                    to.copy_partition_from(self, partition, warmed)?;
                    times.tail = part.elapsed();
                    let part = std::time::Instant::now();
                    let (after, previous) = verified.unwrap_or((0, Vec::new()));
                    let chained = to.chain_of(partition, after, &previous, closing)?;
                    times.chain = part.elapsed();
                    let mut target_digest = match chained {
                        Ok(digest) => digest,
                        Err(broken) => {
                            tracing::warn!(
                                partition,
                                broken,
                                "a move's target holds the partition broken"
                            );
                            Vec::new()
                        }
                    };
                    if differ {
                        target_digest.push(0xff);
                    }
                    if target_digest != source.head_digest {
                        warm.undo();
                        return Ok(Err(Switched::DigestDiffers {
                            closing,
                            source: source.head_digest,
                            target: target_digest,
                            at_ns: meridian_changes::now_ns(),
                        }));
                    }
                    if left(began).is_zero() {
                        warm.undo();
                        return Ok(Err(Switched::TimedOut));
                    }
                    // Its accounts as the source holds them at N: those with
                    // an entry since the sequence their projections were
                    // copied at, and any placed in it since, copied again;
                    // what was copied of one that left it since taken out;
                    // and each one's row, with which the target holds the
                    // account. Committed here, under the lock: none stale (the
                    // review's C6), and none in the target before.
                    let part = std::time::Instant::now();
                    let mut reading = self.conn()?;
                    let (stale, placed) = transaction::read(
                        &mut reading,
                        unavailable,
                        |current| {
                            let placed: Vec<String> = current
                                .query(
                                    "SELECT account_id FROM book_account WHERE partition = $1 ORDER BY account_id",
                                    &[&partition],
                                )
                                .map_err(unavailable)?
                                .iter()
                                .map(|row| row.get(0))
                                .collect();
                            let written: std::collections::BTreeSet<String> = current
                                .query(
                                    "SELECT DISTINCT account_id FROM book_entry
                                      WHERE partition = $1 AND first_sequence > $2",
                                    &[&partition, &(at as i64)],
                                )
                                .map_err(unavailable)?
                                .iter()
                                .map(|row| row.get(0))
                                .collect();
                            let stale: Vec<String> = placed
                                .iter()
                                .filter(|account| {
                                    written.contains(*account) || !warmed_accounts.contains(account)
                                })
                                .cloned()
                                .collect();
                            let gone: Vec<String> = warmed_accounts
                                .iter()
                                .filter(|account| !placed.contains(account))
                                .cloned()
                                .collect();
                            if !gone.is_empty() {
                                // Its entries stay, as an account's warmed for
                                // its own move do.
                                for table in
                                    copied_tables.iter().filter(|table| **table != "book_entry")
                                {
                                    warm.execute(
                                        &format!("DELETE FROM {table} WHERE account_id = ANY($1)"),
                                        &[&gone],
                                    )
                                    .map_err(unavailable)?;
                                }
                            }
                            Self::copy_accounts(
                                current,
                                warm,
                                &stale,
                                &copied_tables,
                                partition,
                                "switched",
                            )?;
                            Self::copy_accounts(
                                current,
                                warm,
                                &placed,
                                &["book_account"],
                                partition,
                                "switched",
                            )?;
                            Ok((stale, placed))
                        },
                    )?;
                    drop(reading);
                    Ok(Ok((source, part, stale, placed)))
                })?;
                // The target's transaction committed: its accounts are there.
                let (source, part, stale, placed) = match copied {
                    Ok(copied) => copied,
                    Err(answered) => return Ok(Ending::Answered(answered)),
                };
                let closing = source.head;
                let from = source.writer_group.unwrap_or_else(|| {
                    meridian_changes::groups::owner(partition, self.groups.count())
                });
                for account in &placed {
                    to.place(account, partition);
                }
                times.accounts = part.elapsed();
                times.copied = stale.len();
                times.placed = placed.len();
                meridian_changes::moves::points::reached("book.switch.copied", partition)
                    .map_err(StoreError::Unavailable)?;
                if left(began).is_zero() {
                    return Ok(Ending::Answered(Switched::TimedOut));
                }
                if switching.is_some() {
                    // Through the record (4.2 steps 2, 4, 5): the target's
                    // head let go naming the target, so a write that finds
                    // it there waits; the source let go at N; the record's
                    // switch, and only then the target's open.
                    to.point_to(partition, target)?;
                    tx.execute(
                        "UPDATE book_partition_head SET writer_group = $2, state = 'let-go'
                          WHERE partition = $1",
                        &[&partition, &(target as i32)],
                    )
                    .map_err(unavailable)?;
                    return Ok(Ending::Away {
                        closing,
                        epoch: 0,
                        head_digest: source.head_digest,
                    });
                }
                if from == target {
                    // The same group, home: the target opened first; the
                    // source let go after, so a write routed there goes
                    // home.
                    let epoch = to.open_at(partition, closing, target, &source.head_digest)?;
                    tx.execute(
                        "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
                        &[&partition],
                    )
                    .map_err(unavailable)?;
                    return Ok(Ending::Home { closing, epoch });
                }
                // Another group's: the target's head let go naming it first,
                // so a write that finds it there waits, never committed or
                // fenced; then the source lets go.
                let epoch = group_epoch(&mut *to.conn()?, target)?;
                to.point_to(partition, target)?;
                tx.execute(
                    "UPDATE book_partition_head SET writer_group = $2, state = 'let-go' WHERE partition = $1",
                    &[&partition, &(target as i32)],
                )
                .map_err(unavailable)?;
                Ok(Ending::Away {
                    closing,
                    epoch,
                    head_digest: source.head_digest,
                })
            },
            |ending, commit| match ending {
                Ending::Answered(switched) => Ok(switched),
                Ending::Same { closing, epoch } => match commit.commit() {
                    Ok(()) => {
                        self.groups.assign(partition, Some(target));
                        Ok(Switched::Moved { closing, epoch })
                    }
                    Err(failed) if timed_out(&failed) => Ok(Switched::TimedOut),
                    Err(failed) => Err(unavailable(failed)),
                },
                Ending::LetGoHere {
                    closing,
                    head_digest,
                } => {
                    match commit.commit() {
                        Ok(()) => {}
                        Err(failed) if timed_out(&failed) => return Ok(Switched::TimedOut),
                        Err(failed) => return Err(unavailable(failed)),
                    }
                    // Let go: unserved until it opens (M2 4.2 step 5).
                    self.hold_moving(partition);
                    // A mover stopped here leaves the record `moving` and
                    // its source let go, finished from the record (M2 4.2,
                    // Crashes): a test stops it here.
                    meridian_changes::moves::points::reached("book.switch.let-go", partition)
                        .map_err(StoreError::Unavailable)?;
                    let switch = switching.expect("let go here only through the record");
                    let token = switch().map_err(StoreError::Unavailable)?;
                    self.groups.assign(partition, Some(target));
                    // Another group's: its writer opens it from the record
                    // (M2 4.2 step 5; DL 2026-12-20, ruling A). The mover
                    // never opens at another group's partition.
                    if target != self.groups.mine() {
                        self.serve([partition]);
                        return Ok(Switched::Moved {
                            closing,
                            epoch: token.epoch,
                        });
                    }
                    let epoch =
                        self.open_under(partition, closing, target, &head_digest, Some(token))?;
                    self.serve([partition]);
                    Ok(Switched::Moved { closing, epoch })
                }
                Ending::Home { closing, epoch } => {
                    if let Err(failed) = commit.commit() {
                        tracing::warn!(partition, %failed, "a partition moved home: its old head stays its group's, level with home");
                    }
                    Ok(Switched::Moved { closing, epoch })
                }
                Ending::Away {
                    closing,
                    epoch,
                    head_digest,
                } => {
                    let committed = commit
                        .commit()
                        .map_err(|failed| (timed_out(&failed), unavailable(failed)))
                        .and_then(|_| {
                            meridian_changes::moves::points::reached(
                                "book.switch.committed",
                                partition,
                            )
                            .map_err(|lost| (false, StoreError::Unavailable(lost)))
                        });
                    if let Err((timed_out, failed)) = committed {
                        // Committed, its answer lost, or not: as the source's
                        // head says now (the review's A1), never undone on the
                        // target's side.
                        let let_go = self
                            .tip(partition)?
                            .is_some_and(|tip| tip.writer_group == Some(target) && tip.let_go);
                        if !let_go {
                            return if timed_out {
                                Ok(Switched::TimedOut)
                            } else {
                                Err(failed)
                            };
                        }
                    }
                    // Let go through the record: unserved on either side
                    // until the target opens it (M2 4.2 step 5).
                    if switching.is_some() {
                        self.hold_moving(partition);
                        to.hold_moving(partition);
                    }
                    // Through the record: its switch before the target opens,
                    // and the open under the token it answers (4.2 steps 4-5).
                    let token = match switching {
                        Some(switch) => Some(switch().map_err(StoreError::Unavailable)?),
                        None => None,
                    };
                    let epoch = token.map_or(epoch, |token| token.epoch);
                    self.groups.assign(partition, Some(target));
                    if let Err(failed) =
                        meridian_changes::moves::points::reached("book.switch.between", partition)
                    {
                        tracing::warn!(
                            partition,
                            failed,
                            "a partition let go: its target opens on the sweep"
                        );
                        // Another group's: its writer opens it from the
                        // record, and the mover's own stores hold nothing
                        // for it (DL 2026-12-20, ruling A).
                        if token.is_some() && target != self.groups.mine() {
                            self.serve([partition]);
                            to.serve([partition]);
                        }
                        return Ok(Switched::LetGo { closing, epoch });
                    }
                    // Through the record to another group: its writer opens
                    // it from the record (M2 4.2 step 5; DL 2026-12-20,
                    // ruling A). The mover never opens at another group's
                    // partition.
                    if token.is_some() && target != self.groups.mine() {
                        self.serve([partition]);
                        to.serve([partition]);
                        return Ok(Switched::Moved { closing, epoch });
                    }
                    match to.open_under(partition, closing, target, &head_digest, token) {
                        Ok(epoch) => {
                            self.serve([partition]);
                            to.serve([partition]);
                            Ok(Switched::Moved { closing, epoch })
                        }
                        Err(failed) => {
                            tracing::warn!(partition, %failed, "a partition let go: its target opens on the sweep");
                            Ok(Switched::LetGo { closing, epoch })
                        }
                    }
                }
            },
        )
    }

    /// The switch's hold on its source: the partition's lock, waited for no
    /// longer than `bound`, and its head as held under it -- none where the
    /// wait ran out.
    fn hold_partition(
        tx: &mut Transaction<'_>,
        partition: &str,
        bound: std::time::Duration,
        times: &mut SwitchTimes,
        locked: &mut Option<std::time::Instant>,
        timed_out: impl Fn(&postgres::Error) -> bool,
    ) -> Result<Option<Tip>> {
        let asked = std::time::Instant::now();
        let bounded = bound.as_millis().max(1).to_string();
        if let Err(failed) = tx.execute(
            "SELECT pg_advisory_xact_lock($1)
               FROM (SELECT set_config('lock_timeout', $2, true),
                            set_config('statement_timeout', $2, true)) AS bounded",
            &[&partition_lock(partition), &bounded],
        ) {
            return if timed_out(&failed) {
                Ok(None)
            } else {
                Err(unavailable(failed))
            };
        }
        times.waited = asked.elapsed();
        *locked = Some(std::time::Instant::now());
        let source = tip_of(tx, partition)?.ok_or_else(|| {
            StoreError::Unavailable(format!("the book has no partition {partition}"))
        })?;
        tx.execute(
            "SELECT 1 FROM book_partition_head WHERE partition = $1 FOR UPDATE",
            &[&partition],
        )
        .map_err(unavailable)?;
        Ok(Some(source))
    }

    /// Each account move's close this database holds with no open of it
    /// here, committed before `before_ns` (step 3d): the opens the control
    /// group's sweep owes, where no other database holds them either.
    pub fn closes_without_opens(&self, before_ns: i64) -> Result<Vec<Entry>> {
        self.conn()?
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry c
                      WHERE c.idempotency_key LIKE 'account-move:%' AND c.committed_at_ns < $1
                        AND c.sender IN ('book', '')
                        AND NOT EXISTS (
                            SELECT 1 FROM book_entry o
                             WHERE o.account_id = c.account_id
                               AND o.sender IN ('book', '')
                               AND o.idempotency_key = 'account-open:' || c.account_id || ':'
                                                       || c.partition || ':' || c.first_sequence)"
                ),
                &[&before_ns],
            )
            .map_err(unavailable)?
            .iter()
            .map(entry_of)
            .collect()
    }

    /// Whether this database holds `account_id`'s entry kept by `key`.
    pub fn holds_entry(&self, account_id: &str, key: &str) -> Result<bool> {
        Ok(self
            .conn()?
            .query_opt(
                "SELECT 1 FROM book_entry WHERE account_id = $1 AND idempotency_key = $2
                  AND sender IN ('book', '')",
                &[&account_id, &key],
            )
            .map_err(unavailable)?
            .is_some())
    }

    /// When the entry of `partition` at `sequence` was committed, as this
    /// database holds it; 0 where it holds none.
    pub fn held_at(&self, partition: &str, sequence: u64) -> Result<i64> {
        Ok(self
            .conn()?
            .query_opt(
                "SELECT committed_at_ns FROM book_entry WHERE partition = $1 AND first_sequence <= $2
                  ORDER BY first_sequence DESC LIMIT 1",
                &[&partition, &(sequence as i64)],
            )
            .map_err(unavailable)?
            .map_or(0, |row| row.get(0)))
    }

    /// `partition`'s head here let go, naming writer group `group` (its
    /// state `let-go`; M2 3.3): nothing commits under it, and a write that
    /// finds it waits. A head held here keeps its token; one made here is
    /// made at epoch 0, let go.
    fn point_to(&self, partition: &str, group: u32) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO book_partition_head (partition, sequence, epoch, origin, writer_group,
                                                  state)
                 VALUES ($1, 0, 0, $3, $2, 'let-go')
                 ON CONFLICT (partition) DO UPDATE
                    SET writer_group = EXCLUDED.writer_group, state = 'let-go'",
                &[&partition, &(group as i32), &meridian_changes::origin()],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    /// `partition`'s head here opened at `closing`, its digest `digest`,
    /// named writer group `group`'s at its epoch in this database: a move's
    /// target, once its source let go. Answers the epoch.
    ///
    /// Bounded ([`OPEN_BOUND`]): a mover frozen here holds its group's
    /// epoch against a takeover no longer than that, and one slow but live
    /// no longer than a serving statement waits. An open that runs out
    /// fails as any open that fails: the caller's move fails, or lets the
    /// partition go for the sweep to open.
    pub fn open_at(&self, partition: &str, closing: u64, group: u32, digest: &[u8]) -> Result<u64> {
        self.open_under(partition, closing, group, digest, None)
    }

    /// [`Self::open_at`], under `token` where the record's switch answered
    /// one (M2 4.2 step 5: the target opens under the new token), else
    /// under the group's token held in this database. Under the record's
    /// token, a head held above it is refused as fenced, nothing changed
    /// (3.3, lower).
    pub fn open_under(
        &self,
        partition: &str,
        closing: u64,
        group: u32,
        digest: &[u8],
        token: Option<meridian_changes::token::Token>,
    ) -> Result<u64> {
        let mut conn = self.conn()?;
        let opened = transaction::write(&mut conn, unavailable, |tx| {
            tx.batch_execute(&format!(
                "SET LOCAL lock_timeout = {bound};
                 SET LOCAL idle_in_transaction_session_timeout = {bound}",
                bound = OPEN_BOUND.as_millis()
            ))
            .map_err(unavailable)?;
            // The group's token whole: the head is opened at both its
            // parts, never at generation 0 or a pointer row's (R1). The
            // record's token is the item's own, which only grows: a head
            // held above it -- the other side's fence at a later
            // generation (DL 2026-12-19, M2 batch 1219b item 1) -- is never
            // brought down by it (3.3, lower: refused, nothing written).
            let (token, compared) = match token {
                Some(token) => (token, true),
                None => (group_token_held(tx, group)?, false),
            };
            let epoch = token.epoch;
            meridian_changes::moves::points::reached("book.open.epoch", partition)
                .map_err(StoreError::Unavailable)?;
            // A head this database had none of is made only at or above
            // the greatest generation of its heads, compared in the
            // statement that makes it (M2 3.3; DL 2026-12-18 N1): a mover
            // a restore's stop missed makes none. One there is opened.
            let opened = tx
                .execute(
                    &format!(
                        "INSERT INTO book_partition_head (partition, sequence, epoch, origin,
                                                          last_digest, writer_group, generation)
                         SELECT $1::text, $2::bigint, $3::bigint, $4::text, $5::bytea,
                                $6::integer, $7::integer
                          WHERE $7::integer >= {}
                             OR EXISTS (SELECT 1 FROM book_partition_head WHERE partition = $1)
                         ON CONFLICT (partition) DO UPDATE
                            SET sequence = EXCLUDED.sequence, epoch = EXCLUDED.epoch,
                                last_digest = EXCLUDED.last_digest,
                                writer_group = EXCLUDED.writer_group,
                                generation = EXCLUDED.generation, state = 'open'
                          WHERE NOT $8::boolean
                             OR (book_partition_head.state = 'let-go'
                                 AND (book_partition_head.generation, book_partition_head.epoch)
                                     <= (EXCLUDED.generation, EXCLUDED.epoch))",
                        meridian_changes::captured::greatest_generation_of(BOOK_HEADS)
                    ),
                    &[
                        &partition,
                        &(closing as i64),
                        &(epoch as i64),
                        &meridian_changes::origin(),
                        &digest,
                        &(group as i32),
                        &i32::try_from(token.generation).unwrap_or(i32::MAX),
                        &compared,
                    ],
                )
                .map_err(unavailable)?;
            // The head written and held to the commit: what a takeover's
            // raise, which takes every head, waits for, no longer than the
            // bound above. A test freezes the open here.
            meridian_changes::moves::points::reached("book.open.written", partition)
                .map_err(StoreError::Unavailable)?;
            if opened == 0 && compared {
                let held = tx
                    .query_opt(
                        "SELECT generation, epoch, state, writer_group, sequence
                           FROM book_partition_head WHERE partition = $1",
                        &[&partition],
                    )
                    .map_err(unavailable)?;
                if let Some(held) = held {
                    let head = meridian_changes::token::Token {
                        generation: u32::try_from(held.get::<_, i32>(0)).unwrap_or_default(),
                        epoch: held.get::<_, i64>(1) as u64,
                    };
                    if head > token {
                        return Err(meridian_changes::Fenced { mine: token, head }.into());
                    }
                    // Open already under this token, named this group, at
                    // or past the close: opened once, by the mover of its
                    // group or its writer from the record (M2 4.2 step 5;
                    // DL 2026-12-20, ruling A), and never opened again
                    // back to the close over what was written since.
                    if head == token
                        && held.get::<_, &str>(2) != meridian_changes::moves::LET_GO
                        && held.get::<_, Option<i32>>(3) == Some(group as i32)
                        && held.get::<_, i64>(4) >= closing as i64
                    {
                        return Ok(epoch);
                    }
                }
            }
            if opened == 0 {
                return Err(
                    meridian_changes::captured::made_below(tx, BOOK_HEADS, token)
                        .map_err(unavailable)?
                        .into(),
                );
            }
            Ok(epoch)
        })?;
        // Opened here: served by this writer (M2 4.2 step 5), which holds
        // the item's token where it is its own group's (2.3: a token per
        // item; DL 2026-12-20, ruling A).
        if let Some(token) = token.filter(|_| group == self.groups.mine()) {
            self.fence
                .learn(partition, token, Some(self.database_number()));
        }
        self.serve([partition]);
        Ok(opened)
    }

    /// `partition`'s head here, let go by a move that was then aborted,
    /// opened again from this database's own chain (M2 4.2, Abort): at the
    /// sequence and digest it let go at, its own entries taken again to it
    /// -- never from a copy -- named writer group `group`'s, under `token`,
    /// the record's for the item. Never brought down: a head held at a
    /// token above `token` (the other side's fence at a later generation,
    /// DL 2026-12-19, M2 batch 1219b item 1) is refused as fenced, nothing
    /// changed (3.3, lower). Answers the epoch.
    pub fn reopen_let_go(
        &self,
        partition: &str,
        group: u32,
        token: meridian_changes::token::Token,
    ) -> Result<u64> {
        let tip = self.tip(partition)?.ok_or_else(|| {
            StoreError::Unavailable(format!(
                "{partition} has no head in book database {}: nothing to reopen",
                self.database_number()
            ))
        })?;
        if !tip.let_go {
            return Err(StoreError::Unavailable(format!(
                "{partition}'s head in book database {} is not let go: nothing to reopen",
                self.database_number()
            )));
        }
        // Where a source let go, at the last entry it holds: never a copy's
        // head, behind what it was copied through (4.2 step 3).
        if tip.held != tip.head {
            return Err(StoreError::Unavailable(format!(
                "{partition}'s head in book database {} is at sequence {} and its entries reach \
                 {}: a copy's, not reopened",
                self.database_number(),
                tip.head,
                tip.held
            )));
        }
        match self.chain_of(partition, 0, &[], tip.head)? {
            Ok(digest) if digest == tip.head_digest => {}
            Ok(_) => {
                return Err(StoreError::Unavailable(format!(
                    "{partition}'s own chain in book database {} does not end at its head's \
                     digest at sequence {}: not reopened",
                    self.database_number(),
                    tip.head
                )))
            }
            Err(broken) => {
                return Err(StoreError::Unavailable(format!(
                    "{partition}'s own chain in book database {} is broken ({broken}): not \
                     reopened",
                    self.database_number()
                )))
            }
        }
        let mut conn = self.conn()?;
        let epoch = transaction::write(&mut conn, unavailable, |tx| {
            let reopened = tx
                .execute(
                    "UPDATE book_partition_head
                        SET state = 'open', writer_group = $2, epoch = $3, generation = $4
                      WHERE partition = $1 AND state = 'let-go' AND sequence = $5
                        AND coalesce(last_digest, ''::bytea) = $6
                        AND (generation, epoch) <= ($4, $3)",
                    &[
                        &partition,
                        &(group as i32),
                        &(token.epoch as i64),
                        &i32::try_from(token.generation).unwrap_or(i32::MAX),
                        &(tip.head as i64),
                        &tip.head_digest,
                    ],
                )
                .map_err(unavailable)?;
            if reopened == 1 {
                return Ok(token.epoch);
            }
            let held = tx
                .query_opt(
                    "SELECT generation, epoch FROM book_partition_head WHERE partition = $1",
                    &[&partition],
                )
                .map_err(unavailable)?
                .map(|row| meridian_changes::token::Token {
                    generation: u32::try_from(row.get::<_, i32>(0)).unwrap_or_default(),
                    epoch: row.get::<_, i64>(1) as u64,
                });
            match held {
                Some(head) if head > token => Err(meridian_changes::Fenced { mine: token, head }.into()),
                _ => Err(StoreError::Unavailable(format!(
                    "{partition}'s head in book database {} changed since it was read: not reopened",
                    self.database_number()
                ))),
            }
        })?;
        // Open again here: served by this writer (M2 4.2, Abort).
        self.serve([partition]);
        Ok(epoch)
    }

    /// `partition`'s head here fenced at generation `generation`, epoch 0,
    /// in one transaction here, where it is held below that generation (DL
    /// 2026-12-19, M2 batch 1219b item 1: a move finished or undone under a
    /// generation above the copy's, the side that opens first fences the
    /// item's head in the other database), its state and group unchanged:
    /// a commit or reopen under an older token is refused after (3.3,
    /// lower). Some(false) where it was let go; Some(true) where it was open
    /// naming writer group `named` -- opened from a change the record lost:
    /// the item is named, and the opener does not open. None where nothing
    /// was fenced: no head here, one at that generation or above, or an
    /// open head naming another group, which is not the move's.
    pub fn fence_head(&self, partition: &str, generation: u32, named: u32) -> Result<Option<bool>> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let Some(held) = tx
                .query_opt(
                    "SELECT generation, state, writer_group FROM book_partition_head
                      WHERE partition = $1 FOR UPDATE",
                    &[&partition],
                )
                .map_err(unavailable)?
            else {
                return Ok(None);
            };
            let open = held.get::<_, &str>(1) != meridian_changes::moves::LET_GO;
            let below = u32::try_from(held.get::<_, i32>(0)).unwrap_or_default() < generation;
            let the_moves = held.get::<_, Option<i32>>(2) == Some(named as i32);
            if !below || (open && !the_moves) {
                return Ok(None);
            }
            tx.execute(
                "UPDATE book_partition_head SET generation = $2, epoch = 0 WHERE partition = $1",
                &[&partition, &i32::try_from(generation).unwrap_or(i32::MAX)],
            )
            .map_err(unavailable)?;
            Ok(Some(open))
        })
    }

    /// Hold `item` unserved by this store's writer, with why, beside those
    /// held already ([`meridian_changes::Fence::hold_one`]).
    pub fn hold_one(&self, item: &str, why: String) {
        self.fence.hold_one(item, why);
    }

    /// Hold `partition` unserved here as a move holds it, from its let-go
    /// until it opens ([`meridian_changes::moves::OPENED_NOT_YET`]).
    pub fn hold_moving(&self, partition: &str) {
        self.hold_one(
            partition,
            meridian_changes::not_served(partition, meridian_changes::moves::OPENED_NOT_YET),
        );
    }

    /// `partition`'s head made here, empty, where this database holds none
    /// and an act needs it (DL 2026-12-19, the absent-head consensus: a
    /// serve finding no head row at its own database makes it there): one
    /// of the book's partitions this writer's group owns, at sequence 0,
    /// named its group, under this writer's token for it, made only at or
    /// above the greatest generation of this database's heads, compared in
    /// the statement that makes it (M2 3.3; N1). Nothing is read from
    /// another database. Made below, refused as fenced, nothing made; a
    /// partition the book does not have or another group's, refused as
    /// the book having none.
    fn make_absent_head(&self, tx: &mut postgres::Transaction<'_>, partition: &str) -> Result<()> {
        let named =
            (0..self.partition_count()).any(|n| crate::store::partition_named(n) == partition);
        if !named || !self.groups.owns(partition) {
            return Err(StoreError::Unavailable(format!(
                "the book has no partition {partition}"
            )));
        }
        let token = self.fence.token_of(partition);
        let made = tx
            .execute(
                &format!(
                    "INSERT INTO book_partition_head (partition, sequence, epoch, origin,
                                                      writer_group, generation)
                     SELECT $1::text, 0, $2::bigint, $3::text, $4::integer, $5::integer
                      WHERE $5::integer >= {}
                     ON CONFLICT (partition) DO NOTHING",
                    meridian_changes::captured::greatest_generation_of(BOOK_HEADS)
                ),
                &[
                    &partition,
                    &(token.epoch as i64),
                    &meridian_changes::origin(),
                    &(self.groups.mine() as i32),
                    &i32::try_from(token.generation).unwrap_or(i32::MAX),
                ],
            )
            .map_err(unavailable)?;
        if made == 0
            && tx
                .query_opt(
                    "SELECT 1 FROM book_partition_head WHERE partition = $1",
                    &[&partition],
                )
                .map_err(unavailable)?
                .is_none()
        {
            return Err(
                meridian_changes::captured::made_below(tx, BOOK_HEADS, token)
                    .map_err(unavailable)?
                    .into(),
            );
        }
        tracing::info!(
            partition,
            generation = token.generation,
            epoch = token.epoch,
            "an act found no head of its partition at its own database: made there, empty"
        );
        Ok(())
    }

    /// The partitions whose head this database holds let go by a move (M2
    /// 3.3), read at once.
    pub fn let_go_heads(&self) -> Result<std::collections::BTreeSet<String>> {
        Ok(self
            .conn()?
            .query(
                "SELECT partition FROM book_partition_head WHERE state = 'let-go'",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }

    /// What this database projected of the accounts `partition` places let
    /// go, their entries kept: the partition moved to another database,
    /// which holds them whole (as [`Self::forget_moved_out`] for an
    /// account). Says how many accounts.
    pub fn forget_partition(&self, partition: &str) -> Result<usize> {
        let accounts = self.accounts_in(partition)?;
        for account in &accounts {
            self.forget_moved_out(account)?;
        }
        Ok(accounts.len())
    }
}

impl PostgresStore {
    /// Whether writer group `group` has an epoch of its own in this
    /// database (step 3d): its writer has taken over here (or adopted the
    /// epoch its partitions shared), so a partition moved to it is written
    /// under an epoch a takeover recorded. Group 0's is the control
    /// partition's, always there.
    pub fn group_ready(&self, group: u32) -> Result<bool> {
        Ok(own_epoch(&mut *self.conn()?, group)?.is_some())
    }

    /// `partition`'s `writer_group` read from this database's head row into
    /// the member's view (step 3d; ruled 2026-11-14); nothing where this
    /// database holds no head of it. Says whether a head was read.
    pub fn read_owner(&self, partition: &str) -> Result<bool> {
        if !self.groups.several() {
            return Ok(false);
        }
        // Where the record is wired, its row names the owner (M2 2.3, A11):
        // no database's head is read, so one that does not answer holds up
        // no act it plays no part in (T9). A record that does not answer
        // refuses, naming the control database, and one holding no row of
        // it leaves the view as it is: never a head read instead (DL
        // 2026-12-20, rows part 5 item 4, Q4).
        if let Some(named) = self.owner_in_record(partition)? {
            if let Some(group) = named {
                self.groups.assign(partition, Some(group));
            }
            return Ok(named.is_some());
        }
        // Where the book has several databases, the head furthest on names
        // it, as [`Self::read_owners_from`] reads every partition: a raised
        // count's new database holds an empty head of each (CI 43626539705).
        let linked: Vec<Arc<PostgresStore>> = self
            .databases
            .get()
            .map(|stores| stores.iter().filter_map(std::sync::Weak::upgrade).collect())
            .unwrap_or_default();
        // Furthest on, a written head before one a move let go at the same
        // sequence (the review's C3).
        let mut furthest: Option<((i64, bool), Option<u32>)> = None;
        let mut read = |store: &PostgresStore| -> Result<()> {
            if let Some(row) = store
                .conn()?
                .query_opt(
                    "SELECT writer_group, sequence, state = 'open' FROM book_partition_head
                      WHERE partition = $1",
                    &[&partition],
                )
                .map_err(unavailable)?
            {
                let named = row.get::<_, Option<i32>>(0).map(|group| group as u32);
                let at = (row.get::<_, i64>(1), row.get::<_, bool>(2));
                if furthest.is_none_or(|(held, _)| held < at) {
                    furthest = Some((at, named));
                }
            }
            Ok(())
        };
        if linked.len() > 1 {
            for store in &linked {
                read(store)?;
            }
        } else {
            read(self)?;
        }
        let read = furthest.is_some();
        if let Some((_, named)) = furthest {
            self.groups.assign(partition, named);
        }
        Ok(read)
    }

    /// Every partition's `writer_group` this database names, read into the
    /// member's view (step 3d): at start and on the sweep. Says how many
    /// were named.
    pub fn read_owners(&self) -> Result<usize> {
        if !self.groups.several() {
            return Ok(0);
        }
        let rows = self
            .conn()?
            .query(
                "SELECT partition, writer_group FROM book_partition_head
                  WHERE writer_group IS NOT NULL",
                &[],
            )
            .map_err(unavailable)?;
        for row in &rows {
            let group: i32 = row.get(1);
            self.groups
                .assign(row.get::<_, &str>(0), Some(group as u32));
        }
        Ok(rows.len())
    }

    /// Each partition's writer group as its furthest head names it, over
    /// every database of the book, read into each store's view (step 3d;
    /// CI 43626539705). A database brought by a raised `bor.databases`
    /// holds a head of every partition at 0, named by its rendezvous owner
    /// when pinned; read one database after another, the last named won,
    /// and a partition moved by hand in the first read as its rendezvous
    /// owner's again: that group wrote it from an empty head (P0 to group
    /// 1, "writer group 1 owns P0 already", and P0's entries numbered
    /// twice). The head furthest on is where the partition is written; on
    /// a tie, the first database's. Says how many were named.
    pub fn read_owners_from(stores: &[Arc<PostgresStore>]) -> Result<usize> {
        if !stores.first().is_some_and(|store| store.groups.several()) {
            return Ok(0);
        }
        // Furthest on, a written head before one a move let go at the same
        // sequence: never two groups at once (the review's C3).
        let mut furthest: std::collections::BTreeMap<String, ((i64, bool), u32)> =
            std::collections::BTreeMap::new();
        // INTERIM(v33): with several databases, one that is not its member's home and does not answer stops every member's naming of owners, here and at the pin before it, so nobody takes over and the other databases' items are not served until it answers; the store's Lease passes about every 7 s where the reach fails at once, and each member's log alone says which database; left out, a partition furthest on there would be named by an older head and its entries numbered twice; ended by the build that names a silent database's owners from the ownership record, its proposal owed with M2 4.1.1(d)'s (the CTO, 2026-12-24, on the take-over's second review, finding 4)
        for store in stores {
            for row in store
                .conn()?
                .query(
                    "SELECT partition, writer_group, sequence, state = 'open' FROM book_partition_head
                      WHERE writer_group IS NOT NULL",
                    &[],
                )
                .map_err(unavailable)?
            {
                let (partition, group, at): (String, i32, (i64, bool)) =
                    (row.get(0), row.get(1), (row.get(2), row.get(3)));
                match furthest.get(&partition) {
                    Some((held, _)) if *held >= at => {}
                    _ => {
                        furthest.insert(partition, (at, group as u32));
                    }
                }
            }
        }
        for store in stores {
            for (partition, (_, group)) in &furthest {
                store.groups.assign(partition, Some(*group));
            }
        }
        Ok(furthest.len())
    }

    /// Each partition whose `writer_group` is NULL given its rendezvous
    /// owner at the store's count (step 3d; ruled 2026-11-14): what the
    /// control partition's group does at its start, so a later change of
    /// the count moves nothing until a move moves it. Says how many.
    pub fn pin_owners(&self) -> Result<u64> {
        let mut conn = self.conn()?;
        let unnamed: Vec<String> = conn
            .query(
                "SELECT partition FROM book_partition_head
                  WHERE writer_group IS NULL AND partition <> $1",
                &[&CONTROL_PARTITION],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        let mut pinned = 0;
        for partition in unnamed {
            let group = meridian_changes::groups::owner(&partition, self.groups.count()) as i32;
            pinned += conn
                .execute(
                    "UPDATE book_partition_head SET writer_group = $2
                      WHERE partition = $1 AND writer_group IS NULL",
                    &[&partition, &group],
                )
                .map_err(unavailable)?;
        }
        self.read_owners()?;
        Ok(pinned)
    }

    /// Every database's store, this one's among them: where an account
    /// placed in another database is found.
    pub fn link_databases(&self, stores: &[Arc<PostgresStore>]) {
        let _ = self
            .databases
            .set(stores.iter().map(Arc::downgrade).collect());
    }

    /// Hold `items` unserved by this store's writer, each with why
    /// ([`meridian_changes::Fence::hold_unserved`]).
    pub fn hold_unserved(&self, items: std::collections::BTreeMap<String, String>) {
        self.fence.hold_unserved(items);
    }

    /// Serve `items` from here ([`meridian_changes::Fence::serve`]).
    pub fn serve<'a>(&self, items: impl IntoIterator<Item = &'a str>) {
        self.fence.serve(items);
    }

    /// Whether this store's writer serves `item`
    /// ([`meridian_changes::Fence::serves`]): asked before a commit touches
    /// the database, so an item whose database is silent is refused by
    /// name without waiting on it.
    pub fn serves(&self, item: &str) -> std::result::Result<(), String> {
        self.fence.serves(item)
    }

    /// The database the record named for `item` in the take adopted here
    /// ([`meridian_changes::Fence::placed_in`]).
    pub fn placed_in(&self, item: &str) -> Option<u32> {
        self.fence.placed_in(item)
    }

    /// This store's database among the book's: its place in the list it
    /// was linked with ([`Self::link_databases`]), 0 where it was linked
    /// with none (one database).
    pub fn database_number(&self) -> u32 {
        self.databases
            .get()
            .and_then(|linked| {
                linked
                    .iter()
                    .position(|store| std::ptr::eq(store.as_ptr(), self))
            })
            .map_or(0, |d| d as u32)
    }

    /// Where `account_id` is placed as this store's database records it,
    /// never as last found: none where it holds no row of the account.
    pub fn account_row(&self, account_id: &str) -> Result<Option<String>> {
        Ok(self
            .conn()?
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0)))
    }

    /// The accounts this database places in a partition not among
    /// `partitions`, each with that partition: moved toward another
    /// database and not yet let go here (step 3d; m9).
    pub fn accounts_placed_outside(&self, partitions: &[String]) -> Result<Vec<(String, String)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT account_id, partition FROM book_account
                  WHERE NOT (partition = ANY($1)) ORDER BY account_id",
                &[&partitions],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect())
    }

    /// Those of `accounts` this database holds a row of.
    pub fn accounts_held(&self, accounts: &[String]) -> Result<Vec<String>> {
        Ok(self
            .conn()?
            .query(
                "SELECT account_id FROM book_account WHERE account_id = ANY($1)",
                &[&accounts],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }

    /// `account_id`'s entries of `partitions` alone, by sequence, each
    /// verified (step 3d; section 6.4): the entries this database writes,
    /// never the copies a move brought it of another database's.
    pub fn journal_written_in(
        &self,
        account_id: &str,
        partitions: &[String],
    ) -> Result<Vec<Entry>> {
        fn read(
            client: &mut impl GenericClient,
            account_id: &str,
            partitions: &[String],
        ) -> Result<Vec<Entry>> {
            client
                .query(
                    &format!(
                        "SELECT {ENTRY_COLUMNS} FROM book_entry
                          WHERE account_id = $1 AND partition = ANY($2)
                          ORDER BY first_sequence"
                    ),
                    &[&account_id, &partitions],
                )
                .map_err(unavailable)?
                .iter()
                .map(verified_entry)
                .collect()
        }
        if stamping() {
            // A read replica's: one snapshot, its heads beside (stage C2).
            return self.reading(|tx| read(tx, account_id, partitions));
        }
        read(&mut *self.conn()?, account_id, partitions)
    }

    /// An account's move warmed into this database from `from`'s (step 3d;
    /// section 6.8): its entries copied here by their own keys, so a copy
    /// made again adds only what is new, then compared with the source as
    /// one snapshot of it read them. Only its entries: its row and its
    /// projections come with its open, so the account is in one database
    /// until then. An entry already here is kept as it is, never replaced,
    /// so a copy that changed here differs.
    pub fn warm_account_from(
        &self,
        from: &PostgresStore,
        account_id: &str,
    ) -> Result<crate::store::Warmed> {
        use std::io::{Read, Write};
        let quoted = format!("'{}'", account_id.replace('\'', "''"));
        let mut source = from.conn()?;
        let (theirs, last_entry, rows) = transaction::read(&mut source, unavailable, |snapshot| {
            let theirs: Vec<(String, Vec<u8>)> = snapshot
                .query(
                    "SELECT entry_id, digest FROM book_entry WHERE account_id = $1
                  ORDER BY partition, first_sequence",
                    &[&account_id],
                )
                .map_err(unavailable)?
                .iter()
                .map(|row| {
                    (
                        row.get(0),
                        row.get::<_, Option<Vec<u8>>>(1).unwrap_or_default(),
                    )
                })
                .collect();
            let last_entry: String = snapshot
                .query_opt(
                    "SELECT e.entry_id FROM book_entry e
                   JOIN book_account a ON a.account_id = e.account_id AND a.partition = e.partition
                  WHERE e.account_id = $1
                  ORDER BY e.first_sequence DESC LIMIT 1",
                    &[&account_id],
                )
                .map_err(unavailable)?
                .map(|row| row.get(0))
                .unwrap_or_default();
            let mut rows = Vec::new();
            snapshot
            .copy_out(&format!(
                "COPY (SELECT * FROM book_entry WHERE account_id = {quoted}) TO STDOUT (FORMAT binary)"
            ))
            .map_err(unavailable)?
            .read_to_end(&mut rows)
            .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            Ok((theirs, last_entry, rows))
        })?;
        let mut conn = self.conn()?;
        let ours = transaction::write(&mut conn, unavailable, |tx| {
            tx.batch_execute(
                "CREATE TEMP TABLE IF NOT EXISTS warming_book_entry (LIKE book_entry) ON COMMIT DROP",
            )
            .map_err(unavailable)?;
            let mut writer = tx
                .copy_in("COPY warming_book_entry FROM STDIN (FORMAT binary)")
                .map_err(unavailable)?;
            writer
                .write_all(&rows)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            writer.finish().map_err(unavailable)?;
            tx.execute(
                "INSERT INTO book_entry SELECT * FROM warming_book_entry ON CONFLICT DO NOTHING",
                &[],
            )
            .map_err(unavailable)?;
            // The copy's digest of each entry, taken again of what it holds.
            let ours: Vec<(String, Vec<u8>)> = tx
                .query(
                    &format!(
                        "SELECT {ENTRY_COLUMNS} FROM book_entry WHERE account_id = $1
                          ORDER BY partition, first_sequence"
                    ),
                    &[&account_id],
                )
                .map_err(unavailable)?
                .iter()
                .map(|row| {
                    let (canonical, previous, digest) = stored_of(row);
                    let taken = if digest.is_empty() {
                        digest
                    } else {
                        meridian_changes::integrity::chained(&previous, &canonical)
                    };
                    (row.get(0), taken)
                })
                .collect();
            Ok(ours)
        })?;
        let fold = |entries: &[(String, Vec<u8>)]| {
            entries.iter().fold(Vec::new(), |sum, (id, digest)| {
                let mut named = id.as_bytes().to_vec();
                named.push(0x1f);
                named.extend_from_slice(digest);
                meridian_changes::integrity::chained(&sum, &named)
            })
        };
        let differs_at = (0..theirs.len().max(ours.len()))
            .find(|n| theirs.get(*n) != ours.get(*n))
            .and_then(|n| theirs.get(n).or(ours.get(n)))
            .map(|(id, _)| id.clone());
        Ok(crate::store::Warmed {
            last_entry,
            source: fold(&theirs),
            copy: fold(&ours),
            differs_at,
        })
    }

    /// Everything `from`'s database holds of `account_id` copied into this
    /// one, in one transaction (step 3d; section 6.4, "a move between
    /// databases copies the data"): its row, its entries, its snapshots and
    /// every projection of it, each table's rows by their own keys, so a
    /// copy made again adds nothing. Its row takes `from`'s placement. Says
    /// how many rows were added.
    pub fn copy_account_from(&self, from: &PostgresStore, account_id: &str) -> Result<u64> {
        use std::io::{Read, Write};
        let quoted = format!("'{}'", account_id.replace('\'', "''"));
        let mut source = from.conn()?;
        let mut conn = self.conn()?;
        let added = transaction::write(&mut conn, unavailable, |tx| {
            let mut added = 0;
            for table in ACCOUNT_TABLES {
                let mut rows = Vec::new();
                source
                    .copy_out(&format!(
                        "COPY (SELECT * FROM {table} WHERE account_id = {quoted}) TO STDOUT (FORMAT binary)"
                    ))
                    .map_err(unavailable)?
                    .read_to_end(&mut rows)
                    .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
                tx.batch_execute(&format!(
                    "CREATE TEMP TABLE IF NOT EXISTS moving_{table} (LIKE {table}) ON COMMIT DROP"
                ))
                .map_err(unavailable)?;
                let mut writer = tx
                    .copy_in(&format!("COPY moving_{table} FROM STDIN (FORMAT binary)"))
                    .map_err(unavailable)?;
                writer
                    .write_all(&rows)
                    .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
                writer.finish().map_err(unavailable)?;
                let on_conflict = if *table == "book_account" {
                    "ON CONFLICT (account_id) DO UPDATE SET partition = EXCLUDED.partition"
                } else {
                    "ON CONFLICT DO NOTHING"
                };
                added += tx
                    .execute(
                        &format!("INSERT INTO {table} SELECT * FROM moving_{table} {on_conflict}"),
                        &[],
                    )
                    .map_err(unavailable)?;
            }
            Ok(added)
        })?;
        if let Some(partition) = from.account_row(account_id)? {
            self.place(account_id, &partition);
        }
        Ok(added)
    }

    /// What this database projected of `account_id` let go, its entries
    /// kept (step 3d; section 6.4): the account moved to another database,
    /// which holds it whole. Its row goes too, so no read of every account
    /// here finds it; an act sent here finds its close and goes on there.
    /// Says how many rows went.
    pub fn forget_moved_out(&self, account_id: &str) -> Result<u64> {
        let mut conn = self.conn()?;
        let gone = transaction::write(&mut conn, unavailable, |tx| {
            let mut gone = 0;
            for table in ACCOUNT_TABLES
                .iter()
                .filter(|table| **table != "book_entry")
            {
                gone += tx
                    .execute(
                        &format!("DELETE FROM {table} WHERE account_id = $1"),
                        &[&account_id],
                    )
                    .map_err(unavailable)?;
            }
            Ok(gone)
        })?;
        self.placed
            .lock()
            .expect("placements poisoned")
            .remove(account_id);
        Ok(gone)
    }

    /// Where `account_id` is placed, as this store last found it or as its
    /// own database holds it; none where it is placed in neither.
    pub fn placement_held(&self, account_id: &str) -> Option<String> {
        if let Some(partition) = self
            .placed
            .lock()
            .expect("placements poisoned")
            .get(account_id)
        {
            return Some(partition.clone());
        }
        let found: Option<String> = self
            .conn()
            .ok()?
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .ok()?
            .map(|row| row.get(0));
        if let Some(partition) = &found {
            self.place(account_id, partition);
        }
        found
    }

    /// Where `account_id` was found in another database: this store routes
    /// it there, never placing it again.
    pub fn learn_placement(&self, account_id: &str, partition: &str) {
        self.place(account_id, partition);
    }

    /// [`Self::learn_placement`], `partition` the record's word for
    /// `account_id`, read on this member's miss (M2 4.5).
    pub fn learn_recorded(&self, account_id: &str, partition: &str) {
        self.place(account_id, partition);
        self.record_named
            .lock()
            .expect("placements poisoned")
            .insert(account_id.to_string(), partition.to_string());
    }

    /// Whether this member's view holds `account_id` in `partition` by the
    /// record's word ([`Self::learn_recorded`]), in any of its databases'
    /// stores.
    fn named_by_record(&self, account_id: &str, partition: &str) -> bool {
        let named = |store: &PostgresStore| {
            store
                .record_named
                .lock()
                .expect("placements poisoned")
                .get(account_id)
                .is_some_and(|named| named == partition)
        };
        named(self) || self.other_databases().iter().any(|other| named(other))
    }

    /// The takeovers and findings database `d`'s store keeps beside its
    /// journal and this store's `~control` has not journalled, and its
    /// partitions whose writer group this one's last assignment did not
    /// name: owed to database 0's `~control`, each keyed with its database.
    pub fn control_records_owed_of(
        &self,
        other: &PostgresStore,
        d: u32,
    ) -> Result<Vec<crate::control::Owed>> {
        let journalled = self.journalled_keys()?;
        let theirs = other.control_records_owed_in(d)?;
        Ok(theirs
            .into_iter()
            .filter(|owed| !journalled.contains(&owed.key))
            .collect())
    }
}

impl PostgresStore {
    /// Whether `partition`, this group's, is to be written in another of
    /// the book's databases than this one, whose head stands at `here`
    /// (step 3d; ruled 2026-11-14: each partition is written where its head
    /// is). In the group's home database: another holds it further on under
    /// this group -- not moved home yet -- asked until none does, then never
    /// again. In any other: the home database's head is at or past this
    /// one's -- moved home, its switch having raised the home head to the
    /// close before the source let go -- so a write routed here before the
    /// move goes home, never committed in both (the same-group fence).
    fn headed_elsewhere(&self, partition: &str, here: u64) -> std::result::Result<bool, Unbatched> {
        let Some(linked) = self.databases.get() else {
            return Ok(false);
        };
        if linked.len() < 2 {
            return Ok(false);
        }
        // An item the record names: written in the database it names, no
        // other database's head read (A11; rows part 4a).
        if let Some(named) = self.fence.placed_in(partition) {
            return Ok(named != self.database_number());
        }
        let stores: Vec<Arc<PostgresStore>> =
            linked.iter().filter_map(std::sync::Weak::upgrade).collect();
        let (mine, count) = (self.groups.mine(), linked.len() as u32);
        let names_mine = |tip: &Tip| {
            tip.writer_group
                .filter(|group| *group < self.groups.count())
                .unwrap_or_else(|| meridian_changes::groups::owner(partition, self.groups.count()))
                == mine
        };
        let Some(home) = stores.get(meridian_changes::databases::of_group(mine, count) as usize)
        else {
            return Ok(false);
        };
        if std::ptr::eq(home.as_ref(), self) {
            if self
                .home_settled
                .lock()
                .expect("settled poisoned")
                .contains(partition)
            {
                return Ok(false);
            }
            for other in stores
                .iter()
                .filter(|other| !std::ptr::eq(other.as_ref(), self))
            {
                // A head a move let go is never where it is written.
                let Some(tip) = other
                    .tip(partition)
                    .map_err(Unbatched::Whole)?
                    .filter(|tip| !tip.let_go)
                else {
                    continue;
                };
                if tip.head > here && names_mine(&tip) {
                    return Ok(true);
                }
                // Another group's head as far on or further, written: never
                // both (the review's C3) -- the write goes to it.
                if tip.head >= here && tip.head > 0 && !names_mine(&tip) {
                    if let Some(group) = tip.writer_group.filter(|g| *g < self.groups.count()) {
                        return Err(Unbatched::Whole(StoreError::NotOwned {
                            partition: partition.to_string(),
                            group,
                        }));
                    }
                }
            }
            self.home_settled
                .lock()
                .expect("settled poisoned")
                .insert(partition.to_string());
            return Ok(false);
        }
        let home_head = home
            .tip(partition)
            .map_err(Unbatched::Whole)?
            .filter(|tip| !tip.let_go && names_mine(tip))
            .map(|tip| tip.head);
        Ok(home_head.is_some_and(|head| head >= here))
    }

    /// This member seen in the book's members (step 3d; ruled 2026-11-15):
    /// its row in this database, the book's database 0, made or brought up
    /// to date.
    pub fn member_seen(
        &self,
        member: &str,
        revision: &str,
        started_at_ns: i64,
        now_ns: i64,
    ) -> Result<()> {
        meridian_changes::members::BOOK
            .seen(&mut *self.conn()?, member, revision, started_at_ns, now_ns)
            .map_err(unavailable)
    }

    /// This member seen, with what it serves as, in one statement (step
    /// 3d, stage T; approved 2026-11-15; the review's finding 9): its
    /// writer group, and its mode once it serves.
    pub fn member_says(
        &self,
        member: &str,
        revision: &str,
        started_at_ns: i64,
        now_ns: i64,
        writer_group: u32,
        mode: &str,
    ) -> Result<()> {
        meridian_changes::members::BOOK
            .says(
                &mut *self.conn()?,
                member,
                revision,
                started_at_ns,
                now_ns,
                writer_group,
                mode,
            )
            .map_err(unavailable)
    }

    /// Every other member's row, as each last said it: what a writer told
    /// to stop watches ([`meridian_changes::members::Watch`]).
    pub fn members_but(&self, member: &str) -> Result<Vec<meridian_changes::members::Said>> {
        meridian_changes::members::BOOK
            .others(&mut *self.conn()?, member)
            .map_err(unavailable)
    }

    /// Commit nothing more through this store (step 3d, stage T's review,
    /// finding 3): every commit from here is refused as a fenced one is.
    /// What the book's writer does, told to stop, where no lease fences
    /// its group and it serves on beside its replacement
    /// ([`meridian_changes::Fence::stop`]).
    pub fn stop_committing(&self) {
        self.fence.stop();
    }

    /// The members seen within `within_ns` of `now_ns` running another
    /// revision than `revision`: none once the book's rollout is complete.
    pub fn members_behind(
        &self,
        revision: &str,
        now_ns: i64,
        within_ns: i64,
    ) -> Result<Vec<meridian_changes::members::Behind>> {
        meridian_changes::members::BOOK
            .behind(&mut *self.conn()?, revision, now_ns, within_ns)
            .map_err(unavailable)
    }

    /// Each partition's last move journalled on this store's `~control`
    /// that was by hand (step 3d; section 6.8): the group the admin moved it
    /// to. A partition whose last move was by a changed count is not named.
    pub fn moved_by_hand(&self) -> Result<std::collections::BTreeMap<String, u32>> {
        let mut out = std::collections::BTreeMap::new();
        for row in self
            .conn()?
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry
                      WHERE account_id = $1 AND idempotency_key LIKE 'control-record:partition-moved:%'
                        AND sender IN ('book', '')
                      ORDER BY first_sequence"
                ),
                &[&crate::store::CONTROL_ACCOUNT],
            )
            .map_err(unavailable)?
        {
            let Some((_, body)) = entry_of(&row)?.body.record else {
                continue;
            };
            let Ok(moved) = meridian_domain::v1::PartitionMoved::decode(&body[..]) else {
                continue;
            };
            // A move to its own group's database places it nowhere new.
            if moved.from_group == moved.to_group {
                continue;
            }
            if moved.by_hand {
                out.insert(moved.partition, moved.to_group);
            } else {
                out.remove(&moved.partition);
            }
        }
        Ok(out)
    }

    /// The keys of the records this store's `~control` has journalled.
    fn journalled_keys(&self) -> Result<std::collections::BTreeSet<String>> {
        Ok(self
            .conn()?
            .query(
                "SELECT idempotency_key FROM book_entry
                  WHERE account_id = $1 AND idempotency_key LIKE 'control-record:%'
                    AND sender IN ('book', '')",
                &[&crate::store::CONTROL_ACCOUNT],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }

    /// Each takeover and finding this store's database keeps beside its
    /// journal, as a record owed to `~control`: keyed by its epoch or row,
    /// and for a database `d` past the first by `<d>/` before it, as two
    /// databases number their epochs and findings apart (step 3d).
    fn control_records_owed_in(&self, d: u32) -> Result<Vec<crate::control::Owed>> {
        use meridian_changes::records;
        let place = |id: i64| {
            if d == 0 {
                id.to_string()
            } else {
                format!("{d}/{id}")
            }
        };
        let mut conn = self.conn()?;
        let mut owed = Vec::new();
        // Each takeover, by its epoch, as it was kept in its own fencing.
        for row in conn
            .query(
                "SELECT epoch, member, partitions, why, at_ns, generation,
                        generation = min(generation) OVER (PARTITION BY epoch)
                   FROM book_writer_took_over
                  ORDER BY generation, epoch",
                &[],
            )
            .map_err(unavailable)?
        {
            let epoch: i64 = row.get(0);
            let by = meridian_changes::TookOver {
                member: row.get(1),
                previous: String::new(),
                why: row.get(3),
                at_ns: row.get(4),
                token: None,
                items: Vec::new(),
            };
            let record = records::took_over("bor", &by, row.get(2), epoch as u64);
            owed.push(crate::control::Owed {
                // Keyed by its token, as the table is (0019): an epoch
                // minted again at a later generation is another takeover
                // and another record (R4; M2 2.4; decisions/031). The
                // first takeover at an epoch keeps the key it was sent
                // under before the table held generations -- the migrate's
                // stamp moves its row from 0 to the record's generation,
                // and it is not sent again under another key.
                key: if row.get::<_, bool>(6) {
                    format!("control-record:took-over:{}", place(epoch))
                } else {
                    format!(
                        "control-record:took-over:{}:{}",
                        row.get::<_, i32>(5),
                        place(epoch)
                    )
                },
                kind: records::TOOK_OVER,
                body: record.encode_to_vec(),
                reason: format!("the book's writer took over: {}", by.why),
            });
        }
        // Each account's move, by its open (step 3d): its record in control.
        for row in conn
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry WHERE kind = $1
                      ORDER BY partition, first_sequence"
                ),
                &[&crate::journal::ACCOUNT_MOVED],
            )
            .map_err(unavailable)?
        {
            let entry = entry_of(&row)?;
            if !crate::journal::opens(&entry) {
                continue;
            }
            let Some(moved) = crate::journal::moved_of(&entry) else {
                continue;
            };
            owed.push(crate::control::Owed {
                key: crate::moves::control_key(&moved),
                kind: crate::journal::ACCOUNT_MOVED,
                body: moved.encode_to_vec(),
                reason: format!(
                    "account {} moved from {} to {}: {}",
                    moved.account_id, moved.from_partition, moved.to_partition, moved.reason
                ),
            });
        }
        // Each record a member of a group past the first kept for it (step
        // 3d; `book_control_owed`), by its own key, in the order kept.
        for row in conn
            .query(
                "SELECT key, kind, body, reason FROM book_control_owed ORDER BY kept_at_ns, key",
                &[],
            )
            .map_err(unavailable)?
        {
            let kind: String = row.get(1);
            let Some(kind) = crate::control::owed_kind(&kind) else {
                tracing::warn!(
                    kind,
                    "a record owed to control is of no kind the book journals"
                );
                continue;
            };
            owed.push(crate::control::Owed {
                key: row.get(0),
                kind,
                body: row.get(2),
                reason: row.get(3),
            });
        }
        // Each finding, by its row, as the scrub kept it.
        for row in conn
            .query(
                "SELECT id, partition, sequence, committed_at_ns, what, found_at_ns
                   FROM book_integrity_finding ORDER BY id",
                &[],
            )
            .map_err(unavailable)?
        {
            let id: i64 = row.get(0);
            let found = meridian_changes::integrity::Finding {
                partition: row.get(1),
                sequence: row.get::<_, i64>(2) as u64,
                committed_at_ns: row.get(3),
                what: row.get(4),
            };
            let record = records::finding(
                "bor",
                crate::conservation::check_of(&found.what),
                &found,
                row.get(5),
            );
            owed.push(crate::control::Owed {
                key: format!("control-record:finding:{}", place(id)),
                kind: records::FINDING,
                body: record.encode_to_vec(),
                reason: format!("an integrity finding: {}", found.what),
            });
        }
        Ok(owed)
    }
}
