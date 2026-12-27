//! The lake in Postgres, behind the same trait the in-memory store answers.
//!
//! Synchronous, as every store here is: the bus runs request handlers on a
//! blocking pool already.
//!
//! # One writer per partition
//!
//! A batch takes its dataset's partition head with `FOR UPDATE`, decides
//! each row against what the partition holds, and moves the head in the
//! same transaction: a rollback takes its numbers back with it, so there are
//! no holes, and two lakes running at once during a rolling update still
//! number one partition one batch at a time.

use std::collections::BTreeMap;

use postgres::{GenericClient, IsolationLevel, Transaction};
use prost::Message;

use meridian_changes::answering::{Answers, NoSession, Session as Connection, Sessions};
use meridian_changes::assignment::Assigned;
use meridian_changes::timeline::IDENTITY;
use meridian_changes::transaction;
use meridian_domain::date::Date;
use meridian_domain::v1::{
    EntitlementsChangedEvent, InstrumentType, ObservationsWantedEvent, SourcePriority,
};

mod answering;
mod counted;
mod heads;
mod listed;
mod look;
mod moves;
mod owning;
pub(crate) use owning::Routed;
mod pinned;
mod placing;
pub(crate) use placing::whereabouts_unread;
mod seed;
pub(crate) mod split;
pub(crate) use heads::at_look;
pub use moves::{Head, RangeTip, Standing, SwitchTimes, Switched, Switching};
pub use seed::SeedHeld;

use self::placing::Away;
use crate::memory::{as_of, number, number_parts, served_of};
use crate::migrations;
use crate::row::{DataType, Observation};
use crate::store::{
    as_assessed, as_flagged, closed_reason, listed_of, Assessment, ClosedDayAmendment, Listed,
    Query, Recorded, Removal, Result, Served, Stale, Store, StoreError, WantChange, WantChangeKind,
    When, WriteAheadBatch, WriteAheadPosition,
};
use crate::store::{shard_at, ShardFenced, ShardStamp};

thread_local! {
    /// Whether a read on this thread is to say the heads of its own snapshot
    /// (contract v30, stage C; the resilience spec's section 5): a record
    /// read on a read replica, stamped from the snapshot it answered from.
    static STAMPING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The heads its snapshots read, the lowest of each where it took more
    /// than one.
    static SNAPSHOT_HEADS: std::cell::RefCell<Option<BTreeMap<String, u64>>> =
        const { std::cell::RefCell::new(None) };
    /// The rows of the partitions the reads on this thread chose what they
    /// answer by, where one asked ([`standing_during`]).
    static STANDING: std::cell::RefCell<Option<Vec<Standing>>> =
        const { std::cell::RefCell::new(None) };
}

/// `read`, with each of its datasets' rows in `lake_partition` as its reads
/// on this thread found them, and whether each answered the range: from
/// the look each read chose what it answers by, in its own transaction, so
/// the snapshot its rows came from (step 3d; the review of 2026-11-23 of
/// the lake's routing, findings 3, 5 and 6). The heads read in the
/// answer's own snapshot (M2 section 5 rule 3): what a read routed by the
/// ownership record is held to. For a lake over several databases
/// ([`crate::spread::Spread`]), which holds what its databases answered
/// together; with one, nothing is noted. A read made inside another's
/// notes its own.
pub(crate) fn standing_during<T>(read: impl FnOnce() -> T) -> (T, Vec<Standing>) {
    let outer = STANDING.with(|noted| noted.borrow_mut().replace(Vec::new()));
    let answer = read();
    let noted = STANDING.with(|noted| std::mem::replace(&mut *noted.borrow_mut(), outer));
    (answer, noted.unwrap_or_default())
}

/// `rows` kept for the asker of [`standing_during`], where one asked.
fn noted(rows: Vec<Standing>) {
    STANDING.with(|noted| {
        if let Some(noted) = noted.borrow_mut().as_mut() {
            noted.extend(rows);
        }
    });
}

/// The next reads on this thread say the heads of the snapshot each answers
/// from ([`snapshot_heads`]): a read replica's record read (contract v30,
/// stage C; the resilience spec's section 5). Its watermark is then exact,
/// with no write position mapped: the head rows replicate with the rows.
pub fn stamp_from_snapshot() {
    STAMPING.with(|stamping| stamping.set(true));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take());
}

/// The heads the reads since [`stamp_from_snapshot`] answered from, each the
/// lowest any of them read; none where none read any. Stops the stamping.
pub fn snapshot_heads() -> Option<BTreeMap<String, u64>> {
    STAMPING.with(|stamping| stamping.set(false));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take())
}

/// A read's own transaction on `conn`: one snapshot, nothing written.
fn read_only(conn: &mut Connection) -> Result<Transaction<'_>> {
    conn.build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .map_err(unavailable)
}

/// In a read's repeatable-read transaction, where its thread asked: the
/// head row of each of `datasets` from the same snapshot the read answers
/// from, kept for [`snapshot_heads`].
fn note_snapshot(tx: &mut Transaction<'_>, datasets: &[String]) -> Result<()> {
    if !STAMPING.with(std::cell::Cell::get) {
        return Ok(());
    }
    // Every range of the datasets (step 3d), each its own head.
    let partitions = partitions_of(tx, datasets)?;
    let rows = tx
        .query(
            "SELECT dataset, head FROM lake_partition WHERE dataset = ANY($1)",
            &[&partitions],
        )
        .map_err(unavailable)?;
    SNAPSHOT_HEADS.with(|heads| {
        let mut heads = heads.borrow_mut();
        let heads = heads.get_or_insert_with(BTreeMap::new);
        for row in rows {
            let dataset: String = row.get(0);
            let head = row.get::<_, i64>(1) as u64;
            let at = heads.entry(dataset).or_insert(head);
            *at = (*at).min(head);
        }
    });
    Ok(())
}

/// Names the schema lock: distinct from every other store's. `migrate`
/// holds it, its backfills included, so whatever else takes it waits for a
/// migrate under way to finish and keeps the next from starting.
pub const SCHEMA_LOCK: i64 = 0x6c61_6b65_0000_0001_u64 as i64;

pub struct PostgresStore {
    pool: Sessions,
    not_connected: meridian_changes::NotConnected,
    /// The epoch this writer's batches commit under (step 3a).
    fence: meridian_changes::Fence,
    /// Its database's identity as its connections found it (contract v30,
    /// stage C): a new timeline raises the epoch before a batch there.
    watch: std::sync::Arc<meridian_changes::timeline::Watch>,
    /// Its writer group and the lake's count (step 3d; section 6.1): the
    /// datasets it may commit to, and those it raises the epoch of.
    groups: meridian_changes::groups::Groups,
    /// One adoption at once where it may raise the epoch (several groups,
    /// or one group's writer at its start).
    adopting: std::sync::Mutex<()>,
    /// Whether its writer group leads a database past the first (step 3d;
    /// section 6.4): it follows that database's timeline, as group 0 does
    /// database 0's.
    leads_database: bool,
    /// The component its writer's seat is re-taken as on a new database
    /// timeline (M2 4.6; `meridian_changes::seat::retake_of`): `lake`.
    retakes_as: &'static str,
    /// Its database's number and the lake's count of databases (step 3d;
    /// section 6.4): a read here answers the ranges whose group writes this
    /// database, so a range moved out of it is read where it went.
    database: u32,
    databases: u32,
    /// Every database's store, this one's among them, where the lake has
    /// several (step 3d; ruled 2026-11-14): where a range's head is.
    linked: std::sync::OnceLock<Vec<std::sync::Weak<PostgresStore>>>,
    /// Ranges of a group writing another database found held there at or
    /// past this one's head: written and read there, never here again.
    away_settled: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Ranges at their group's home here found held no further on in any
    /// other database: written here, never asked again.
    home_settled: std::sync::Mutex<std::collections::HashSet<String>>,
    /// The range and month tables of `lake_row` this store has seen made
    /// (step 3d; section 6.2): never looked for again. Let go whenever a
    /// batch fails, so one a restore took away is made again.
    made: std::sync::Mutex<std::collections::HashSet<(String, crate::leaves::Month)>>,
    /// The ranges whose tables this store has seen made, likewise.
    ranges_made: std::sync::Mutex<std::collections::HashSet<String>>,
    /// The month tables this store's batches first wrote, to be analysed
    /// once their batch commits (migration 24; step 3d).
    unanalysed: std::sync::Mutex<std::collections::BTreeSet<(String, crate::leaves::Month)>>,
    /// The month tables a batch was refused for, more than its transaction
    /// makes (v31a.17): made before the next batch's begins.
    owed: std::sync::Mutex<std::collections::BTreeSet<(String, crate::leaves::Month)>>,
    /// Each dataset's open ranges as its last batch here read them, under
    /// its lock: where [`Self::months_first`] places the next batch's rows
    /// to make their months before it. Only ever a prediction -- a range
    /// split since is found by the batch itself -- and let go whenever a
    /// batch fails.
    ranges_seen: std::sync::Mutex<std::collections::HashMap<String, Vec<crate::range::Open>>>,
    /// When this store last let go of its group's parts of writes kept
    /// past their time (`lake_write_ahead_part`): once a minute at most.
    parts_let_go_at: std::sync::atomic::AtomicI64,
    /// The identity of the write-ahead stream the lake's writer takes from
    /// (item 191): what a move's switch keys the groups' places by.
    /// [`NO_STREAM`] in `tolerant`; [`STREAM_NOT_READ`] in `ha` until the
    /// writer reads it; 0, the stream's name alone, where neither is said.
    stream: std::sync::atomic::AtomicI64,
    /// The datasets whose open ranges' tables this store has seen made:
    /// their ranges are not read again before a batch, as a split makes its
    /// children's tables itself. Let go likewise.
    datasets_made: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Whether `lake_latest` holds every row key kept (step 3d): read once
    /// it does, and held, as it never stops.
    latest_all: std::sync::atomic::AtomicBool,
    /// The ownership record its new datasets are placed through, where set
    /// (M2 10.7; L9), and each dataset it has placed (its token) or found
    /// begun here (none).
    placing: std::sync::OnceLock<placing::Placing>,
    /// The sessions its pin reads the record's rows on, where set
    /// ([`Self::names_through_record`]).
    naming: std::sync::OnceLock<std::sync::Arc<meridian_changes::as_read::OpenByType>>,
    placed:
        std::sync::Mutex<std::collections::HashMap<String, Option<meridian_changes::token::Token>>>,
    /// The splits made here that the record does not hold yet.
    owed_splits: split::OwedSplits,
}

/// The dataset locks' space (several writer groups): a dataset's batch
/// takes its lock, so a takeover ends its own group's deposed writer alone.
const DATASET_LOCKS: i64 = 0x6c61_6b65_0000_0000_u64 as i64;

/// A 32-bit hash of a dataset's ID, stable across releases (FNV-1a), in
/// [`DATASET_LOCKS`]' low half.
fn dataset_lock(dataset: &str) -> i64 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in dataset.bytes() {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    DATASET_LOCKS | i64::from(hash)
}

/// A range's table's name in `lake_row` (step 3d; section 6.2).
pub fn range_table_of(partition: &str) -> String {
    crate::leaves::range_table(partition)
}

/// Whether `partition` is a book partition's ID (`P0`, `P1`, ...): never a
/// lake range.
fn is_book_partition(partition: &str) -> bool {
    partition
        .strip_prefix('P')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Take `dataset`'s lock for the rest of `tx` (step 3d): its batches, its
/// splits and a takeover's end of a deposed writer all take it, so a split
/// never runs beside a batch placing rows in its ranges.
fn lock_dataset(tx: &mut Transaction<'_>, dataset: &str) -> Result<()> {
    tx.execute(
        "SELECT pg_advisory_xact_lock($1)",
        &[&dataset_lock(dataset)],
    )
    .map_err(unavailable)?;
    Ok(())
}

/// [`lock_dataset`], for a batch recording the dataset's rows: with sorts
/// set aside for the rest of `tx`, in the same statement. A subject's last
/// entry is then found by the one index ordered by it
/// (`lake_row_subject_sequence`): a month's table has no statistics until it
/// is first analysed, a minute or so after its first rows, and until then
/// the planner took any index of the dataset's data type as good as that
/// one, sorting its every row of the month to find the subject's last, each
/// batch slower than the last. A statement that can only sort still sorts,
/// its plan then priced past any other -- so the batch's statements are
/// never compiled (`jit` off, as the read of a chunk sets it), which took
/// longer than the batch.
fn lock_dataset_to_record(tx: &mut Transaction<'_>, dataset: &str) -> Result<()> {
    tx.execute(
        "SELECT pg_advisory_xact_lock($1), set_config('enable_sort', 'off', true),
                set_config('jit', 'off', true)",
        &[&dataset_lock(dataset)],
    )
    .map_err(unavailable)?;
    Ok(())
}

/// Every partition of `datasets`, open and closed, with each dataset's own
/// ID among them: what a read of the datasets names, so it reads each range.
fn partitions_of(client: &mut impl GenericClient, datasets: &[String]) -> Result<Vec<String>> {
    let found = client
        .query(
            "SELECT p.dataset FROM lake_partition p
              WHERE p.dataset = ANY($1)
                 OR EXISTS (SELECT 1 FROM unnest($1::text[]) AS d(id)
                             WHERE starts_with(p.dataset, d.id || '/'))",
            &[&datasets],
        )
        .map_err(unavailable)?;
    let mut out: Vec<String> = datasets.to_vec();
    for row in found {
        let partition: String = row.get(0);
        if datasets.iter().any(|d| crate::range::is_of(&partition, d)) {
            out.push(partition);
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// `dataset`'s open ranges, in hash order: none before its first write.
fn open_ranges(client: &mut impl GenericClient, dataset: &str) -> Result<Vec<crate::range::Open>> {
    let mut open: Vec<crate::range::Open> = client
        .query(
            "SELECT dataset, lo, hi FROM lake_partition
              WHERE (dataset = $1 OR starts_with(dataset, $1 || '/')) AND closed_at IS NULL",
            &[&dataset],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| crate::range::Open {
            partition: row.get(0),
            lo: row.get::<_, i32>(1) as u16,
            hi: row.get::<_, i32>(2) as u16,
        })
        .filter(|range| crate::range::is_of(&range.partition, dataset))
        .collect();
    open.sort_by_key(|range| range.lo);
    Ok(open)
}

/// [`open_ranges_taken`]'s statement: a dataset's open ranges ($1), each
/// with the group, the head and whether the epoch is a move's pointer ($2)
/// of the row taken, and whether it was taken. Named for the test that
/// reads it across a switch committing between its snapshot and its take.
pub const OPEN_RANGES_TAKEN: &str =
    "SELECT p.dataset, p.lo, p.hi, l.writer_group, l.taken IS NOT NULL,
            coalesce(l.head, p.head), coalesce(l.state = 'let-go', false)
       FROM lake_partition p
       LEFT JOIN LATERAL (SELECT true AS taken, q.writer_group, q.head, q.state
                            FROM lake_partition q
                           WHERE q.dataset = p.dataset
                             FOR UPDATE SKIP LOCKED) AS l ON true
      WHERE (p.dataset = $1 OR starts_with(p.dataset, $1 || '/'))
        AND p.closed_at IS NULL";

/// [`open_ranges`], each range's row taken for the rest of `tx` where no
/// move's switch holds it (step 3d; section 6.8), skipped where one does:
/// with the group each names and whether `tx` holds it. Under the
/// dataset's lock, so the ranges stand still.
///
/// The group, the head and the epoch are the taken row's own (`l`), never
/// the statement's snapshot's (`p`): a switch takes the row alone, not the
/// dataset's lock, and one that commits between this statement's snapshot
/// and its take leaves the snapshot naming the group the range was, on a
/// row taken that names the other. Read from the snapshot, the batch went
/// on as the range's owner to the head's epoch check, and its write was
/// refused as fenced by a newer writer where it is the other group's to
/// commit (main's ha range-move flake: "this writer's 2, the partition's
/// 1"). A row not taken is held by a switch, or was deleted since the
/// snapshot by a move between databases (`moved_in`), and its parts wait
/// whatever it named.
#[allow(clippy::type_complexity)]
fn open_ranges_taken(
    client: &mut impl GenericClient,
    dataset: &str,
) -> Result<(
    Vec<crate::range::Open>,
    BTreeMap<String, (Option<u32>, bool, u64, bool)>,
)> {
    let rows = client
        .query(OPEN_RANGES_TAKEN, &[&dataset])
        .map_err(unavailable)?;
    let mut open = Vec::new();
    let mut states = BTreeMap::new();
    for row in rows {
        let partition: String = row.get(0);
        if !crate::range::is_of(&partition, dataset) {
            continue;
        }
        states.insert(
            partition.clone(),
            (
                row.get::<_, Option<i32>>(3).map(|group| group as u32),
                row.get::<_, bool>(4),
                row.get::<_, i64>(5).max(0) as u64,
                row.get::<_, bool>(6),
            ),
        );
        open.push(crate::range::Open {
            partition,
            lo: row.get::<_, i32>(1) as u16,
            hi: row.get::<_, i32>(2) as u16,
        });
    }
    open.sort_by_key(|range| range.lo);
    Ok((open, states))
}

/// A range and every range it was split from: where a subject's earlier
/// rows are, numbered below the range's own.
fn lineage(client: &mut impl GenericClient, partition: &str) -> Result<Vec<String>> {
    let mut out = vec![partition.to_string()];
    // A dataset's full range is never split from another.
    if crate::range::dataset_of(partition) == partition {
        return Ok(out);
    }
    let mut at = partition.to_string();
    for _ in 0..32 {
        let parent: Option<String> = client
            .query_opt(
                "SELECT parent FROM lake_partition WHERE dataset = $1",
                &[&at],
            )
            .map_err(unavailable)?
            .and_then(|row| row.get(0));
        match parent {
            Some(parent) => {
                out.push(parent.clone());
                at = parent;
            }
            None => break,
        }
    }
    Ok(out)
}

impl PostgresStore {
    /// The same store, writing for writer group `groups` (step 3d; section
    /// 6.1): it commits only to the datasets its group owns, and its
    /// takeover raises only theirs.
    pub fn with_groups(mut self, groups: meridian_changes::groups::Groups) -> Self {
        self.groups = groups;
        self.lead();
        self
    }

    /// Its writer group and the lake's count.
    pub fn groups(&self) -> meridian_changes::groups::Groups {
        self.groups
    }

    pub fn connect(url: &str, pool_size: u32) -> Result<Self> {
        Self::over(url, pool_size, Sessions::new)
    }

    /// The store over the sessions `made` makes of its pool.
    fn over(url: &str, pool_size: u32, made: meridian_changes::answering::Made) -> Result<Self> {
        let mut config = meridian_changes::database_config(url).map_err(unavailable)?;
        // The lake's batches commit locally, never waiting on a synchronous
        // standby (step 3b, spec section 4, question 5): its rows are
        // re-fetchable from their sources, and its standby's lag is bounded
        // and alarmed instead. The book's, the street store's, the
        // instrument store's and the configuration's commits wait for it.
        // Harmless on a database with no synchronous standby.
        // Beside whatever options the URL names (a search_path, say), never
        // in their place.
        let options = match config.get_options() {
            Some(named) if !named.trim().is_empty() => {
                format!("{named} -c synchronous_commit=local")
            }
            _ => "-c synchronous_commit=local".to_string(),
        };
        config.options(&options);
        let tls = meridian_changes::tls::database_tls().map_err(unavailable)?;
        let watch = std::sync::Arc::new(meridian_changes::timeline::Watch::default());
        let not_connected = meridian_changes::NotConnected::default();
        let pool = meridian_changes::pool(pool_size)
            .error_handler(Box::new(not_connected.clone()))
            .event_handler(Box::new(not_connected.clone()))
            .connection_customizer(Box::new(meridian_changes::timeline::Watching(
                std::sync::Arc::clone(&watch),
            )));
        let pool =
            made(pool, config, tls, Answers::of("the lake's database")).map_err(unavailable)?;
        Ok(Self {
            pool,
            not_connected,
            fence: meridian_changes::Fence::new(),
            watch,
            groups: meridian_changes::groups::Groups::one(),
            adopting: std::sync::Mutex::new(()),
            leads_database: false,
            database: 0,
            databases: 1,
            linked: std::sync::OnceLock::new(),
            away_settled: std::sync::Mutex::default(),
            home_settled: std::sync::Mutex::default(),
            made: std::sync::Mutex::new(std::collections::HashSet::new()),
            ranges_made: std::sync::Mutex::new(std::collections::HashSet::new()),
            unanalysed: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            owed: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            ranges_seen: std::sync::Mutex::new(std::collections::HashMap::new()),
            parts_let_go_at: std::sync::atomic::AtomicI64::new(0),
            stream: std::sync::atomic::AtomicI64::new(0),
            datasets_made: std::sync::Mutex::new(std::collections::HashSet::new()),
            latest_all: std::sync::atomic::AtomicBool::new(false),
            placing: std::sync::OnceLock::new(),
            naming: std::sync::OnceLock::new(),
            placed: std::sync::Mutex::default(),
            owed_splits: split::OwedSplits::default(),
            retakes_as: "lake",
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

    /// The store's watch on its database's identity: what a test marks
    /// moved, as a connection reaching a new timeline does.
    #[doc(hidden)]
    pub fn timeline_watch(&self) -> &meridian_changes::timeline::Watch {
        &self.watch
    }

    /// Whether the migrate has stamped the record's generation on this
    /// database's rows ([`Self::stamp_generation`], one transaction): its
    /// control head past generation 0. What a writer told the record waits
    /// for before it adopts, or raises by itself, in any of its databases
    /// (M2 2.5, 3.1; debug-245-r7): one that did at generation 0 was
    /// refused by its own rows once the stamp landed under it. Read on a
    /// connection as the pool gives it: a look that raises nothing.
    pub fn stamped(&self) -> Result<bool> {
        Ok(self.control_stamped()?.is_some())
    }

    /// Stamp every head, range and writer-group row still at generation 0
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
            if !seed::lock_unstamped(tx, generation)? {
                return Ok(0);
            }
            let mut stamped = 0;
            for table in ["lake_change_head", "lake_partition", "lake_writer_group"] {
                stamped += tx
                    .execute(
                        &format!("UPDATE {table} SET generation = $1 WHERE generation = 0"),
                        &[&generation],
                    )
                    .map_err(unavailable)?;
            }
            stamped += tx
                .execute(
                    "UPDATE lake_writer_took_over AS took SET generation = $1
                      WHERE generation = 0
                        AND NOT EXISTS (SELECT 1 FROM lake_writer_took_over AS stamped
                                         WHERE stamped.generation = $1
                                           AND stamped.epoch = took.epoch)",
                    &[&generation],
                )
                .map_err(unavailable)?;
            Ok(stamped)
        })
    }

    /// Apply every migration not yet recorded, under a lock. Run once per
    /// release by `meridian-lake migrate`, never by a starting process.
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
        let outcome = apply_migrations(&mut conn, clock);
        let _ = conn.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK]);
        outcome
    }

    /// Re-read the record (step 3b, integrity at rest; plan 5j): rows kept
    /// before digests given theirs a batch at a time, a pause between, so
    /// the writer's own work goes first; then every row's digest checked
    /// against its body, a dataset whose rows no longer match named by its
    /// first bad sequence and when it was recorded. Postgres verifies each
    /// page's checksum as it reads it from disk.
    pub fn scrub(&self) -> Result<meridian_changes::integrity::Scrubbed> {
        let mut conn = self.conn()?;
        match scrub_rows(&mut *conn) {
            Err(failed) => match meridian_changes::integrity::page_finding(
                &failed,
                "a page of lake_row failed its checksum",
            ) {
                Some(finding) => Ok(meridian_changes::integrity::Scrubbed {
                    findings: vec![finding],
                    ..Default::default()
                }),
                None => Err(unavailable(failed)),
            },
            Ok(scrubbed) => Ok(scrubbed),
        }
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
            "lake",
            scrubbed,
            member,
            started_at_ns,
            finished_at_ns,
            meridian_changes::integrity::logged_bytes("lake", LOG_PREFIX, LOG_HEAD),
        )
        .map_err(unavailable)
    }

    /// What a start does instead: one read, no lock.
    pub fn verify(&self) -> Result<()> {
        migrations::verify(self.applied()?)
    }

    /// The last version applied here, or none: one read, no lock.
    fn applied(&self) -> Result<Option<i64>> {
        let mut conn = self.conn()?;
        let exists = conn
            .query_opt(
                "SELECT 1 FROM information_schema.tables
                  WHERE table_schema = current_schema() AND table_name = 'lake_schema_migration'",
                &[],
            )
            .map_err(unavailable)?;
        if exists.is_none() {
            return Ok(None);
        }
        let last = conn.query_one("SELECT max(version) FROM lake_schema_migration", &[]);
        Ok(last.map_err(unavailable)?.get(0))
    }

    fn conn(&self) -> Result<Connection> {
        self.conn_within(None)
    }

    /// [`Self::conn`], waited for `within` at most where there is one, not
    /// the pool's own 30 s. None given in time, and the last attempt to
    /// make one refused, it says the database's own words and SQLSTATE.
    fn conn_within(&self, within: Option<std::time::Duration>) -> Result<Connection> {
        let mut conn = match within {
            Some(within) => self.pool.get_timeout(within),
            None => self.pool.get(),
        }
        .map_err(|failed| match (&failed, self.not_connected.why()) {
            (NoSession::Busy(_), Some(why)) => {
                StoreError::Unavailable(format!("timed out waiting for connection: {why}"))
            }
            _ => unavailable(failed),
        })?;
        // A connection opened on a new database timeline: the epoch raised
        // before this one commits anything there (contract v30, stage C).
        // Following it can take the seat again through the ownership
        // record (M2 4.6), but only for a store that writes under an
        // epoch: `follow_on` answers at once while this store's fence is
        // still zero, and it is zero until its member's raise holds the
        // record's answer: an attempt that fails has the store drop it
        // (`forget_taken`). So the
        // `reach` and the naming of owners of an attempt at a seat, which
        // come here, send the record no take, and its Lease may be let go
        // of under them (`meridian_member`'s taking.rs, `let_go_reaching`).
        // After it the same calls can re-take: no attempt follows it.
        if self.looks_first()? {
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

    /// The writer's epoch, adopted from the `control` partition (step 3a)
    /// -- with several writer groups, its group's, or its datasets taken
    /// over where they were assigned to it (step 3d) -- where `starting`, at
    /// the writer's start, else at a store's first batch ([`Self::epoch_now`]).
    fn adopt_epoch(&self, starting: bool) -> Result<u64> {
        let mut conn = self.conn()?;
        conn.execute(
            "UPDATE lake_change_head SET origin = $1 WHERE origin = '' AND $1 <> ''",
            &[&meridian_changes::origin()],
        )
        .map_err(unavailable)?;
        let (now, row) =
            look::group_row(&mut *conn, self.groups, self.database).map_err(unavailable)?;
        // Adopted only on the identity the row's token was made good on
        // (M2 4.6): on another, or none kept, taken over.
        let another = |row: &look::GroupRow| !now.is_empty() && row.good_on != now;
        if !self.groups.several() {
            let control = row.ok_or_else(|| {
                StoreError::Unavailable("the lake's control partition has no head".into())
            })?;
            let epoch = control.token.epoch as i64;
            // One group, its writer starting (ruled 2026-11-18): a range
            // held at an epoch not the control partition's was another
            // group's before the count was lowered, and is this writer's
            // now. It takes them over, as several groups' adopt does, so
            // it writes them under its own epoch and the writer that held
            // them is fenced. Never at a store's first batch: a store a
            // tool opens at one group takes nothing over.
            // INTERIM(v32): it can't tell a lowered count from a raised one
            // with this member the stale one (run 46082830508); gone when
            // v32 items 1 and 3 record the count, ordered, in the ownership
            // record.
            let _alone = self.adopting.lock().expect("adopting poisoned");
            if self.fence.epoch() == 0 && another(&control) {
                drop(conn);
                return self.start_on_a_new_timeline();
            }
            if starting && self.fence.epoch() == 0 {
                let held_apart: bool = conn
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM lake_partition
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
                .adopt_once_on(control.token, control.good_on)
                .epoch);
        }
        // Several groups (step 3d; section 6.1): the group's own epoch,
        // where every dataset it owns holds it and no other group's does;
        // else its datasets were assigned to it -- the count changed -- and
        // it takes them over, so the writer that held them is fenced.
        let _alone = self.adopting.lock().expect("adopting poisoned");
        if self.fence.epoch() != 0 {
            return Ok(self.fence.epoch());
        }
        if row.as_ref().is_some_and(another) {
            drop(conn);
            return self.start_on_a_new_timeline();
        }
        let (mine, others) = epochs_of(&mut *conn, self.groups)?;
        // Its own row (`look::own_row`), and every range it owns under it.
        let adopted = row.filter(|row| {
            mine.iter().all(|e| *e == row.token.epoch) && !others.contains(&row.token.epoch)
        });
        // An epoch no takeover recorded -- one an earlier release's move
        // made for this group (the book's CI 43820357549) -- recorded now as
        // this member's, before anything is recorded under it (review t7,
        // M1), at the generation it is adopted with: a takeover is a token's
        // (R4; M2 2.4).
        if let Some(row) = &adopted {
            record_adopted(&mut conn, self.groups, row.token).map_err(unavailable)?;
        }
        drop(conn);
        match adopted {
            Some(row) => Ok(self.fence.adopt_once_on(row.token, row.good_on).epoch),
            None => self.take_over(&by_this_member(meridian_changes::groups::ASSIGNED)),
        }
    }

    /// The writer's epoch, adopted at its first batch where it was not
    /// started as one.
    fn epoch_now(&self) -> Result<u64> {
        match self.fence.epoch() {
            0 => self.adopt_epoch(false),
            epoch => Ok(epoch),
        }
    }

    /// The group that owns `partition` by what its row's `writer_group`
    /// names, as just read under the row's lock: that group where the store
    /// has it, else its dataset's rendezvous owner. What
    /// [`meridian_changes::groups::Groups::owner_by`] answers from the
    /// member's view, answered from the row.
    fn named_owner(&self, partition: &str, named: Option<u32>) -> u32 {
        let count = self.groups.count();
        named.filter(|group| *group < count).unwrap_or_else(|| {
            meridian_changes::groups::owner(crate::range::dataset_of(partition), count)
        })
    }

    /// Refused where another writer group owns `dataset` (step 3d): its
    /// writes are handed to that group's writer, never committed here.
    fn owned(&self, partition: &str) -> Result<()> {
        // A range is the group its `writer_group` names, as last read, else
        // its dataset's: a split's children stay with their parent's
        // (section 6.1) until a move moves one (ruled 2026-11-14).
        let dataset = crate::range::dataset_of(partition);
        let group = self.groups.owner_by(partition, dataset);
        if group == self.groups.mine() {
            return Ok(());
        }
        // INTERIM(v32): the lake's hand-on of a write of rows is marked here for the bus to pass, until A2 (v32.2) has each write's asker address its owners.
        meridian_bus::owners::hand_to(group);
        Err(StoreError::NotOwned {
            partition: partition.to_string(),
            group,
        })
    }

    /// The compare a commit makes under a head's lock (M2 3.3), this
    /// writer's epoch against `held`, the epoch the row it holds says:
    /// lower, refused; equal, it passes; higher -- a head this writer's
    /// takeover did not reach -- the row raised to this writer's epoch by
    /// `raise` (`$1` the row's key, `$2` the epoch) in `tx`, and it passes.
    /// A raise that finds no row refuses, as a head below did before. A
    /// head let go by a move (a pointer, epoch -1) admits nothing, whatever
    /// this writer's epoch: never raised (3.3; review-b1-pr2 B-4).
    /// Answers the token the row holds now, as stored, generation then
    /// epoch: both parts from the compare's one read of the fence (R6), for
    /// a caller that makes a row beside this one (a split's children, R1).
    /// `now` is the database's identity as the statement that locked the
    /// row answered it: what this writer presents was made good on it, or
    /// nothing passes (`good_here`).
    fn compared(
        &self,
        tx: &mut Transaction<'_>,
        now: &str,
        (generation, held): (i32, i64),
        raise: &str,
        key: &str,
    ) -> Result<(i32, i64)> {
        // An item its member holds and does not serve (M2 4.1, the new owner's
        // side, per item; E3) is refused by name, never written without it.
        self.served_now(tx, key)?;
        // This writer's token for this item (M2 2.3: a token per item), read
        // once with the identity it was made good on.
        let (mut mine, good_on) = self.fence.presented(key);
        self.good_here(tx, good_on.as_deref(), now)?;
        // Held above this writer's token for it: a range moved into its
        // group, opened under the switch's token. Learnt from the record's
        // row where it names this writer (M2 2.3, 4.2 step 5; DL
        // 2026-12-20, ruling A), then compared; a record that does not
        // answer refuses this item's write alone, never compared (6.1).
        let head = meridian_changes::captured::stored(generation, held);
        if key != meridian_changes::CONTROL && head > mine {
            self.learn_from_record(key)?;
            let (learnt, good_on) = self.fence.presented(key);
            self.good_here(tx, good_on.as_deref(), now)?;
            mine = learnt;
        }
        match self.fence.compare_presented(mine, head)? {
            meridian_changes::Admitted::Held => Ok((generation, held)),
            meridian_changes::Admitted::Raises(mine) => {
                // Asked of the record first, as the book's batch does: no
                // hold in memory alone keeps one placed elsewhere, or short
                // of its close, from being raised.
                if key != meridian_changes::CONTROL {
                    self.admitted_below(tx, key)?;
                }
                let to = mine.epoch as i64;
                let to_generation = i32::try_from(mine.generation).unwrap_or(i32::MAX);
                match tx
                    .execute(raise, &[&key, &to, &to_generation])
                    .map_err(unavailable)?
                {
                    0 => Err(meridian_changes::Fenced { mine, head }.into()),
                    _ => Ok((to_generation, to)),
                }
            }
        }
    }

    /// The compare against a row held shared (M2 3.3): only equal passes. A
    /// row below this writer's epoch is not raised under a shared lock (3.3,
    /// "a write never upgrades a lock it holds"), and refuses as before.
    /// `now` as [`Self::compared`]'s; empty where the group has no row here,
    /// which says the raise that made it is lost.
    fn exactly(
        &self,
        tx: &mut Transaction<'_>,
        now: &str,
        (generation, held): (i32, i64),
    ) -> Result<()> {
        let (mine, good_on) = self.fence.presented_seat();
        self.good_here(tx, good_on.as_deref(), now)?;
        match self
            .fence
            .compare_presented(mine, meridian_changes::captured::stored(generation, held))?
        {
            meridian_changes::Admitted::Held => Ok(()),
            meridian_changes::Admitted::Raises(mine) => Err(meridian_changes::Fenced {
                mine,
                head: meridian_changes::captured::stored(generation, held),
            }
            .into()),
        }
    }

    /// This writer's group's own row (`look::own_row`) held shared, and the
    /// database's identity by the same statement: neither where it has none.
    fn own_row_shared(&self, tx: &mut Transaction<'_>) -> Result<(String, (i32, i64))> {
        let own = look::own_row(self.groups, self.database);
        let table = match own {
            None => "lake_change_head WHERE $1::integer IS NULL AND partition = 'control'",
            Some(_) => "lake_writer_group WHERE writer_group = $1::integer",
        };
        Ok(tx
            .query_opt(
                &format!("SELECT {IDENTITY}, generation, epoch FROM {table} FOR SHARE"),
                &[&own],
            )
            .map_err(unavailable)?
            .map_or_else(Default::default, |row| {
                (row.get(0), (row.get(1), row.get(2)))
            }))
    }

    /// Log what is not a dataset's row in the `control` partition, in this
    /// transaction (step 3b): its head taken under its lock, the writer's
    /// epoch checked against it as a batch's is, one change each.
    fn log_control(
        &self,
        tx: &mut Transaction<'_>,
        entries: &[(&str, Vec<u8>, i64)],
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let row = tx
            .query_one(
                &format!(
                    "SELECT sequence, epoch, generation, {IDENTITY} FROM lake_change_head
                      WHERE partition = 'control' FOR UPDATE"
                ),
                &[],
            )
            .map_err(unavailable)?;
        let mut epoch: i64 = row.get(1);
        let generation: i32 = row.get(2);
        // The writer's own epoch checked: the control partition's for the
        // group that writes it, else its writer group's own (step 3d; a
        // range split by a group past the first, CI 43615034712), so a
        // group that does not write `control` is fenced by its own epoch,
        // never by another group's: group 0 too, in a database another
        // group leads (`look::own_row`).
        if look::own_row(self.groups, self.database).is_none() || self.leads_database {
            epoch = self
                .compared(
                    tx,
                    row.get(3),
                    (generation, epoch),
                    "UPDATE lake_change_head SET epoch = $2, generation = $3 WHERE partition = $1",
                    meridian_changes::CONTROL,
                )?
                .1;
        } else {
            // Its own row is held shared beside the batches of its group:
            // compared exactly, never raised under a shared lock.
            let (now, own) = self.own_row_shared(tx)?;
            self.exactly(tx, &now, own)?;
        }
        // INTERIM(v32): a writer group that does not lead this database stamps its entries with the epoch it finds on the control head, the leader's from before its raise once the database has lost the log's end, so one sequence can then name two entries under one epoch; what reads that log past database 0 goes by kind and body, never by sequence or epoch; ended by a sentence in M2 2.2 or 4.6, that a later database's control log promises no token
        let mut sequence: i64 = row.get(0);
        for (kind, body, at_ns) in entries {
            sequence += 1;
            tx.execute(
                "INSERT INTO lake_control_change (sequence, epoch, committed_at_ns, kind, body)
                 VALUES ($1, $2, $3, $4, $5)",
                &[&sequence, &epoch, at_ns, kind, body],
            )
            .map_err(unavailable)?;
        }
        tx.execute(
            "UPDATE lake_change_head SET sequence = $1 WHERE partition = 'control'",
            &[&sequence],
        )
        .map_err(unavailable)?;
        Ok(())
    }

    /// [`Store::unconverted_counts`]' statement and the plan one of this
    /// store's own sessions gives it, a line each: for the test that a
    /// serving session never compiles it.
    #[doc(hidden)]
    pub fn unconverted_counts_planned(&self) -> Result<(String, Vec<String>)> {
        let mut conn = self.conn()?;
        let superseded = self.superseded(&mut *conn)?;
        let statement = unconverted_counts_statement(superseded, self.databases > 1);
        let plan = conn
            .query(&format!("EXPLAIN {statement}"), &[])
            .map_err(unavailable)?
            .iter()
            .map(|line| line.get(0))
            .collect();
        Ok((statement, plan))
    }

    /// [`Store::closed_day_counts`]' statement and the plan one of this
    /// store's own sessions gives it, a line each: for the test that it
    /// tests the version in force as a join.
    #[doc(hidden)]
    pub fn closed_day_counts_planned(&self) -> Result<(String, Vec<String>)> {
        let mut conn = self.conn()?;
        let superseded = self.superseded(&mut *conn)?;
        let statement = closed_day_counts_statement(superseded, self.databases > 1);
        let plan = conn
            .query(&format!("EXPLAIN {statement}"), &[])
            .map_err(unavailable)?
            .iter()
            .map(|line| line.get(0))
            .collect();
        Ok((statement, plan))
    }

    /// The head a batch would number `partition` from, taken in a
    /// transaction of its own and let go: for the tests of what
    /// [`Self::head`] refuses, and as what.
    #[doc(hidden)]
    pub fn head_taken(&self, partition: &str) -> Result<u64> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let (head, _) = self.head(tx, partition)?;
            tx.undo();
            Ok(head)
        })
    }

    /// The partition's head, taken under its lock, its epoch checked against
    /// the writer's (step 3a): a batch commits only while the head row's
    /// epoch is its own. A dataset begun here takes the writer's epoch, the
    /// `control` partition's checked first, so a takeover that raised it is
    /// never undone by a dataset its deposed writer begins. Its caller
    /// holds the dataset's lock ([`lock_dataset`]), which its writes and its
    /// splits take, so its ranges stand still while a batch places its rows
    /// (step 3d).
    ///
    /// Answers the head and the epoch of the token it was admitted under,
    /// as the compare answered it under the row's lock (M2 3.3; 7.1 I1):
    /// the epoch the batch's rows are stamped with and its changes are told
    /// under. Never the seat's read apart: a range moved into this group is
    /// held above it, at its move's token (2.3).
    fn head(&self, tx: &mut Transaction<'_>, dataset: &str) -> Result<(u64, u64)> {
        self.owned(dataset)?;
        self.epoch_now()?;
        let held = |tx: &mut Transaction<'_>| {
            tx.query_opt(
                &format!(
                    "SELECT head, epoch, closed_at, writer_group, generation, state, {IDENTITY}
                       FROM lake_partition WHERE dataset = $1 FOR UPDATE"
                ),
                &[&dataset],
            )
            .map_err(unavailable)
        };
        let row = match held(tx)? {
            Some(row) => row,
            None => {
                // Placed through the ownership record (M2 10.7; L9): made at
                // (g, 0), g the generation the record's insert answered,
                // naming this group, and raised by the compare below to the
                // item's token.
                let (anchor, named) = match self.placed_at(dataset)? {
                    Some(token) => (
                        (i32::try_from(token.generation).unwrap_or(i32::MAX), 0),
                        Some(self.groups.mine() as i32),
                    ),
                    None => {
                        // The group's own row first (`look::own_row`; step
                        // 3d), held shared, then the dataset begun
                        // under it: never under an epoch the writer's own
                        // raise, still committing, may yet lose (review
                        // c5r3, L2).
                        // Held shared: compared exactly, never raised here.
                        let (now, anchor) = self.own_row_shared(tx)?;
                        self.exactly(tx, &now, anchor)?;
                        (anchor, None::<i32>)
                    }
                };
                // Made only at or above the greatest generation of this
                // database's heads, compared in the statement that makes it
                // (M2 3.3; DL 2026-12-18 N1): a writer a restore's stop
                // missed makes none.
                let made = tx
                    .execute(
                        &format!(
                            "INSERT INTO lake_partition
                                (dataset, head, epoch, origin, generation, writer_group)
                             SELECT $1::text, 0, $2::bigint, $3::text, $4::integer, $5::integer
                              WHERE $4::integer >= {}
                             ON CONFLICT DO NOTHING",
                            meridian_changes::captured::greatest_generation_of(LAKE_HEADS)
                        ),
                        &[
                            &dataset,
                            &anchor.1,
                            &meridian_changes::origin(),
                            &anchor.0,
                            &named,
                        ],
                    )
                    .map_err(unavailable)?;
                match held(tx)? {
                    Some(row) => row,
                    None if made == 0 => {
                        // Placed under a generation this database's heads
                        // have passed (a restore's or a timeline's raise
                        // between the placing and the head): placed again
                        // at the next write, under the record's token then.
                        self.unplace(dataset);
                        let mine = meridian_changes::captured::stored(anchor.0, anchor.1);
                        return Err(meridian_changes::captured::made_below(tx, LAKE_HEADS, mine)
                            .map_err(unavailable)?
                            .into());
                    }
                    None => {
                        return Err(StoreError::Unavailable(format!(
                            "range {dataset} was not begun: ask again"
                        )))
                    }
                }
            }
        };
        // The group the row names, read under its lock, before its epoch
        // is checked: another group's epoch is never this writer's fence.
        // `owned` above read this member's view, which a read of the owners
        // from before a switch can set back (the review of c503f16d,
        // finding 1); the write is the group's the row names.
        if self.groups.several() {
            let named = row.get::<_, Option<i32>>(3).map(|group| group as u32);
            let group = self.named_owner(dataset, named);
            if group != self.groups.mine() {
                meridian_bus::owners::hand_to(group);
                return Err(StoreError::NotOwned {
                    partition: dataset.to_string(),
                    group,
                });
            }
        }
        // Let go by a move (M2 3.3): admitting nothing under any token,
        // never a fence (C3).
        if row.get::<_, &str>(5) == meridian_changes::moves::LET_GO {
            return Err(self.let_go_held(dataset));
        }
        let (_, admitted) = self.compared(
            tx,
            row.get(6),
            (row.get(4), row.get(1)),
            "UPDATE lake_partition SET epoch = $2, generation = $3 WHERE dataset = $1",
            dataset,
        )?;
        if row.get::<_, Option<i64>>(2).is_some() {
            // Never reached while the dataset's lock is held: its rows are
            // placed in its open ranges alone.
            return Err(StoreError::Unavailable(format!(
                "range {dataset} was split; its rows go to its children: ask again"
            )));
        }
        Ok((row.get::<_, i64>(0) as u64, admitted.max(0) as u64))
    }

    /// Each gap's state kept, one row a change (W10.14; decisions/031).
    fn gaps_kept(tx: &mut Transaction<'_>, gaps: &[meridian_domain::v1::DatasetGap]) -> Result<()> {
        for gap in gaps {
            tx.execute(
                "INSERT INTO lake_dataset_gap (gap_id, dataset, state, recorded_at_ns, body)
                 VALUES ($1, $2, $3, $4, $5)",
                &[
                    &gap.gap_id,
                    &gap.dataset,
                    &(gap.state as i16),
                    &gap.recorded_at_ns,
                    &gap.encode_to_vec(),
                ],
            )
            .map_err(unavailable)?;
        }
        Ok(())
    }

    /// Moves the partition's head, and its rows in force by the row keys
    /// the batch kept that it held no version of (contract v29, ruling 619
    /// (2); migration 8): a new version of a key held replaces its last, and
    /// a row served unkept is never in force.
    fn move_head(tx: &mut Transaction<'_>, dataset: &str, head: u64, new_keys: u64) -> Result<()> {
        tx.execute(
            "UPDATE lake_partition SET in_force = in_force + $3, head = $2 WHERE dataset = $1",
            &[&dataset, &(head as i64), &(new_keys as i64)],
        )
        .map_err(unavailable)?;
        Ok(())
    }
}

/// Each row key's latest version held, for a whole batch in one look
/// (ruled 2026-11-10): one probe of `lake_row_version` a key, inside one
/// statement, rather than one round trip a key.
/// A row key's latest version held, the range it is in and its anchor.
struct Held {
    row: Observation,
    anchor: u16,
}

fn latest_of_each<'a>(
    client: &mut impl GenericClient,
    dataset: &str,
    rows: impl IntoIterator<Item = &'a Observation>,
    from_latest: bool,
) -> Result<BTreeMap<(i16, String), Held>> {
    let mut asked: BTreeMap<(i16, String), DataType> = BTreeMap::new();
    for row in rows {
        asked.insert(
            (row.data_type().code(), row.meta().row_key.clone()),
            row.data_type(),
        );
    }
    let (types, keys): (Vec<i16>, Vec<String>) = asked.keys().cloned().unzip();
    // Every range of the dataset, open and closed: a key's versions follow
    // its anchor down the ranges split from where it began. Found by
    // `lake_latest` where it holds every key -- one probe a key, then its
    // row in its own range's month -- else by each key's versions. Each
    // probe is a lateral one, led by the key, which only
    // `lake_latest_by_key` answers (its dataset named as no index takes
    // it): where the statistics do not know a dataset yet -- a new one, or
    // a lake's first minutes -- every index the dataset leads looks as good
    // as another to the planner, which took one reading the dataset's every
    // key to find each, or read them all to join them, each batch slower
    // than the last.
    let partitions = if from_latest {
        Vec::new()
    } else {
        partitions_of(client, &[dataset.to_string()])?
    };
    let found = if from_latest {
        // In two statements, both under the dataset's lock (v31a.17, the
        // lake's lock budget): where each key's latest version is, then
        // its row, the ranges and valid times found named to the second as
        // values. Named only by the first's rows, in one statement, no
        // month was ruled out before it ran, and it locked every month
        // table of every dataset the lake keeps -- 14 relations each, held
        // until the batch committed -- to read one row a key.
        let at = client
            .query(
                "SELECT k.data_type, k.row_key, l.partition, l.sequence, l.valid_from_ns, l.anchor
                   FROM unnest($2::smallint[], $3::text[]) AS k(data_type, row_key)
                  CROSS JOIN LATERAL (
                        SELECT partition, sequence, valid_from_ns, anchor FROM lake_latest
                         WHERE row_key = k.row_key AND (dataset || '') = $1
                           AND data_type = k.data_type
                         LIMIT 1) AS l",
                &[&dataset, &types, &keys],
            )
            .map_err(unavailable)?;
        if at.is_empty() {
            Ok(Vec::new())
        } else {
            let column = |n: usize| {
                at.iter()
                    .map(|row| row.get::<_, i64>(n))
                    .collect::<Vec<i64>>()
            };
            let (types, keys): (Vec<i16>, Vec<String>) = at
                .iter()
                .map(|row| (row.get::<_, i16>(0), row.get::<_, String>(1)))
                .unzip();
            let (ranges, anchors): (Vec<String>, Vec<i32>) = at
                .iter()
                .map(|row| (row.get::<_, String>(2), row.get::<_, i32>(5)))
                .unzip();
            let (sequences, valid) = (column(3), column(4));
            let in_ranges: Vec<String> = ranges
                .iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            let at_times: Vec<i64> = valid
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            client.query(
                "SELECT k.data_type, k.row_key, r.body, k.anchor
                   FROM unnest($2::smallint[], $3::text[], $4::text[], $5::bigint[], $6::bigint[],
                               $7::integer[])
                        AS k(data_type, row_key, partition, sequence, valid_from_ns, anchor)
                  CROSS JOIN LATERAL (
                        SELECT body FROM lake_row
                         WHERE partition = k.partition AND valid_from_ns = k.valid_from_ns
                           AND partition = ANY($8::text[]) AND valid_from_ns = ANY($9::bigint[])
                           AND dataset = $1 AND sequence = k.sequence AND row_key = k.row_key
                         LIMIT 1) AS r",
                &[
                    &dataset, &types, &keys, &ranges, &sequences, &valid, &anchors, &in_ranges,
                    &at_times,
                ],
            )
        }
    } else {
        client.query(
            "SELECT k.data_type, k.row_key, r.body, r.anchor
               FROM unnest($2::smallint[], $3::text[]) AS k(data_type, row_key)
              CROSS JOIN LATERAL (
                    SELECT body, anchor FROM lake_row
                     WHERE dataset = $1 AND data_type = k.data_type AND row_key = k.row_key
                       AND (partition = ANY($4) OR partition IS NULL)
                     ORDER BY version DESC LIMIT 1) AS r",
            &[&dataset, &types, &keys, &partitions],
        )
    }
    .map_err(unavailable)?;
    let mut latest = BTreeMap::new();
    for row in found {
        let key = (row.get::<_, i16>(0), row.get::<_, String>(1));
        let Some(data_type) = asked.get(&key).copied() else {
            continue;
        };
        let body: &[u8] = row.get(2);
        let held = Observation::decode(data_type, body).map_err(unreadable)?;
        // A row kept before 3d: its own first subject's hash.
        let anchor = row
            .get::<_, Option<i32>>(3)
            .map_or_else(|| crate::range::hash(held.subject()), |a| a as u16);
        latest.insert(key, Held { row: held, anchor });
    }
    Ok(latest)
}

/// Every closed-day re-check of these rows of one dataset, in order.
fn amendments_at(
    client: &mut impl GenericClient,
    dataset: &str,
    sequences: &[i64],
) -> Result<Vec<ClosedDayAmendment>> {
    if sequences.is_empty() {
        return Ok(Vec::new());
    }
    let rows = client
        .query(
            "SELECT dataset, sequence, closed_day, why, at_ns, coalesce(row_key, '')
               FROM lake_closed_day
              WHERE dataset = $1 AND sequence = ANY($2) ORDER BY amendment_id",
            &[&dataset, &sequences],
        )
        .map_err(unavailable)?;
    rows.iter().map(amendment_of).collect()
}

/// The closed-day re-checks of these rows alone, in order (stage M; the
/// store memory audit of 2026-11-09, item 12): read beside each chunk, as
/// its assessments are, never every re-check its datasets ever had.
fn amendments_for(
    client: &mut impl GenericClient,
    rows: &[Observation],
) -> Result<Vec<ClosedDayAmendment>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let (datasets, sequences): (Vec<String>, Vec<i64>) = rows
        .iter()
        .map(|row| (row.dataset().to_string(), row.meta().sequence as i64))
        .unzip();
    let found = client
        .query(
            "SELECT c.dataset, c.sequence, c.closed_day, c.why, c.at_ns, coalesce(c.row_key, '')
               FROM lake_closed_day c
               JOIN (SELECT DISTINCT * FROM unnest($1::text[], $2::bigint[])) AS asked(dataset, sequence)
                 ON c.dataset = asked.dataset AND c.sequence = asked.sequence
              ORDER BY c.amendment_id",
            &[&datasets, &sequences],
        )
        .map_err(unavailable)?;
    found.iter().map(amendment_of).collect()
}

/// The assessments of these rows (contract v28, W10.12), in the order
/// journalled.
fn assessments_of(
    client: &mut impl GenericClient,
    rows: &[Observation],
) -> Result<Vec<Assessment>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let (datasets, sequences): (Vec<String>, Vec<i64>) = rows
        .iter()
        .map(|row| (row.dataset().to_string(), row.meta().sequence as i64))
        .unzip();
    let found = client
        .query(
            "SELECT a.dataset, a.sequence, a.row_key, a.version, a.state, a.reasons,
                    a.by_instance, a.at_ns
               FROM lake_quality_assessment a
               JOIN (SELECT DISTINCT * FROM unnest($1::text[], $2::bigint[])) AS asked(dataset, sequence)
                 ON a.dataset = asked.dataset AND a.sequence = asked.sequence
              ORDER BY a.assessment_id",
            &[&datasets, &sequences],
        )
        .map_err(unavailable)?;
    Ok(found.iter().map(assessment_of).collect())
}

fn assessment_of(row: &postgres::Row) -> Assessment {
    Assessment {
        dataset: row.get(0),
        sequence: row.get::<_, i64>(1) as u64,
        row_key: row.get(2),
        version: row.get::<_, i64>(3) as u64,
        state: i32::from(row.get::<_, i16>(4)),
        reasons: row
            .get::<_, Vec<i16>>(5)
            .into_iter()
            .map(i32::from)
            .collect(),
        by_instance: row.get(6),
        at_ns: row.get(7),
    }
}

fn amendment_of(row: &postgres::Row) -> Result<ClosedDayAmendment> {
    let body: Option<Vec<u8>> = row.get(2);
    Ok(ClosedDayAmendment {
        dataset: row.get(0),
        sequence: row.get::<_, i64>(1) as u64,
        row_key: row.get(5),
        closed_day: body
            .map(|body| meridian_domain::v1::DateCheck::decode(&body[..]).map_err(unreadable))
            .transpose()?,
        why: row.get(3),
        at_ns: row.get(4),
    })
}

/// Each subject's last sequence in the dataset, for a whole batch in one
/// look (ruled 2026-11-10), by `lake_row_subject_sequence` (migration 13):
/// the top of each subject's own entries, one probe a subject. The subject
/// is named as that index keys it, `subject || ''`, which no other read
/// names, so a read of the latest is never planned on it.
fn previous_of_each<'a>(
    client: &mut impl GenericClient,
    dataset: &str,
    lineage: &[String],
    rows: impl IntoIterator<Item = &'a Observation>,
) -> Result<BTreeMap<(i16, String), u64>> {
    let asked: std::collections::BTreeSet<(i16, String)> = rows
        .into_iter()
        .map(|row| (row.data_type().code(), row.subject().to_string()))
        .collect();
    let (types, subjects): (Vec<i16>, Vec<String>) = asked.into_iter().unzip();
    let found = client
        .query(
            "SELECT k.data_type, k.subject, r.sequence
               FROM unnest($2::smallint[], $3::text[]) AS k(data_type, subject)
              CROSS JOIN LATERAL (
                    SELECT sequence FROM lake_row
                     WHERE dataset = $1 AND data_type = k.data_type
                       AND (subject || '') = k.subject
                       AND (partition = ANY($4) OR partition IS NULL)
                     ORDER BY sequence DESC LIMIT 1) AS r",
            &[&dataset, &types, &subjects, &lineage],
        )
        .map_err(unavailable)?;
    Ok(found
        .iter()
        .map(|row| ((row.get(0), row.get(1)), row.get::<_, i64>(2) as u64))
        .collect())
}

/// The batch's rows written in one COPY (ruled 2026-11-10), rather than one
/// INSERT a row: what each row keeps is unchanged. COPY's binary rows are
/// sent a few KiB at a time, so no connection keeps a buffer the size of a
/// batch, as a multi-row INSERT's one message would have it keep.
fn insert_all(
    tx: &mut Transaction<'_>,
    dataset: &str,
    partition: &str,
    anchors: &std::collections::HashMap<(i16, String), u16>,
    rows: &[Observation],
    epoch: u64,
) -> Result<()> {
    use postgres::binary_copy::BinaryCopyInWriter;
    use postgres::types::Type;

    if rows.is_empty() {
        return Ok(());
    }
    let sink = tx
        .copy_in(
            "COPY lake_row
                  (dataset, sequence, data_type, row_key, version, subject, subjects, kind,
                   interval_ns, venue_id, valid_from_ns, valid_until_ns, business_date,
                   recorded_at_ns, previous_sequence, unconverted, body, closed_reason,
                   latest_key, quality, expires, listed_type, published_at_ns, epoch, digest,
                   partition, anchor)
             FROM STDIN (FORMAT binary)",
        )
        .map_err(unavailable)?;
    let types = [
        Type::TEXT,
        Type::INT8,
        Type::INT2,
        Type::TEXT,
        Type::INT8,
        Type::TEXT,
        Type::TEXT_ARRAY,
        Type::INT2,
        Type::INT8,
        Type::TEXT,
        Type::INT8,
        Type::INT8,
        Type::DATE,
        Type::INT8,
        Type::INT8,
        Type::BOOL,
        Type::BYTEA,
        Type::INT2,
        Type::TEXT,
        Type::INT2,
        Type::DATE,
        Type::INT2,
        Type::INT8,
        Type::INT8,
        Type::BYTEA,
        Type::TEXT,
        Type::INT4,
    ];
    let mut writer = BinaryCopyInWriter::new(sink, &types);
    let epoch = epoch as i64;
    for row in rows {
        let meta = row.meta();
        let date = pg_date(&meta.business_date)?;
        // A series row's expiry and listed type (migration 7); none for any
        // other.
        let listing = row.listing();
        let expires = match listing.as_ref().and_then(|(expires, _)| expires.as_deref()) {
            Some(text) => pg_date(text)?,
            None => None,
        };
        let listed_type: Option<i16> = listing.map(|(_, kind)| kind as i16);
        // Its digest, kept beside it (step 3b, integrity at rest).
        let body = row.encode();
        let digest = meridian_changes::integrity::digest(&body);
        let anchor = i32::from(
            anchors
                .get(&(row.data_type().code(), meta.row_key.clone()))
                .copied()
                .unwrap_or_else(|| crate::range::hash(row.subject())),
        );
        writer
            .write(&[
                &dataset,
                &(meta.sequence as i64),
                &row.data_type().code(),
                &meta.row_key,
                &(meta.version as i64),
                &row.subject(),
                &row.subjects(),
                &(row.kind() as i16),
                &row.interval_ns(),
                &row.venue(),
                &meta.valid_from_ns,
                &meta.valid_until_ns,
                &date,
                &meta.recorded_at_ns,
                &(meta.previous_sequence as i64),
                &!meta.unconverted.is_empty(),
                &body,
                &closed_reason(meta.closed_day.as_ref()),
                &row.latest_key(),
                &(meta.quality as i16),
                &expires,
                &listed_type,
                // A rate's published time, its versions' order in force
                // (ruling 1006 (b); migration 8).
                &crate::store::published_order(row),
                &epoch,
                &digest,
                &partition,
                &anchor,
            ])
            .map_err(unavailable)?;
    }
    writer.finish().map_err(unavailable)?;
    Ok(())
}

/// A plain date (YYYY-MM-DD) as COPY's binary DATE takes it; none where the
/// text is empty. A date that does not read is refused, as Postgres refused
/// it read from its text before.
fn pg_date(text: &str) -> Result<Option<PgDate>> {
    if text.is_empty() {
        return Ok(None);
    }
    let date = Date::parse(text).map_err(|_| {
        StoreError::Unavailable(format!(
            "db error: ERROR: invalid input syntax for type date: {text:?}"
        ))
    })?;
    // Postgres counts a DATE's days from 2000-01-01, 10,957 days after 1970's.
    Ok(Some(PgDate((date.days_since_epoch() - 10_957) as i32)))
}

/// A DATE in Postgres's binary form: days since 2000-01-01.
#[derive(Debug, Clone, Copy)]
struct PgDate(i32);

impl postgres::types::ToSql for PgDate {
    fn to_sql(
        &self,
        _: &postgres::types::Type,
        out: &mut postgres::types::private::BytesMut,
    ) -> std::result::Result<postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(postgres::types::IsNull::No)
    }

    postgres::types::accepts!(DATE);
    postgres::types::to_sql_checked!();
}

/// A read of the latest, chosen in SQL (found on dev 2026-10-26): of the
/// rows the read would load, each row key at its version in force, then per
/// subject, dataset, kind, venue, length and `latest_key` the latest by
/// valid time and sequence, and the latest of those not invalid -- its own
/// state or an assessment by the cut-off (ruling 619) -- so the read's own
/// choice, made again over these, is the one it makes over every row. A
/// row without a `latest_key` is a key of its own.
///
/// Served by an index, never a scan of a busy subject's history (ruling
/// 770; C3 part 2's bench: 5.1 s at 400,000 rows of one underlying). The
/// keys a subject holds are found by skipping through `lake_row_latest`,
/// one probe a key, and each key's latest -- and latest not invalid -- is
/// the first row in force down its own entries. A row naming an asked
/// subject after its first is found by `lake_row_by_later_subjects` and
/// chosen as before; a row not yet given its key (`lake_row_unkeyed`) is
/// one of its own. "In force" is the same test the whole read applies: the
/// latest version of its row key among the rows the read would load, a
/// rate's by published time ([`LATEST_BY_PUBLISHED`]). Each part is written
/// so a table without statistics yet (a fresh deployment, the gate's) is
/// read by the same indexes.
static LATEST: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| latest(false, false));

/// [`LATEST`] for rates (ruling 1006 (b)): a row key's version in force is
/// its latest by published time, then by version
/// ([`crate::store::force_order`]), read from `lake_row.published_at_ns`
/// (migration 8), so a late-arriving older publication never takes force.
/// A rate row not yet given its published time orders first.
static LATEST_BY_PUBLISHED: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| latest(true, false));

/// [`LATEST`] now, unwindowed, from `lake_latest` once it holds every row
/// key (step 3d; section 6.2): each key's version in force is its row
/// there, a rate's by published time too, so no key's versions are read to
/// choose it, and the months of a long history are not walked.
static LATEST_NOW: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| latest(false, true));

/// `$11`: the partitions of the read's datasets, every range of each
/// ([`partitions_of`]), so each read reads only its datasets' tables; a row
/// kept before 3d names none.
const PRUNED_R: &str = "(r.partition = ANY($11) OR r.partition IS NULL)";

fn latest(by_published: bool, from_latest: bool) -> String {
    // The read's own conditions on a row, as the whole read applies them.
    let window = |a: &str| {
        format!(
            "{a}.recorded_at_ns <= $6
             AND ($7::text IS NULL OR {a}.business_date = $7::text::date)
             AND {a}.valid_from_ns >= $8 AND {a}.valid_from_ns < $9 AND {a}.valid_from_ns <= $10
             AND ({a}.partition = ANY($11) OR {a}.partition IS NULL)"
        )
    };
    let narrowed = |a: &str| {
        format!(
            "{a}.data_type = $3
             AND (cardinality($4::smallint[]) = 0 OR {a}.kind = ANY($4))
             AND ($5::bigint = 0 OR {a}.interval_ns = $5)
             AND {}",
            window(a)
        )
    };
    // A scalar subquery, never a join: each row's own key bound, so the
    // planner reads its row key's versions by `lake_row_version` whatever
    // the statistics say (a fresh table's had it scan the dataset a row).
    let in_force = if by_published {
        format!(
            "r.version = (SELECT v.version FROM lake_row v
                           WHERE v.dataset = r.dataset AND v.data_type = r.data_type
                             AND v.row_key = r.row_key
                             AND v.subjects && $2::text[] AND {}
                           ORDER BY COALESCE(v.published_at_ns, 0) DESC, v.version DESC
                           LIMIT 1)",
            narrowed("v")
        )
    } else {
        format!(
            "r.version = (SELECT max(v.version) FROM lake_row v
                           WHERE v.dataset = r.dataset AND v.data_type = r.data_type
                             AND v.row_key = r.row_key
                             AND v.subjects && $2::text[] AND {})",
            narrowed("v")
        )
    };
    let invalid = "(COALESCE(r.quality, 0) = 3
          OR EXISTS (SELECT 1 FROM lake_quality_assessment a
                      WHERE a.dataset = r.dataset AND a.sequence = r.sequence
                        AND a.row_key = r.row_key AND a.state = 3 AND a.at_ns <= $6))";
    // A row's place: its range (one kept before 3d its dataset's), its
    // sequence, its key and its valid time, which finds its month.
    let place = |a: &str| {
        format!(
            "coalesce({a}.partition, {a}.dataset) AS partition, {a}.sequence, {a}.row_key, \
             {a}.valid_from_ns"
        )
    };
    let down_the_key = |also: &str| {
        if from_latest {
            // `lake_latest`: one row a key, its version in force.
            let invalid = "(COALESCE(l.quality, 0) = 3
                  OR EXISTS (SELECT 1 FROM lake_quality_assessment a
                              WHERE a.dataset = l.dataset AND a.sequence = l.force_sequence
                                AND a.row_key = l.row_key AND a.state = 3))";
            let also = if also.is_empty() {
                String::new()
            } else {
                format!("AND NOT {invalid}")
            };
            format!(
                "(SELECT l.force_partition AS partition, l.force_sequence AS sequence,
                         l.row_key, l.force_valid_from AS valid_from_ns
                    FROM lake_latest l
                   WHERE l.dataset = k.dataset AND l.data_type = $3 AND l.subject = k.subject
                     AND l.kind = k.kind AND l.venue_id = k.venue_id
                     AND l.interval_ns = k.interval_ns AND l.latest_key = k.latest_key {also}
                   ORDER BY l.force_valid_from DESC, l.force_sequence DESC
                   LIMIT 1)"
            )
        } else {
            format!(
                "(SELECT {} FROM lake_row r
                   WHERE r.dataset = k.dataset AND r.data_type = $3 AND r.subject = k.subject
                     AND r.kind = k.kind AND r.venue_id = k.venue_id
                     AND r.interval_ns = k.interval_ns AND r.latest_key = k.latest_key
                     AND {} AND {in_force} {also}
                   ORDER BY r.valid_from_ns DESC, r.sequence DESC
                   LIMIT 1)",
                place("r"),
                window("r")
            )
        }
    };
    // The next key of a dataset's subject past `after`, by the index's order.
    let next_key = |dataset: &str, subject: &str, after: &str| {
        if from_latest {
            format!(
                "SELECT l.dataset, l.subject, l.kind, l.venue_id, l.interval_ns, l.latest_key
                   FROM lake_latest l
                  WHERE l.dataset = {dataset} AND l.data_type = $3 AND l.subject = {subject}
                    AND {}
                  ORDER BY l.kind, l.venue_id, l.interval_ns, l.latest_key
                  LIMIT 1",
                after.replace("r.", "l.")
            )
        } else {
            format!(
                "SELECT r.dataset, r.subject, r.kind, r.venue_id, r.interval_ns, r.latest_key
                   FROM lake_row r
                  WHERE r.dataset = {dataset} AND r.data_type = $3 AND r.subject = {subject}
                    AND {after} AND {PRUNED_R}
                  ORDER BY r.kind, r.venue_id, r.interval_ns, r.latest_key
                  LIMIT 1"
            )
        }
    };
    let invalid_valid = format!("AND NOT {invalid}");
    format!(
        "
WITH RECURSIVE keys (dataset, subject, kind, venue_id, interval_ns, latest_key) AS (
    SELECT first.*
      FROM (SELECT DISTINCT unnest($1::text[])) AS d (dataset)
     CROSS JOIN (SELECT DISTINCT unnest($2::text[])) AS s (subject)
     CROSS JOIN LATERAL ({first}) AS first
  UNION ALL
    SELECT next.*
      FROM keys k
     CROSS JOIN LATERAL ({next}) AS next
),
-- Found by the later subjects' index alone: the datasets and the data type
-- asked are kept apart, so no index they lead is scanned beside it.
named_later AS MATERIALIZED (
    SELECT r.dataset, r.data_type, {place_r}, r.subject, r.kind, r.venue_id,
           r.interval_ns, r.latest_key, {invalid} AS invalid
      FROM lake_row r
     WHERE (r.subjects[2:]) && $2::text[]
       AND NOT (r.subject = ANY($2)) AND r.latest_key IS NOT NULL
       AND (cardinality($4::smallint[]) = 0 OR r.kind = ANY($4))
       AND ($5::bigint = 0 OR r.interval_ns = $5)
       AND {window_r} AND {in_force}
),
later AS (
    SELECT * FROM named_later WHERE dataset = ANY($1) AND data_type = $3
),
chosen AS (
    SELECT k.dataset, c.partition, c.sequence, c.row_key, c.valid_from_ns
      FROM keys k
     CROSS JOIN LATERAL ({latest} UNION ALL {latest_valid}) AS c
     WHERE (cardinality($4::smallint[]) = 0 OR k.kind = ANY($4))
       AND ($5::bigint = 0 OR k.interval_ns = $5)
  UNION ALL
    SELECT r.dataset, {place_r}
      FROM lake_row r
     WHERE r.dataset = ANY($1) AND r.latest_key IS NULL AND r.subjects && $2::text[]
       AND {narrowed_r} AND {in_force}
  UNION ALL
    (SELECT DISTINCT ON (dataset, subject, kind, venue_id, interval_ns, latest_key)
            dataset, partition, sequence, row_key, valid_from_ns
       FROM later
      ORDER BY dataset, subject, kind, venue_id, interval_ns, latest_key,
               valid_from_ns DESC, sequence DESC)
  UNION ALL
    (SELECT DISTINCT ON (dataset, subject, kind, venue_id, interval_ns, latest_key)
            dataset, partition, sequence, row_key, valid_from_ns
       FROM later
      WHERE NOT invalid
      ORDER BY dataset, subject, kind, venue_id, interval_ns, latest_key,
               valid_from_ns DESC, sequence DESC)
)
-- Each chosen row fetched by its own index probe, its dataset and sequence,
-- in its own month: driven by the few rows chosen, never by the range's
-- every row (step 3d: a new month's table has no statistics yet, and a
-- join the planner chose by them read the range whole, a row at a time,
-- against every row chosen).
SELECT r.body FROM (SELECT DISTINCT dataset, partition, sequence, row_key, valid_from_ns
                      FROM chosen) c
 CROSS JOIN LATERAL (
    SELECT f.dataset, f.sequence, f.body FROM lake_row f
     WHERE f.dataset = c.dataset AND f.sequence = c.sequence
       AND f.row_key = c.row_key AND f.valid_from_ns = c.valid_from_ns
       AND coalesce(f.partition, f.dataset) = c.partition
       AND (f.partition = ANY($11) OR f.partition IS NULL){within}) r
 ORDER BY r.dataset, r.sequence",
        within = if from_latest {
            // Chosen from `lake_latest`, now and unwindowed.
            ""
        } else {
            // Every row chosen is within the read's window: named to the
            // fetch too, so the months after it are not locked (v31a.17).
            " AND f.valid_from_ns >= $8 AND f.valid_from_ns < $9 AND f.valid_from_ns <= $10"
        },
        first = next_key("d.dataset", "s.subject", "r.latest_key IS NOT NULL"),
        next = next_key(
            "k.dataset",
            "k.subject",
            "(r.kind, r.venue_id, r.interval_ns, r.latest_key)
                 > (k.kind, k.venue_id, k.interval_ns, k.latest_key)"
        ),
        latest = down_the_key(""),
        latest_valid = down_the_key(&invalid_valid),
        narrowed_r = narrowed("r"),
        window_r = window("r"),
        place_r = place("r"),
    )
}

/// Whether the row `r` is no longer its row key's version in force (ruling
/// 1006 (b)): a version of its key is kept that a default read would serve
/// in its place -- later by published time, then by version, for a rate;
/// later by version for any other data type, whose `published_at_ns` is
/// NULL ([`crate::store::force_order`]; migration 8). Read by
/// `lake_row_version`, a key's few versions; what every count of rows in
/// force tests a counted row by.
const SUPERSEDED: &str = "EXISTS (
    SELECT 1 FROM lake_row n
     WHERE n.dataset = r.dataset AND n.data_type = r.data_type AND n.row_key = r.row_key
       AND (COALESCE(n.published_at_ns, 0), n.version)
           > (COALESCE(r.published_at_ns, 0), r.version))";

/// [`SUPERSEDED`] now, from `lake_latest` once it holds every key (step 3d):
/// one probe of the key's own row, never its versions in every month.
const SUPERSEDED_NOW: &str = "NOT EXISTS (
    SELECT 1 FROM lake_latest l
     WHERE l.dataset = r.dataset AND l.data_type = r.data_type AND l.row_key = r.row_key
       AND l.force_version = r.version)";

/// Whether the row `r` is its row key's version in force, from
/// `lake_latest`: [`SUPERSEDED_NOW`]'s negation, written as the `EXISTS` it
/// is. `NOT` over [`SUPERSEDED_NOW`] was `NOT NOT EXISTS`, which the planner
/// cannot turn into a join: it probed `lake_latest` once for each row tested
/// (dev, 2026-12-09: 495,104 unconverted versions probed to count 688 rows in
/// force, past the serving session's 5 s).
const IN_FORCE_NOW: &str = "EXISTS (
    SELECT 1 FROM lake_latest l
     WHERE l.dataset = r.dataset AND l.data_type = r.data_type AND l.row_key = r.row_key
       AND l.force_version = r.version)";

/// The rows of `lake_row` that pass `filter`, as what follows `FROM`, named
/// `r` and holding `columns`; and the test that leaves those that are their
/// row keys' versions in force, as what follows `WHERE`: `superseded` being
/// [`SUPERSEDED`] or [`SUPERSEDED_NOW`].
///
/// With [`SUPERSEDED_NOW`] the rows are read by `filter` alone, behind
/// `OFFSET 0`, and what was read is tested by [`IN_FORCE_NOW`], one join
/// with `lake_latest` (k2 item 6; review finding F5: never `NOT` over
/// [`SUPERSEDED_NOW`], a SubPlan a row). `OFFSET 0` keeps the planner from
/// weighing that join against every month table and each of its indexes: on
/// the development deployment, 2026-12-09, with 1,608 month tables, the
/// `EXISTS` beside the scan planned in 4.5 to 6 s on a warm session, every
/// time it ran, under the serving session's 5 s; behind `OFFSET 0` it plans
/// in 0.1 to 0.2 s, as the scan alone does. It spools nothing, as a
/// materialized CTE would.
fn in_force_rows(columns: &str, filter: &str, superseded: &str) -> (String, String) {
    if superseded == SUPERSEDED_NOW {
        (
            format!("(SELECT {columns} FROM lake_row WHERE {filter} OFFSET 0) r"),
            IN_FORCE_NOW.to_string(),
        )
    } else {
        (
            "lake_row r".to_string(),
            format!("r.{filter} AND NOT {superseded}"),
        )
    }
}

/// The count of each dataset's rows carrying a value as reported and in
/// force ([`Store::unconverted_counts`]), `superseded` being [`SUPERSEDED`]
/// or [`SUPERSEDED_NOW`]; the latter tested as [`IN_FORCE_NOW`], a join
/// ([`in_force_rows`]). It names no range and no month, so its plan holds
/// every month table the lake keeps, and it reads every unconverted version
/// kept: a join costs less, and bounds nothing (the catalogue's figures do,
/// M4 section 6). Over `several` databases, the count of each range's
/// ([`counted`]).
fn unconverted_counts_statement(superseded: &str, several: bool) -> String {
    let columns = "dataset, data_type, row_key, version";
    let (rows, in_force) = if several {
        in_force_rows(&format!("{columns}, partition"), "unconverted", superseded)
    } else {
        in_force_rows(columns, "unconverted", superseded)
    };
    let of = counted::of_row(several);
    format!(
        "SELECT {of}, count(*) FROM {rows}
          WHERE {in_force}
          GROUP BY {of}"
    )
}

/// The count of each dataset's rows flagged on a closed day and in force
/// ([`Store::closed_day_counts`]), `superseded` being [`SUPERSEDED`] or
/// [`SUPERSEDED_NOW`]. Each row's flag as known now: its latest re-check,
/// else the reason it was recorded with. Only a row recorded flagged
/// (lake_row_closed, migration 6) or re-checked since (lake_closed_day) can
/// count, so only those are read, never every row kept (ruling 816); each
/// while it is its row key's version in force (ruling 1006 (c)). Over
/// `several` databases, the count of each range's ([`counted`]).
fn closed_day_counts_statement(superseded: &str, several: bool) -> String {
    let columns = "dataset, data_type, row_key, version, sequence, closed_reason";
    let (flagged, in_force) = if several {
        let columns = format!("{columns}, partition");
        in_force_rows(&columns, "closed_reason <> 0", superseded)
    } else {
        in_force_rows(columns, "closed_reason <> 0", superseded)
    };
    let of = counted::of_row(several);
    let named = if several { " AS dataset" } else { "" };
    // The re-checks of rows recorded unflagged and in force: once
    // `lake_latest` holds every key (step 3d), each found by its key's
    // row there, and its row read in its own range's month alone.
    let rechecked = if superseded == SUPERSEDED_NOW {
        let of = if several {
            counted::of_latest(several)
        } else {
            "c.dataset"
        };
        format!(
            "(SELECT DISTINCT ON (c.dataset, c.sequence, c.row_key) {of}, c.reason
            FROM lake_closed_day c
            JOIN lake_latest l ON l.dataset = c.dataset AND l.force_sequence = c.sequence
                              AND l.row_key = coalesce(c.row_key, l.row_key)
           CROSS JOIN LATERAL (
                 SELECT 1 FROM lake_row r
                  WHERE r.partition = l.force_partition
                    AND r.valid_from_ns = l.force_valid_from
                    AND r.dataset = l.dataset AND r.sequence = l.force_sequence
                    AND r.row_key = l.row_key AND r.closed_reason = 0
                  LIMIT 1) r
           ORDER BY c.dataset, c.sequence, c.row_key, c.amendment_id DESC)"
        )
    } else {
        let of = if several { of } else { "c.dataset" };
        format!(
            "(SELECT DISTINCT ON (r.dataset, r.sequence, r.row_key) {of}, c.reason
                FROM lake_closed_day c
                JOIN lake_row r ON r.dataset = c.dataset AND r.sequence = c.sequence
                               AND coalesce(c.row_key, r.row_key) = r.row_key
               WHERE r.closed_reason = 0 AND NOT {superseded}
               ORDER BY r.dataset, r.sequence, r.row_key, c.amendment_id DESC)"
        )
    };
    format!(
        "SELECT dataset,
            count(*) FILTER (WHERE reason IN (1, 2)),
            count(*) FILTER (WHERE reason = 3)
       FROM (
            SELECT {of}{named}, coalesce(a.reason, r.closed_reason) AS reason
              FROM {flagged}
              LEFT JOIN LATERAL (
                   SELECT c.reason FROM lake_closed_day c
                    WHERE c.dataset = r.dataset AND c.sequence = r.sequence
                      AND coalesce(c.row_key, r.row_key) = r.row_key
                    ORDER BY c.amendment_id DESC LIMIT 1) a ON true
             WHERE {in_force}
            UNION ALL
            {rechecked}
       ) flagged
      GROUP BY dataset"
    )
}

/// How many rows a backfill of `latest_key` and `quality` reads at a time.
const BACKFILL_BATCH: i64 = 2000;

/// Fill in `latest_key` and `quality` where a row has none (migration 4):
/// read from its own body, batch by batch, each its own transaction, so a
/// large lake is never locked whole. A row whose body does not read is
/// passed over, a key of its own as before. Run by `migrate`, every time,
/// so a row a release before this recorded during a rolling upgrade is
/// filled in by the next.
fn backfill_latest_keys(conn: &mut Connection) -> Result<u64> {
    let mut after: (String, i64) = (String::new(), 0);
    let mut filled = 0u64;
    loop {
        let batch = transaction::write(conn, unavailable, |tx| {
            let rows = tx
                .query(
                    "SELECT dataset, sequence, data_type, body FROM lake_row
                  WHERE (dataset, sequence) > ($1, $2) AND latest_key IS NULL
                  ORDER BY dataset, sequence
                  LIMIT $3",
                    &[&after.0, &after.1, &BACKFILL_BATCH],
                )
                .map_err(unavailable)?;
            let Some(last) = rows.last() else {
                return Ok(None);
            };
            after = (last.get(0), last.get(1));
            let (mut datasets, mut sequences, mut keys, mut states) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for row in &rows {
                let code: i16 = row.get(2);
                let body: Vec<u8> = row.get(3);
                let Some(observation) = crate::row::DataType::from_code(code)
                    .and_then(|data_type| Observation::decode(data_type, &body).ok())
                else {
                    continue;
                };
                datasets.push(row.get::<_, String>(0));
                sequences.push(row.get::<_, i64>(1));
                keys.push(observation.latest_key());
                states.push(observation.meta().quality as i16);
            }
            tx.execute(
                "UPDATE lake_row r SET latest_key = f.latest_key, quality = f.quality
                   FROM unnest($1::text[], $2::bigint[], $3::text[], $4::smallint[])
                        AS f(dataset, sequence, latest_key, quality)
                  WHERE r.dataset = f.dataset AND r.sequence = f.sequence",
                &[&datasets, &sequences, &keys, &states],
            )
            .map_err(unavailable)
            .map(Some)
        })?;
        let Some(batch) = batch else {
            break;
        };
        filled += batch;
        // Progress, batch by batch (as the listing's backfill logs it).
        tracing::info!(
            filled,
            "rows given the key their latest is chosen by so far"
        );
    }
    Ok(filled)
}

/// Fill in `expires` and `listed_type` where a series row has neither
/// (migration 7): read from its own body, batch by batch as
/// [`backfill_latest_keys`] does, by `lake_row_unlisted`. A row whose body
/// does not read is passed over, and read whole by an expirations read as
/// before. Run by `migrate`, every time.
fn backfill_listing(conn: &mut Connection) -> Result<u64> {
    let mut after: (String, i64) = (String::new(), 0);
    let mut filled = 0u64;
    loop {
        let batch = transaction::write(conn, unavailable, |tx| {
            let rows = tx
                .query(
                    "SELECT dataset, sequence, body FROM lake_row
                  WHERE (dataset, sequence) > ($1, $2)
                    AND data_type = 9 AND listed_type IS NULL
                  ORDER BY dataset, sequence
                  LIMIT $3",
                    &[&after.0, &after.1, &BACKFILL_BATCH],
                )
                .map_err(unavailable)?;
            let Some(last) = rows.last() else {
                return Ok(None);
            };
            after = (last.get(0), last.get(1));
            let (mut datasets, mut sequences, mut expiries, mut types) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for row in &rows {
                let body: Vec<u8> = row.get(2);
                let Some((expires, kind)) = Observation::decode(DataType::Series, &body)
                    .ok()
                    .and_then(|observation| observation.listing())
                else {
                    continue;
                };
                datasets.push(row.get::<_, String>(0));
                sequences.push(row.get::<_, i64>(1));
                expiries.push(expires);
                types.push(kind as i16);
            }
            tx.execute(
                "UPDATE lake_row r SET expires = f.expires::date, listed_type = f.listed_type
                   FROM unnest($1::text[], $2::bigint[], $3::text[], $4::smallint[])
                        AS f(dataset, sequence, expires, listed_type)
                  WHERE r.dataset = f.dataset AND r.sequence = f.sequence",
                &[&datasets, &sequences, &expiries, &types],
            )
            .map_err(unavailable)
            .map(Some)
        })?;
        let Some(batch) = batch else {
            break;
        };
        filled += batch;
        // Progress, batch by batch, so a large lake's first migrate after
        // migration 7 says how far it has come.
        tracing::info!(
            filled,
            "series rows given their expiry and listed type so far"
        );
    }
    Ok(filled)
}

/// Fill in `published_at_ns` where a rate row has none (migration 8; ruling
/// 1006 (b)): its published time, read from its own body, batch by batch
/// as [`backfill_latest_keys`] does, by `lake_row_unpublished`. A row whose
/// body does not read is passed over, ordered first among its key's
/// versions. Run by `migrate`, every time.
fn backfill_published(conn: &mut Connection) -> Result<u64> {
    let mut after: (String, i64) = (String::new(), 0);
    let mut filled = 0u64;
    loop {
        let batch = transaction::write(conn, unavailable, |tx| {
            let rows = tx
                .query(
                    "SELECT dataset, sequence, body FROM lake_row
                  WHERE (dataset, sequence) > ($1, $2)
                    AND data_type = 6 AND published_at_ns IS NULL
                  ORDER BY dataset, sequence
                  LIMIT $3",
                    &[&after.0, &after.1, &BACKFILL_BATCH],
                )
                .map_err(unavailable)?;
            let Some(last) = rows.last() else {
                return Ok(None);
            };
            after = (last.get(0), last.get(1));
            let (mut datasets, mut sequences, mut published) = (Vec::new(), Vec::new(), Vec::new());
            for row in &rows {
                let body: Vec<u8> = row.get(2);
                let Some(at) = Observation::decode(DataType::Rate, &body)
                    .ok()
                    .and_then(|observation| crate::store::published_order(&observation))
                else {
                    continue;
                };
                datasets.push(row.get::<_, String>(0));
                sequences.push(row.get::<_, i64>(1));
                published.push(at);
            }
            tx.execute(
                "UPDATE lake_row r SET published_at_ns = f.published_at_ns
                   FROM unnest($1::text[], $2::bigint[], $3::bigint[])
                        AS f(dataset, sequence, published_at_ns)
                  WHERE r.dataset = f.dataset AND r.sequence = f.sequence",
                &[&datasets, &sequences, &published],
            )
            .map_err(unavailable)
            .map(Some)
        })?;
        let Some(batch) = batch else {
            break;
        };
        filled += batch;
        tracing::info!(filled, "rate rows given their published time so far");
    }
    Ok(filled)
}

/// The lake's listing, from `lake_row_listing` alone (contract v28, amended
/// 2026-10-28; ruling 856): each series row key's version in force by the
/// cut-off -- its latest version recorded by then, as every read takes it --
/// left out where its effective state is invalid, its own or an assessment's
/// by then (ruling 619). A body is read only for a row not yet given its
/// listing (one a release before migration 7 recorded during a rolling
/// upgrade), which is decoded as before.
///
/// Read per underlying and dataset, each in the index's own order, so a row
/// key's versions come newest first with no sort (found 2026-10-30: dev's
/// chains are re-listed each pass, several versions a series; one query
/// over every underlying and dataset asked sorted every version). Measured
/// on core's bench after VACUUM ANALYZE, the median of 15: 1,440 series at
/// one version 10.9 ms before, 0.8 ms now; at ten versions 7.4 ms before,
/// 3.5 ms now. A skip scan taking only each key's latest was slower at both
/// (8.7 and 11.9 ms), one probe a key costing more than the versions it
/// skips at the counts dev holds.
const LISTING: &str = "
SELECT r.dataset, r.latest_key, r.expires::text, r.listed_type,
       CASE WHEN r.listed_type IS NULL OR r.latest_key IS NULL
            THEN (SELECT b.body FROM lake_row b
                   WHERE b.dataset = r.dataset AND b.sequence = r.sequence
                     AND b.row_key = r.row_key
                     AND (b.partition = ANY($4) OR b.partition IS NULL)) END
  FROM (SELECT DISTINCT unnest($2::text[])) AS s (subject)
 CROSS JOIN (SELECT DISTINCT unnest($1::text[])) AS d (dataset)
 CROSS JOIN LATERAL (
    SELECT DISTINCT ON (l.row_key)
           l.dataset, l.sequence, l.row_key, l.latest_key, l.expires, l.listed_type, l.quality
      FROM lake_row l
     WHERE l.data_type = 9 AND l.subject = s.subject AND l.dataset = d.dataset
       AND (l.partition = ANY($4) OR l.partition IS NULL)
       AND l.recorded_at_ns <= $3
     ORDER BY l.row_key, l.version DESC) AS r
 WHERE COALESCE(r.quality, 0) <> 3
   AND NOT EXISTS (SELECT 1 FROM lake_quality_assessment a
                    WHERE a.dataset = r.dataset AND a.sequence = r.sequence
                      AND a.row_key = r.row_key AND a.state = 3 AND a.at_ns <= $3)";

/// How many rows a read takes from the database at once, decoded and
/// handed on before the next ([`crate::store::READ_CHUNK`]).
const READ_CHUNK: i32 = crate::store::READ_CHUNK as i32;

/// A read's rows, every version the read would load, in the order
/// recorded: where every version is answered (`every_version`).
const EVERY_VERSION: &str = "
SELECT body FROM lake_row
 WHERE dataset = ANY($1) AND (partition = ANY($11) OR partition IS NULL)
   AND subjects && $2 AND data_type = $3
   AND (cardinality($4::smallint[]) = 0 OR kind = ANY($4))
   AND ($5::bigint = 0 OR interval_ns = $5)
   AND recorded_at_ns <= $6
   AND ($7::text IS NULL OR business_date = $7::text::date)
   AND valid_from_ns >= $8 AND valid_from_ns < $9 AND valid_from_ns <= $10
 ORDER BY dataset, sequence";

/// A read's rows, each row key at its version in force among those the read
/// would load: its latest by published time, then by version
/// ([`crate::store::force_order`]; `lake_row.published_at_ns`, which only a
/// rate's row carries), as `as_of` chooses of every version. Chosen by the
/// database from the keys' columns, the bodies read only of the rows in
/// force (found on dev 2026-11-09: a chain's statistics over its dates, 49,412
/// rows in force of 358,688 versions, every version read and decoded to
/// choose them, a page at a time, took the lake past its 1 GiB twice).
/// Each row in force is chosen within the read's window and fetched by its
/// own place. The window is named to the fetch too (v31a.17, the lake's
/// lock budget): every row chosen is within it, and named only by the rows
/// chosen, the fetch ruled no month out before it ran and locked every
/// month its datasets keep -- 5,043 locks to read one month of thirty years.
const IN_FORCE: &str = "
SELECT r.body FROM lake_row r
  JOIN (SELECT DISTINCT ON (dataset, row_key) dataset, sequence, row_key, valid_from_ns
          FROM lake_row
         WHERE dataset = ANY($1) AND (partition = ANY($11) OR partition IS NULL)
           AND subjects && $2 AND data_type = $3
           AND (cardinality($4::smallint[]) = 0 OR kind = ANY($4))
           AND ($5::bigint = 0 OR interval_ns = $5)
           AND recorded_at_ns <= $6
           AND ($7::text IS NULL OR business_date = $7::text::date)
           AND valid_from_ns >= $8 AND valid_from_ns < $9 AND valid_from_ns <= $10
         ORDER BY dataset, row_key, COALESCE(published_at_ns, 0) DESC, version DESC) AS f
    ON r.dataset = f.dataset AND r.sequence = f.sequence AND r.row_key = f.row_key
   AND r.valid_from_ns = f.valid_from_ns
 WHERE (r.partition = ANY($11) OR r.partition IS NULL)
   AND r.valid_from_ns >= $8 AND r.valid_from_ns < $9 AND r.valid_from_ns <= $10
 ORDER BY r.dataset, r.sequence";

/// [`IN_FORCE`] as published by a time (contract v27, W10.6): a rate's row
/// keys each at its version in force among those published by `$11`, by
/// `lake_row.published_at_ns` -- its published time, else when the lake
/// recorded it, as [`crate::read::published_at`] reads it -- then by
/// version, as [`crate::read::as_published`] chooses. Chosen by the
/// database, the bodies read only of the rows in force (found 2026-11-09:
/// every version in the read's window was read, decoded and held to
/// choose them; Treasury's par curve keeps about 100,000 rows for its one
/// subject).
const IN_FORCE_PUBLISHED: &str = "
SELECT r.body FROM lake_row r
  JOIN (SELECT DISTINCT ON (dataset, row_key) dataset, sequence, row_key, valid_from_ns
          FROM lake_row
         WHERE dataset = ANY($1) AND (partition = ANY($11) OR partition IS NULL)
           AND subjects && $2 AND data_type = $3
           AND (cardinality($4::smallint[]) = 0 OR kind = ANY($4))
           AND ($5::bigint = 0 OR interval_ns = $5)
           AND recorded_at_ns <= $6
           AND ($7::text IS NULL OR business_date = $7::text::date)
           AND valid_from_ns >= $8 AND valid_from_ns < $9 AND valid_from_ns <= $10
           AND published_at_ns <= $12
         ORDER BY dataset, row_key, published_at_ns DESC, version DESC) AS f
    ON r.dataset = f.dataset AND r.sequence = f.sequence AND r.row_key = f.row_key
   AND r.valid_from_ns = f.valid_from_ns
 WHERE (r.partition = ANY($11) OR r.partition IS NULL)
   AND r.valid_from_ns >= $8 AND r.valid_from_ns < $9 AND r.valid_from_ns <= $10
 ORDER BY r.dataset, r.sequence";

/// [`EVERY_VERSION`] a row key at a time, each key's versions together:
/// what a read as published by a time chooses from where the published
/// time is in the row's body alone (every data type but a rate), keeping
/// one row a key as it reads ([`crate::read::ByPublished`]).
const EVERY_VERSION_BY_KEY: &str = "
SELECT body FROM lake_row
 WHERE dataset = ANY($1) AND (partition = ANY($11) OR partition IS NULL)
   AND subjects && $2 AND data_type = $3
   AND (cardinality($4::smallint[]) = 0 OR kind = ANY($4))
   AND ($5::bigint = 0 OR interval_ns = $5)
   AND recorded_at_ns <= $6
   AND ($7::text IS NULL OR business_date = $7::text::date)
   AND valid_from_ns >= $8 AND valid_from_ns < $9 AND valid_from_ns <= $10
 ORDER BY dataset, row_key, version";

/// The same refusal again, for each part of a batch.
fn again(failed: &StoreError) -> StoreError {
    match failed {
        StoreError::Fenced(fenced) => StoreError::Fenced(*fenced),
        StoreError::PositionMoved(words) => StoreError::PositionMoved(words.clone()),
        StoreError::SchemaAhead(words) => StoreError::SchemaAhead(words.clone()),
        StoreError::Unavailable(words) => StoreError::Unavailable(words.clone()),
        StoreError::Unserved(words) => StoreError::Unserved(words.clone()),
        StoreError::NotOwned { partition, group } => StoreError::NotOwned {
            partition: partition.clone(),
            group: *group,
        },
        StoreError::NotThisWriters { partition, group } => StoreError::NotThisWriters {
            partition: partition.clone(),
            group: *group,
        },
        StoreError::OwnerUnread { partition, unread } => StoreError::OwnerUnread {
            partition: partition.clone(),
            unread: unread.clone(),
        },
        StoreError::Held(words) => StoreError::Held(words.clone()),
        StoreError::RecordUnread(words) => StoreError::RecordUnread(words.clone()),
        StoreError::Overloaded(words) => StoreError::Overloaded(words.clone()),
        StoreError::KeyFixed {
            data_type,
            row_key,
            field,
            words,
        } => StoreError::KeyFixed {
            data_type: *data_type,
            row_key: row_key.clone(),
            field,
            words: words.clone(),
        },
        StoreError::Invalid { field, words } => StoreError::Invalid {
            field,
            words: words.clone(),
        },
        StoreError::ShardFenced(fenced) => StoreError::ShardFenced(fenced.clone()),
        StoreError::FailedPrecondition { field, words } => StoreError::FailedPrecondition {
            field,
            words: words.clone(),
        },
    }
}

/// A row's data type and row key: what its versions are kept by.
fn key_of(row: &Observation) -> (i16, String) {
    (row.data_type().code(), row.meta().row_key.clone())
}

/// Every alias the lake keeps, replaced to the record that stays.
fn aliases_in(client: &mut impl GenericClient) -> Result<BTreeMap<String, String>> {
    Ok(client
        .query("SELECT replaced, stays FROM lake_alias", &[])
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

/// Each part's plugin shard's epoch checked in `tx` against the lake's
/// `lake_shard_fence` (step 3d, checkpoint 5, item 32), in its own
/// transaction's order: by place, the refusal of a part whose epoch is lower
/// than its shard's held; none for a part that passes or names no shard.
fn shards_checked<'a>(
    tx: &mut Transaction<'_>,
    stamps: impl Iterator<Item = Option<&'a ShardStamp>>,
) -> Result<Vec<Option<ShardFenced>>> {
    let stamps: Vec<Option<&ShardStamp>> = stamps.collect();
    if stamps.iter().all(Option::is_none) {
        return Ok(vec![None; stamps.len()]);
    }
    let checked =
        meridian_changes::shard_fence::check(tx, meridian_changes::shard_fence::LAKE, &stamps)
            .map_err(unavailable)?;
    Ok(checked
        .into_iter()
        .map(|checked| {
            checked
                .inspect_err(|fenced| {
                    tracing::warn!(
                        detail = fenced.detail(),
                        "a write refused by its shard's epoch"
                    );
                })
                .err()
        })
        .collect())
}

/// A take refused: the Lease's transitions it was sent with are below the
/// highest a take of the shard was numbered with (review c5a M2), so a
/// later take holds the Lease -- FAILED_PRECONDITION,
/// REFUSAL_REASON_SHARD_FENCED, and the sidecar gives up and exits; or its
/// transitions are past the most an epoch is (the review of v31a-core-2,
/// F1(b)), refused naming `lease_transitions`; or the shard's epoch is held
/// at the most already, so no take numbers past it (the second review,
/// finding 3): FAILED_PRECONDITION naming `shard`, the instance, the shard
/// and the epoch held, until a person resets the shard's fence.
pub(crate) fn take_refused(
    took: &meridian_domain::v1::ShardTookOver,
    taking: &meridian_changes::shard_fence::Taking,
    refused: meridian_changes::shard_fence::TakeRefused,
) -> StoreError {
    let lease_transitions = taking.lease_transitions;
    let seen = match refused {
        meridian_changes::shard_fence::TakeRefused::Behind { seen } => seen,
        meridian_changes::shard_fence::TakeRefused::Beyond => {
            tracing::warn!(
                instance = took.instance,
                shard = took.shard,
                lease_transitions,
                "a shard's take refused: its Lease's transitions are past an int32"
            );
            return StoreError::Invalid {
                field: "lease_transitions",
                words: "lease_transitions: a shard's epoch is numbered within an int32, the \
                        Lease's transitions' type, and this take's transitions are past it"
                    .into(),
            };
        }
        meridian_changes::shard_fence::TakeRefused::AtTheMost { held } => {
            tracing::error!(
                instance = took.instance,
                shard = took.shard,
                held,
                "a shard's take refused: its epoch is held at the most one is, and a person must \
                 reset its fence"
            );
            return StoreError::FailedPrecondition {
                field: "shard",
                words: format!(
                    "shard: instance {} shard {} holds epoch {held}, at or past the most a \
                     shard's epoch is ({}, an int32), so no take numbers past it; a person must \
                     reset the shard's fence",
                    took.instance,
                    took.shard,
                    meridian_changes::shard_fence::EPOCH_MOST
                ),
            };
        }
    };
    tracing::warn!(
        instance = took.instance,
        shard = took.shard,
        holder = took.holder,
        lease_transitions,
        lease_uid = taking.lease_uid,
        seen,
        "a shard's take refused: a later take of its Lease was numbered already"
    );
    StoreError::ShardFenced(ShardFenced {
        stamp: ShardStamp {
            instance: took.instance.clone(),
            shard: took.shard,
            epoch: lease_transitions,
            in_stream: 0,
            stream: 0,
        },
        held: seen,
    })
}

impl PostgresStore {
    /// [`Store::reseat_shards`], one try's time ending at `by`
    /// ([`RESEAT_TRY`]; one moment for every database of a
    /// [`crate::spread::Spread`]): no statement begun once it is used, and
    /// what is raised by then kept for the next try. Where
    /// database 0 is this one, or the only one, every shard's row is its
    /// own: nothing to raise, so no connection taken and nothing asked.
    pub(crate) fn reseat_shards_by(&self, by: std::time::Instant) -> Result<usize> {
        let Some(home) = self
            .home_of(0)
            .filter(|home| !std::ptr::eq(home.as_ref(), self))
        else {
            return Ok(0);
        };
        let used = || {
            StoreError::Unavailable(format!(
                "the plugin shards' epochs were not raised in every database within one \
                 try's {} s: what was raised is kept",
                RESEAT_TRY.as_secs()
            ))
        };
        let go_on = || meridian_clock::steady_moment() < by;
        let numbered = {
            let mut asked = home.conn_within(Some(RESEAT_CHECKOUT))?;
            if !go_on() {
                return Err(used());
            }
            meridian_changes::shard_fence::held(
                &mut *asked,
                meridian_changes::shard_fence::LAKE,
                "",
            )
            .map_err(unavailable)?
        };
        if !go_on() {
            return Err(used());
        }
        let mut conn = self.conn_within(Some(RESEAT_CHECKOUT))?;
        if !go_on() {
            return Err(used());
        }
        transaction::write(&mut conn, unavailable, |tx| {
            meridian_changes::shard_fence::seat(tx, meridian_changes::shard_fence::LAKE, &numbered)
                .map_err(unavailable)
        })
    }

    /// Each plugin shard's epoch and place as the database numbering the
    /// takes holds them -- database 0's `lake_shard_fence`, committed on the
    /// synchronous standby (review c5a2 N1, N6) -- where this store is
    /// another database's; none where it is database 0's own.
    fn numbered_shards(
        &self,
    ) -> Result<BTreeMap<(String, u32), meridian_changes::shard_fence::Held>> {
        match self.home_of(0) {
            Some(home) if !std::ptr::eq(home.as_ref(), self) => {
                meridian_changes::shard_fence::held(
                    &mut *home.conn()?,
                    meridian_changes::shard_fence::LAKE,
                    "",
                )
                .map_err(unavailable)
            }
            _ => Ok(BTreeMap::new()),
        }
    }

    /// One part recorded alone, under its plugin shard's stamp where it
    /// names one (step 3d, checkpoint 5, item 32).
    fn record_alone(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        shard: Option<&ShardStamp>,
        now_ns: i64,
    ) -> Result<Recorded> {
        self.record_together(dataset, vec![rows], &[shard.cloned()], now_ns)?
            .pop()
            .unwrap_or_else(|| Ok(Recorded::default()))
    }

    /// Batches of one dataset recorded in one transaction (step 3d, group
    /// commit; section 6.5), numbered in turn as one, each answered with what
    /// it did: the epoch checked once, every row's latest version and every
    /// subject's last sequence read in one look each, and the rows written
    /// in one INSERT (ruled 2026-11-10).
    fn record_together(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<ShardStamp>],
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        // Adopted before a connection is taken: one store never waits on
        // itself for a second (step 3a).
        self.epoch_now()?;
        self.asked_first(dataset, || {
            self.recorded_by(dataset, parts.iter().flatten())
        })?;
        let mut conn = self.conn()?;
        self.prepare(&mut conn, &[dataset])?;
        self.placed_first(&mut conn, &[dataset])?;
        // Kept to be recorded again where its transaction can be refused
        // for the months it would make (v31a.17).
        let kept = self.may_owe_months(dataset, &parts).then(|| parts.clone());
        // How long the dataset's lane was busy (step 3d; the profile's
        // advice on writer groups, approved 2026-11-14).
        let began = std::time::Instant::now();
        let (mut done, mut owed) = self.record_once(&mut conn, dataset, parts, shards, now_ns);
        if owed {
            // Refused for more month tables than its transaction makes:
            // those its rows were not placed in before it (a key anchored
            // by a subject merged into the one it now names; a range split
            // since its ranges were read). They are owed: made, a few a
            // transaction, and the batch recorded again, once, here.
            self.forget_made();
            if let Some(parts) = kept {
                (done, owed) = self.record_once(&mut conn, dataset, parts, shards, now_ns);
            }
            if owed {
                // Refused again, or not kept: for load, with a retry-after
                // ([`StoreError::on_the_bus`]). What it was owed is made
                // before the batch that asks again.
                done = Err(StoreError::Overloaded(format!(
                    "dataset {dataset}'s batch needs more month tables than one transaction \
                     makes: they are made before it; ask again in a moment"
                )));
            }
        }
        meridian_changes::busy::record(dataset, began.elapsed(), meridian_changes::now_ns());
        if done.is_err() {
            self.forget_made();
        } else {
            self.analyse_months(&mut *conn);
        }
        done
    }

    /// [`Self::record_together`]'s batch, its months made first and then
    /// its one transaction: what it did, and whether it was refused for
    /// more month tables than its transaction makes ([`Self::leaves_for`]),
    /// nothing committed.
    fn record_once(
        &self,
        conn: &mut Connection,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<ShardStamp>],
        now_ns: i64,
    ) -> (Result<Vec<Result<Recorded>>>, bool) {
        let rows = parts.iter().map(|rows| (dataset, rows.as_slice()));
        if let Err(failed) = self.months_first(conn, rows, false) {
            return (Err(failed), false);
        }
        let mut tx = match conn.transaction().map_err(unavailable) {
            Ok(tx) => tx,
            Err(failed) => return (Err(failed), false),
        };
        let mut months = MonthsMade::default();
        // Each part's plugin shard's epoch checked first, its row held for
        // the transaction (step 3d, checkpoint 5, item 32).
        let done = shards_checked(&mut tx, (0..parts.len()).map(|at| shard_at(shards, at)))
            .and_then(|fenced| {
                self.record_dataset(&mut tx, dataset, parts, &fenced, now_ns, &mut months)
            })
            .and_then(|done| tx.commit().map_err(unavailable).map(|()| done));
        let owed = done.is_err() && months.refused;
        (done, owed)
    }

    /// Whether `parts`' transaction could be refused for the month tables
    /// it would make: its rows' months, one in each range the dataset's
    /// last batch here read open, more than a transaction makes. Where no
    /// batch of the dataset has been seen, by its rows' number.
    fn may_owe_months(&self, dataset: &str, parts: &[Vec<Observation>]) -> bool {
        let most = crate::leaves::MONTHS_A_TRANSACTION;
        let rows: usize = parts.iter().map(Vec::len).sum();
        if rows <= most {
            return false;
        }
        let Some(ranges) = self
            .ranges_seen
            .lock()
            .expect("seen poisoned")
            .get(dataset)
            .map(Vec::len)
        else {
            return true;
        };
        let mut months = std::collections::BTreeSet::new();
        for row in parts.iter().flatten() {
            months.insert(crate::leaves::Month::of(row.meta().valid_from_ns));
            if months.len() * ranges.max(1) > most {
                return true;
            }
        }
        false
    }

    /// One dataset's parts recorded in `tx` (step 3d; sections 6.1 and 6.5):
    /// each part that keeps the lake's rule 5 placed row by row in the open
    /// range holding its key's anchor, and each range's rows numbered from
    /// its own head under its own lock; a part that breaks the rule refused
    /// alone. Every row key's latest version is read across the dataset's
    /// ranges in one look, and each subject's last sequence across its
    /// range's lineage.
    ///
    /// `fenced` is each part's plugin shard's check, by its place, made
    /// earlier in `tx` ([`shards_checked`]): a part refused there is refused
    /// alone here, nothing of it recorded.
    fn record_dataset(
        &self,
        tx: &mut Transaction<'_>,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        fenced: &[Option<ShardFenced>],
        now_ns: i64,
        months: &mut MonthsMade,
    ) -> Result<Vec<Result<Recorded>>> {
        lock_dataset_to_record(tx, dataset)?;
        // With several groups, each open range's row taken for the batch
        // where no move's switch holds it, with the group it names (step
        // 3d; section 6.8): a range held, or another group's, refuses only
        // the parts with rows in it.
        let (ranges, states) = if self.groups.several() {
            open_ranges_taken(tx, dataset)?
        } else {
            (open_ranges(tx, dataset)?, BTreeMap::new())
        };
        self.ranges_seen_are(dataset, &ranges);
        let from_latest = self.latest_all(tx)?;
        let latest = latest_of_each(tx, dataset, parts.iter().flatten(), from_latest)?;
        // The aliases, read only where a key is about two subjects: the one
        // it is held about, or its first row's here, and another row's.
        let mut about: std::collections::HashMap<(i16, &str), &str> =
            std::collections::HashMap::new();
        let differs = parts.iter().flatten().any(|row| {
            let key = (row.data_type().code(), row.meta().row_key.as_str());
            let first = *about.entry(key).or_insert_with(|| {
                (latest.get(&key_of(row))).map_or(row.subject(), |held| held.row.subject())
            });
            first != row.subject()
        });
        let aliases = if differs {
            aliases_in(tx)?
        } else {
            BTreeMap::new()
        };
        let refused = crate::memory::rule_five(
            &parts,
            |row| latest.get(&key_of(row)).map(|held| held.row.clone()),
            |was, is| crate::aliases::same_record(&aliases, was, is),
        );
        // Each row's range: its key's anchor's, the first version's
        // subject's hash, held across every later version. A subject's hash
        // taken once a batch.
        let mut anchors: std::collections::HashMap<(i16, String), u16> =
            std::collections::HashMap::new();
        let mut hashed: std::collections::HashMap<String, u16> = std::collections::HashMap::new();
        let mut by_range: BTreeMap<String, Vec<(usize, Vec<Observation>)>> = BTreeMap::new();
        let mut answered: Vec<Result<Recorded>> = Vec::with_capacity(parts.len());
        for (at, (rows, refused)) in parts.into_iter().zip(refused).enumerate() {
            if let Some(Some(fenced)) = fenced.get(at) {
                answered.push(Err(StoreError::ShardFenced(fenced.clone())));
                continue;
            }
            if let Some(refused) = refused {
                answered.push(Err(refused));
                continue;
            }
            answered.push(Ok(Recorded::default()));
            for row in rows {
                let key = key_of(&row);
                let anchor = *anchors.entry(key.clone()).or_insert_with(|| {
                    latest.get(&key).map_or_else(
                        || match hashed.get(row.subject()) {
                            Some(hash) => *hash,
                            None => {
                                let hash = crate::range::hash(row.subject());
                                hashed.insert(row.subject().to_string(), hash);
                                hash
                            }
                        },
                        |held| held.anchor,
                    )
                });
                let partition = crate::range::placed(dataset, &ranges, anchor).into_owned();
                let placed = by_range.entry(partition).or_default();
                match placed.last_mut() {
                    Some((last, rows)) if *last == at => rows.push(row),
                    _ => placed.push((at, vec![row])),
                }
            }
        }
        if self.groups.several() {
            self.refuse_not_ours(dataset, &states, &mut by_range, &mut answered)?;
        }
        for (partition, parts) in by_range {
            let (mut head, epoch) = self.head(tx, &partition)?;
            let lineage = lineage(tx, &partition)?;
            let previous = previous_of_each(
                tx,
                dataset,
                &lineage,
                parts.iter().flat_map(|(_, rows)| rows.iter()),
            )?;
            let (places, rows): (Vec<usize>, Vec<Vec<Observation>>) = parts.into_iter().unzip();
            let done = number_parts(
                rows,
                &mut head,
                now_ns,
                |row| latest.get(&key_of(row)).map(|held| held.row.clone()),
                |row| {
                    previous
                        .get(&(row.data_type().code(), row.subject().to_string()))
                        .copied()
                        .unwrap_or(0)
                },
            );
            let numbered: Vec<Observation> = done
                .iter()
                .flat_map(|part| part.rows.iter().cloned())
                .collect();
            self.leaves_for(tx, &partition, &numbered, months)?;
            insert_all(tx, dataset, &partition, &anchors, &numbered, epoch)?;
            // A key `lake_latest` held no version of, read under the
            // dataset's lock, is new to it: inserted, never upserted.
            keep_latest(tx, dataset, &partition, &anchors, &numbered, |key| {
                from_latest && !latest.contains_key(key)
            })?;
            // Each row numbered version 1 is a key the dataset held no
            // version of; every other replaces its key's last.
            let new_keys: u64 = done.iter().map(|part| u64::from(part.recorded)).sum();
            Self::move_head(tx, &partition, head, new_keys)?;
            for (at, part) in places.into_iter().zip(done) {
                if let Ok(answer) = &mut answered[at] {
                    answer.joined(dataset, part, &partition);
                    answer.committed_under(&partition, epoch);
                }
            }
        }
        if self.groups.several() {
            moves::say_taken_from(tx, &mut answered, (self.database, self.stream_identity()))?;
        }
        Ok(answered)
    }
}

impl PostgresStore {
    /// The parts of a batch with rows in a range a move's switch holds, or
    /// one another writer group owns, refused alone and taken out of the
    /// batch (step 3d; sections 6.7 and 6.8): held ones are tried again by
    /// the lake until the switch ends; another group's are handed to it.
    /// The member's view of each range's group is the one read here, under
    /// the range's row. Everything asked of here is refused, with nothing
    /// written, where another database that may hold a range further on does
    /// not answer.
    fn refuse_not_ours(
        &self,
        dataset: &str,
        states: &BTreeMap<String, (Option<u32>, bool, u64, bool)>,
        by_range: &mut BTreeMap<String, Vec<(usize, Vec<Observation>)>>,
        answered: &mut [Result<Recorded>],
    ) -> Result<()> {
        let mine = self.groups.mine();
        let mut refused: BTreeMap<usize, StoreError> = BTreeMap::new();
        for (partition, parts) in by_range.iter() {
            let unreached = self.writes_reach(partition).err();
            let failed = match states.get(partition) {
                _ if unreached.is_some() => unreached,
                Some((_, false, _, _)) => Some(StoreError::Held(format!(
                    "range {partition} is switching to another writer group: ask again in a moment"
                ))),
                Some((named, true, here, pointer)) => {
                    // The group by the row taken, never by this member's
                    // view read back: a read of the owners from before a
                    // switch, written between the two, set it back, and
                    // the batch went on as the owner to be fenced at the
                    // head (the review of c503f16d, finding 1). The view
                    // is only told.
                    self.groups.assign(partition, *named);
                    let group = self.named_owner(partition, *named);
                    if group != mine || self.headed_elsewhere(partition, *here)? {
                        Some(StoreError::NotOwned {
                            partition: partition.clone(),
                            group,
                        })
                    } else if *pointer {
                        // A move's pointer to this group: let go here, its
                        // open owed where it goes -- never written under
                        // (the review's C3). The part waits.
                        Some(self.let_go_held(partition))
                    } else {
                        None
                    }
                }
                // A range not begun yet: its dataset's first write.
                None => {
                    let group = self.groups.owner_by(partition, dataset);
                    (group != mine || self.headed_elsewhere(partition, 0)?).then(|| {
                        StoreError::NotOwned {
                            partition: partition.clone(),
                            group,
                        }
                    })
                }
            };
            if let Some(failed) = failed {
                for (at, _) in parts {
                    refused.entry(*at).or_insert_with(|| again(&failed));
                }
            }
        }
        if refused.is_empty() {
            return Ok(());
        }
        for parts in by_range.values_mut() {
            parts.retain(|(at, _)| !refused.contains_key(at));
        }
        by_range.retain(|_, parts| !parts.is_empty());
        for (at, failed) in refused {
            answered[at] = Err(failed);
        }
        Ok(())
    }
}

impl PostgresStore {
    /// Whether a row `r` is no longer its key's version in force, in SQL:
    /// [`SUPERSEDED_NOW`] once `lake_latest` holds every key, else
    /// [`SUPERSEDED`].
    fn superseded(&self, client: &mut impl GenericClient) -> Result<&'static str> {
        Ok(if self.latest_all(client)? {
            SUPERSEDED_NOW
        } else {
            SUPERSEDED
        })
    }

    /// Whether `lake_latest` holds every row key kept (step 3d): once it
    /// does, held.
    fn latest_all(&self, client: &mut impl GenericClient) -> Result<bool> {
        use std::sync::atomic::Ordering;
        if self.latest_all.load(Ordering::Relaxed) {
            return Ok(true);
        }
        let all: bool = client
            .query_one("SELECT latest_all FROM lake_conversion", &[])
            .map_err(unavailable)?
            .get(0);
        if all {
            self.latest_all.store(true, Ordering::Relaxed);
        }
        Ok(all)
    }

    /// The month tables `rows` need in `partition`, made where they are not
    /// (step 3d; section 6.2), in `tx`: with those `months` counts made in
    /// it already -- in its other ranges, and its other datasets -- at most
    /// [`crate::leaves::MONTHS_A_TRANSACTION`] (v31a.17). Past that the
    /// batch is refused, `months` saying so, and these are owed.
    fn leaves_for(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        rows: &[Observation],
        months: &mut MonthsMade,
    ) -> Result<()> {
        let needed: std::collections::BTreeSet<(String, crate::leaves::Month)> = rows
            .iter()
            .map(|row| {
                (
                    partition.to_string(),
                    crate::leaves::Month::of(row.meta().valid_from_ns),
                )
            })
            .filter(|need| !self.made.lock().expect("made poisoned").contains(need))
            .collect();
        if needed.is_empty() {
            return Ok(());
        }
        // Its range's table made before the batch began ([`Self::prepare`]);
        // one split since is made by the split, and is never missing.
        if !self
            .ranges_made
            .lock()
            .expect("ranges poisoned")
            .contains(partition)
            && !crate::leaves::range_made(tx, partition).map_err(unavailable)?
        {
            return Err(StoreError::Unavailable(format!(
                "range {partition}'s table is not made yet: ask again"
            )));
        }
        // At most a few made in the batch's own transaction, whatever its
        // ranges and datasets, which holds each one's locks until it
        // commits (v31a.17): more are owed, made before the batch that asks
        // again ([`Self::months_first`]).
        let missing = crate::leaves::months_missing(tx, &needed).map_err(unavailable)?;
        if months.made + missing.len() > crate::leaves::MONTHS_A_TRANSACTION {
            let (owed, made) = (missing.len(), months.made);
            months.refused = true;
            self.owed.lock().expect("owed poisoned").extend(missing);
            return Err(StoreError::Unavailable(format!(
                "range {partition} needs {owed} month tables not made yet, with the {made} \
                 its batch's transaction has made more than one transaction makes: they are \
                 made before the batch, ask again"
            )));
        }
        let made = crate::leaves::ensure_months(tx, &missing).map_err(unavailable)?;
        months.made += made;
        if made > 0 {
            tracing::info!(partition, made, "the lake made its range's month tables");
        }
        self.unanalysed
            .lock()
            .expect("unanalysed poisoned")
            .extend(needed.iter().cloned());
        self.made.lock().expect("made poisoned").extend(needed);
        Ok(())
    }

    /// The month tables a batch's `parts` -- each a dataset and its rows,
    /// the whole batch's, whatever its datasets -- need made before its
    /// transaction begins, a few a transaction of their own (v31a.17;
    /// [`crate::leaves::make_months`]): those a batch refused for was owed,
    /// and each row's month in the open range its first subject's hash is
    /// placed in -- a new key's range -- by the ranges its dataset's last
    /// batch here read open ([`Self::ranges_now`]). A batch of no more
    /// rows than a transaction makes months is not looked at: its own
    /// transaction makes them within its bound. A key held keeps its valid
    /// time (the lake's rule 5), so its month was made with its first
    /// version; one whose range split since, or whose key is anchored by
    /// another subject, is found by the batch itself, which makes the few
    /// and is refused for more, owed to the next. Only in ranges whose
    /// table is made here and this member's group owns. `unbounded` for
    /// the write-ahead stream's batch, which waits without the serving
    /// session's `statement_timeout`.
    fn months_first<'a>(
        &self,
        conn: &mut Connection,
        parts: impl Iterator<Item = (&'a str, &'a [Observation])> + Clone,
        unbounded: bool,
    ) -> Result<()> {
        use crate::leaves::Month;
        let mut needed: std::collections::BTreeSet<(String, Month)> =
            std::mem::take(&mut *self.owed.lock().expect("owed poisoned"));
        let rows: usize = parts.clone().map(|(_, rows)| rows.len()).sum();
        if rows > crate::leaves::MONTHS_A_TRANSACTION {
            // Each dataset's parts together; a subject's month looked at
            // once.
            let mut by_dataset: BTreeMap<&str, std::collections::HashSet<(&str, Month)>> =
                BTreeMap::new();
            for (dataset, rows) in parts {
                let months = by_dataset.entry(dataset).or_default();
                for row in rows {
                    months.insert((row.subject(), Month::of(row.meta().valid_from_ns)));
                }
            }
            let mine = self.groups.mine();
            for (dataset, months) in by_dataset {
                let ranges = self.ranges_now(conn, dataset)?;
                let mut hashed: std::collections::HashMap<&str, u16> =
                    std::collections::HashMap::new();
                let made = self.made.lock().expect("made poisoned");
                for (subject, month) in months {
                    let hash = *hashed
                        .entry(subject)
                        .or_insert_with(|| crate::range::hash(subject));
                    let partition = crate::range::placed(dataset, &ranges, hash);
                    let need = (partition.into_owned(), month);
                    if made.contains(&need)
                        || self.groups.several() && self.groups.owner_by(&need.0, dataset) != mine
                    {
                        continue;
                    }
                    needed.insert(need);
                }
            }
        }
        needed.retain(|need| !self.made.lock().expect("made poisoned").contains(need));
        if needed.is_empty() {
            return Ok(());
        }
        let mut made_ranges = std::collections::BTreeMap::new();
        for (partition, _) in &needed {
            if !made_ranges.contains_key(partition) {
                let made =
                    crate::leaves::range_made(&mut **conn, partition).map_err(unavailable)?;
                made_ranges.insert(partition.clone(), made);
            }
        }
        needed.retain(|(partition, _)| made_ranges[partition]);
        let made = crate::leaves::make_months(conn, &needed, unbounded).map_err(unavailable)?;
        if made > 0 {
            tracing::info!(made, "the lake made month tables before their batch");
        }
        self.unanalysed
            .lock()
            .expect("unanalysed poisoned")
            .extend(needed.iter().cloned());
        self.made.lock().expect("made poisoned").extend(needed);
        Ok(())
    }

    /// `dataset`'s open ranges as its last batch here read them, read now
    /// where none has: a prediction's, for [`Self::months_first`].
    fn ranges_now(&self, conn: &mut Connection, dataset: &str) -> Result<Vec<crate::range::Open>> {
        if let Some(seen) = self.ranges_seen.lock().expect("seen poisoned").get(dataset) {
            return Ok(seen.clone());
        }
        let ranges = open_ranges(&mut **conn, dataset)?;
        self.ranges_seen_are(dataset, &ranges);
        Ok(ranges)
    }

    /// `dataset`'s open ranges as a batch just read them, kept for the
    /// next's months ([`Self::ranges_now`]).
    fn ranges_seen_are(&self, dataset: &str, ranges: &[crate::range::Open]) {
        let mut seen = self.ranges_seen.lock().expect("seen poisoned");
        if seen.get(dataset).map(Vec::as_slice) != Some(ranges) {
            seen.insert(dataset.to_string(), ranges.to_vec());
        }
    }

    /// Each month table a committed batch first wrote analysed, where it
    /// never was (migration 24): until a month is, every estimate of it
    /// clamps to one row, and a lookup of one row could take an index that
    /// scans the dataset's month whole, once for each row looked up. Once
    /// a month per range per process, after its batch's commit; derived,
    /// so a failure is logged and the month tried again after the next.
    fn analyse_months(&self, conn: &mut impl GenericClient) {
        let months: Vec<(String, crate::leaves::Month)> =
            std::mem::take(&mut *self.unanalysed.lock().expect("unanalysed poisoned"))
                .into_iter()
                .collect();
        for (partition, month) in months {
            match crate::leaves::analyse_month(conn, &partition, month) {
                Ok(true) => {
                    tracing::debug!(partition, month = month.label(), "a month's table analysed")
                }
                Ok(false) => {}
                Err(failed) => {
                    tracing::warn!(partition, month = month.label(), %failed, "a month's table was not analysed: tried after the next batch");
                    self.unanalysed
                        .lock()
                        .expect("unanalysed poisoned")
                        .insert((partition, month));
                }
            }
        }
    }

    /// Whether a batch at `now_ns` lets go of the parts kept past their
    /// time: once a minute.
    fn parts_let_go(&self, now_ns: i64) -> bool {
        use std::sync::atomic::Ordering;
        let last = self.parts_let_go_at.load(Ordering::Relaxed);
        now_ns - last >= 60_000_000_000
            && self
                .parts_let_go_at
                .compare_exchange(last, now_ns, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    /// Let go of the tables this store has seen made: a batch failed.
    fn forget_made(&self) {
        self.made.lock().expect("made poisoned").clear();
        self.ranges_made.lock().expect("ranges poisoned").clear();
        self.ranges_seen.lock().expect("seen poisoned").clear();
        self.datasets_made
            .lock()
            .expect("datasets poisoned")
            .clear();
    }

    /// The tables of `datasets`' open ranges -- a dataset's own where it has
    /// none open yet -- made where they are not, on `conn` before its batch
    /// begins (step 3d; section 6.2): attaching one takes, while the table
    /// kept before 3d is the default partition, that table's lock, which a
    /// batch already reading the lake would hold against it.
    fn prepare(&self, conn: &mut Connection, datasets: &[&str]) -> Result<()> {
        let mut wanted = std::collections::BTreeSet::new();
        let seen: Vec<&str> = {
            let made = self.datasets_made.lock().expect("datasets poisoned");
            datasets
                .iter()
                .copied()
                .filter(|dataset| !made.contains(*dataset))
                .collect()
        };
        if seen.is_empty() {
            return Ok(());
        }
        for dataset in &seen {
            let ranges = open_ranges(&mut **conn, dataset)?;
            if ranges.is_empty() {
                wanted.insert(dataset.to_string());
            }
            wanted.extend(ranges.into_iter().map(|range| range.partition));
        }
        wanted.retain(|partition| {
            !self
                .ranges_made
                .lock()
                .expect("ranges poisoned")
                .contains(partition)
        });
        if wanted.is_empty() {
            self.datasets_made
                .lock()
                .expect("datasets poisoned")
                .extend(seen.iter().map(|dataset| dataset.to_string()));
            return Ok(());
        }
        // While the table kept before 3d is the default partition, its lock
        // is waited for two seconds at a time, a read holding it let finish.
        let mut tries = 0;
        let made = loop {
            tries += 1;
            let ensured = transaction::write(
                conn,
                |failed| failed,
                |tx| crate::leaves::ensure_ranges(&mut **tx, &wanted),
            );
            match ensured {
                Ok(made) => break made,
                Err(failed)
                    if tries < 15
                        && failed.code()
                            == Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE) =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                Err(failed) => return Err(unavailable(failed)),
            }
        };
        if made > 0 {
            tracing::info!(made, "the lake made its ranges' tables");
        }
        self.ranges_made
            .lock()
            .expect("ranges poisoned")
            .extend(wanted);
        self.datasets_made
            .lock()
            .expect("datasets poisoned")
            .extend(seen.iter().map(|dataset| dataset.to_string()));
        Ok(())
    }

    /// Copy one page of the rows kept before 3d behind, into their ranges'
    /// months (step 3d; section 6.2, an online transition): at most 512 KiB
    /// of them, each deleted from the default partition and inserted into
    /// its month in one statement, its row key offered to `lake_latest` in
    /// the same, so every read answers each row once whenever it reads.
    /// Answers how many it moved; none once the default is empty, when it
    /// is let go and `lake_latest` holds every key. The writer's background
    /// work: what the lake holds of it is the page's row places alone; the
    /// rows move inside Postgres.
    pub fn convert_page(&self) -> Result<u64> {
        let mut conn = self.conn()?;
        let legacy: bool = conn
            .query_one("SELECT to_regclass('lake_row_legacy') IS NOT NULL", &[])
            .map_err(unavailable)?
            .get(0);
        if !legacy {
            conn.execute("UPDATE lake_conversion SET latest_all = true", &[])
                .map_err(unavailable)?;
            self.latest_all
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return Ok(0);
        }
        // The page picked, then its ranges' tables made in a transaction of
        // their own, holding nothing of `lake_row` (see [`Self::prepare`]).
        let picked = conn
            .query(
                "SELECT ctid::text, dataset, valid_from_ns, octet_length(body)
                   FROM lake_row_legacy LIMIT 4096",
                &[],
            )
            .map_err(unavailable)?;
        if picked.is_empty() {
            // Empty: the default let go, under a short wait for its lock, and
            // tried again later where a read holds it.
            // Let go by lake_row's owner (migration 23).
            transaction::write(&mut conn, unavailable, |tx| {
                tx.batch_execute(
                    "SET LOCAL lock_timeout = '2s';
                     SELECT lake_drop_legacy();
                     UPDATE lake_conversion SET latest_all = true;",
                )
                .map_err(unavailable)
            })?;
            self.latest_all
                .store(true, std::sync::atomic::Ordering::Relaxed);
            tracing::info!("the lake's rows kept before its ranges are all in their months");
            return Ok(0);
        }
        let mut places: Vec<String> = Vec::new();
        let mut needed = std::collections::BTreeSet::new();
        let mut bytes = 0usize;
        for row in &picked {
            let size = row.get::<_, i32>(3) as usize;
            if !places.is_empty() && bytes + size > meridian_changes::PAGE_MOST {
                break;
            }
            bytes += size;
            places.push(row.get(0));
            needed.insert((
                row.get::<_, String>(1),
                crate::leaves::Month::of(row.get(2)),
            ));
        }
        let ranges: std::collections::BTreeSet<String> =
            needed.iter().map(|(range, _)| range.clone()).collect();
        transaction::write(&mut conn, unavailable, |tx| {
            crate::leaves::ensure_ranges(&mut **tx, &ranges).map_err(unavailable)
        })?;
        // A few months a transaction, before the page's own (v31a.17).
        crate::leaves::make_months(&mut conn, &needed, false).map_err(unavailable)?;
        transaction::write(&mut conn, unavailable, |tx| {
            let columns: String = tx
                .query_one(
                    "SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
                   FROM information_schema.columns
                  WHERE table_schema = current_schema() AND table_name = 'lake_row_legacy'
                    AND column_name NOT IN ('partition', 'anchor')",
                    &[],
                )
                .map_err(unavailable)?
                .get(0);
            tx.execute(
                &format!(
                    "WITH moved AS (
                        DELETE FROM lake_row_legacy WHERE ctid = ANY($1::text[]::tid[])
                        RETURNING *),
                     kept AS (
                        INSERT INTO lake_row ({columns}, partition, anchor)
                        SELECT {columns}, dataset, coalesce(anchor, {anchor})
                          FROM moved
                        RETURNING 1),
                     last AS (
                        SELECT DISTINCT ON (dataset, data_type, row_key) * FROM moved
                         ORDER BY dataset, data_type, row_key, version DESC),
                     force AS (
                        SELECT DISTINCT ON (dataset, data_type, row_key) * FROM moved
                         ORDER BY dataset, data_type, row_key,
                                  coalesce(published_at_ns, 0) DESC, version DESC)
                     INSERT INTO lake_latest
                            (dataset, data_type, row_key, partition, sequence, version,
                             valid_from_ns, anchor, force_partition, force_sequence,
                             force_version, force_published, force_valid_from, subject, kind,
                             venue_id, interval_ns, latest_key, quality)
                     SELECT l.dataset, l.data_type, l.row_key, l.dataset, l.sequence, l.version,
                            l.valid_from_ns,
                            coalesce(l.anchor, {l_anchor}),
                            f.dataset, f.sequence, f.version, f.published_at_ns, f.valid_from_ns,
                            f.subject, f.kind, f.venue_id, f.interval_ns, f.latest_key, f.quality
                       FROM last l JOIN force f USING (dataset, data_type, row_key)
                     ON CONFLICT (dataset, data_type, row_key) DO UPDATE SET {set}",
                    anchor = anchor_of("subject"),
                    l_anchor = anchor_of("l.subject"),
                    set = *LATEST_SET
                ),
                &[&places],
            )
            .map_err(unavailable)?;
            Ok(())
        })?;
        Ok(places.len() as u64)
    }
}

/// What a row key's `lake_latest` row takes of one offered it (`EXCLUDED`):
/// its latest version where the offer's is later, its version in force
/// where the offer's takes force after it.
static LATEST_SET: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let newer = "EXCLUDED.version > lake_latest.version";
    let in_force = "(coalesce(EXCLUDED.force_published, 0), EXCLUDED.force_version) \
                    > (coalesce(lake_latest.force_published, 0), lake_latest.force_version)";
    let pick = |column: &str, when: &str| {
        format!("{column} = CASE WHEN {when} THEN EXCLUDED.{column} ELSE lake_latest.{column} END")
    };
    [
        "partition",
        "sequence",
        "version",
        "valid_from_ns",
        "anchor",
    ]
    .iter()
    .map(|c| pick(c, newer))
    .chain(
        [
            "force_partition",
            "force_sequence",
            "force_version",
            "force_published",
            "force_valid_from",
            "subject",
            "kind",
            "venue_id",
            "interval_ns",
            "latest_key",
            "quality",
        ]
        .iter()
        .map(|c| pick(c, in_force)),
    )
    .collect::<Vec<_>>()
    .join(", ")
});

/// A row's anchor in SQL, for a row kept before 3d: the hash of its first
/// subject, `subject` ([`crate::range::hash`]).
fn anchor_of(subject: &str) -> String {
    format!(
        "(get_byte(sha256(convert_to({subject}, 'UTF8')), 0) * 256 \
          + get_byte(sha256(convert_to({subject}, 'UTF8')), 1))"
    )
}

/// Each row key of `rows` -- one range's, as numbered -- kept in
/// `lake_latest` (step 3d; section 6.2), in the record's own transaction:
/// its latest version, and its version in force where it is one
/// ([`crate::store::force_order`]: a rate's by published time).
fn keep_latest(
    tx: &mut Transaction<'_>,
    dataset: &str,
    partition: &str,
    anchors: &std::collections::HashMap<(i16, String), u16>,
    rows: &[Observation],
    new: impl Fn(&(i16, String)) -> bool,
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut keys: BTreeMap<(i16, String), (&Observation, &Observation)> = BTreeMap::new();
    for row in rows {
        let key = key_of(row);
        let order = |r: &Observation| {
            (
                crate::store::published_order(r).unwrap_or(0),
                r.meta().version,
            )
        };
        match keys.get_mut(&key) {
            None => {
                keys.insert(key, (row, row));
            }
            Some((last, force)) => {
                if row.meta().version > last.meta().version {
                    *last = row;
                }
                if order(row) > order(force) {
                    *force = row;
                }
            }
        }
    }
    // The keys new to `lake_latest` in one plain INSERT, every other
    // offered in one upsert.
    let (fresh, held): (Vec<_>, Vec<_>) = keys.into_iter().partition(|(key, _)| new(key));
    for (keys, upsert) in [(fresh, false), (held, true)] {
        if !keys.is_empty() {
            offer_latest(tx, dataset, partition, anchors, &keys, upsert)?;
        }
    }
    Ok(())
}

/// A key's latest version and its version in force, as `keep_latest` pairs
/// them.
type LatestOf<'a> = ((i16, String), (&'a Observation, &'a Observation));

/// One statement keeping `keys` in `lake_latest`, each with its latest
/// version and its version in force: inserted, or offered where `upsert`.
fn offer_latest(
    tx: &mut Transaction<'_>,
    dataset: &str,
    partition: &str,
    anchors: &std::collections::HashMap<(i16, String), u16>,
    keys: &[LatestOf<'_>],
    upsert: bool,
) -> Result<()> {
    // One array a column, unnested: what a batch keeps in one statement.
    let mut types: Vec<i16> = Vec::with_capacity(keys.len());
    let mut row_keys: Vec<&str> = Vec::with_capacity(keys.len());
    let (mut sequences, mut versions, mut valid) = (Vec::new(), Vec::new(), Vec::new());
    let mut held_anchors: Vec<i32> = Vec::new();
    let (mut force_sequences, mut force_versions) = (Vec::new(), Vec::new());
    let (mut force_published, mut force_valid): (Vec<Option<i64>>, Vec<i64>) =
        (Vec::new(), Vec::new());
    let (mut subjects, mut kinds, mut venues) = (Vec::new(), Vec::new(), Vec::new());
    let (mut intervals, mut latest_keys, mut qualities) = (Vec::new(), Vec::new(), Vec::new());
    for (key, (last, force)) in keys {
        types.push(key.0);
        row_keys.push(key.1.as_str());
        sequences.push(last.meta().sequence as i64);
        versions.push(last.meta().version as i64);
        valid.push(last.meta().valid_from_ns);
        held_anchors.push(i32::from(
            anchors
                .get(key)
                .copied()
                .unwrap_or_else(|| crate::range::hash(last.subject())),
        ));
        force_sequences.push(force.meta().sequence as i64);
        force_versions.push(force.meta().version as i64);
        force_published.push(crate::store::published_order(force));
        force_valid.push(force.meta().valid_from_ns);
        subjects.push(force.subject().to_string());
        kinds.push(force.kind() as i16);
        venues.push(force.venue().to_string());
        intervals.push(force.interval_ns());
        latest_keys.push(force.latest_key());
        qualities.push(force.meta().quality as i16);
    }
    tx.execute(
        &format!(
            "INSERT INTO lake_latest
                    (dataset, data_type, row_key, partition, sequence, version, valid_from_ns,
                     anchor, force_partition, force_sequence, force_version, force_published,
                     force_valid_from, subject, kind, venue_id, interval_ns, latest_key, quality)
             SELECT $1, x.*
               FROM unnest($3::smallint[], $4::text[], $2::text[], $5::bigint[], $6::bigint[],
                           $7::bigint[], $8::integer[], $2::text[], $9::bigint[], $10::bigint[],
                           $11::bigint[], $12::bigint[], $13::text[], $14::smallint[],
                           $15::text[], $16::bigint[], $17::text[], $18::smallint[]) AS x
             {}",
            if upsert {
                format!(
                    "ON CONFLICT (dataset, data_type, row_key) DO UPDATE SET {}",
                    *LATEST_SET
                )
            } else {
                String::new()
            }
        ),
        &[
            &dataset,
            &vec![partition; keys.len()],
            &types,
            &row_keys,
            &sequences,
            &versions,
            &valid,
            &held_anchors,
            &force_sequences,
            &force_versions,
            &force_published,
            &force_valid,
            &subjects,
            &kinds,
            &venues,
            &intervals,
            &latest_keys,
            &qualities,
        ],
    )
    .map_err(unavailable)?;
    Ok(())
}

/// The month tables one batch's transaction has made, across its ranges
/// and its datasets, and whether it was refused for more than a
/// transaction makes ([`crate::leaves::MONTHS_A_TRANSACTION`]; v31a.17).
#[derive(Default)]
struct MonthsMade {
    made: usize,
    refused: bool,
}

/// What refuses a write-ahead batch whole: any part's refusal, so no row is
/// passed over by the stream's place, but one that is the part's own answer
/// -- the lake's rule 5, or its plugin shard's epoch passed -- and one of a
/// range held unserved in another of the lake's databases for a reason read
/// (M2 6.2; the ruling of 2026-12-24). A refusal of no kind named here
/// refuses the batch.
pub(crate) fn write_ahead_refusal<'a>(
    refused: impl IntoIterator<Item = &'a StoreError>,
) -> Option<StoreError> {
    refused.into_iter().find_map(|failed| match failed {
        StoreError::KeyFixed { .. } | StoreError::ShardFenced(_) => None,
        // INTERIM(v32): a write in the stream to a range that another of the lake's databases holds unserved, or its own where the write's rows are split between databases, for a reason read (the ownership record places it elsewhere, it is short of its last move's close, or its place is lost, the record placing it where no row of it is) is passed over and its rows are not recorded, so a row whose write was acknowledged can be absent from the lake, one whose place is lost until a restore's reconcile (M2 4.7), with a warning in the log naming its dataset, its rows and why: a caller still waiting on this group hears the refusal by name, one that gave up hears nothing, and where another group answers the write the refusal is dropped and that caller may be told its rows are kept; any other write to such a range in the member's own database stops the stream instead; the two differ until A2 takes the stream off the write path
        StoreError::Unserved(_) => None,
        _ => Some(again(failed)),
    })
}

impl PostgresStore {
    /// [`Store::record_write_ahead`]'s batch, in one transaction.
    fn record_write_ahead_batch(
        &self,
        mut batch: WriteAheadBatch,
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        self.epoch_now()?;
        let datasets: std::collections::BTreeSet<&str> = batch
            .parts
            .iter()
            .map(|(dataset, _)| dataset.as_str())
            .collect();
        let datasets: Vec<&str> = datasets.into_iter().collect();
        for of in &datasets {
            let parts = batch.parts.iter().filter(|(dataset, _)| dataset == of);
            self.asked_first(of, || {
                self.recorded_by(of, parts.flat_map(|(_, rows)| rows))
            })?;
        }
        let mut conn = self.conn()?;
        self.prepare(&mut conn, &datasets)?;
        self.placed_first(&mut conn, &datasets)?;
        // The whole batch's months, every dataset's, before its one
        // transaction, and as unbounded as it is (v31a.17).
        self.months_first(
            &mut conn,
            batch
                .parts
                .iter()
                .map(|(dataset, rows)| (dataset.as_str(), rows.as_slice())),
            true,
        )?;
        let mut months = MonthsMade::default();
        let answered = transaction::write(&mut conn, unavailable, |tx| {
            // The stream's batch is written whatever its size, and waits on its
            // position's lock: without the serving session's statement_timeout
            // (the resilience spec's section 10a).
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            // The position first, under its lock: a batch that does not follow
            // the position the store holds is refused, never recorded past a
            // gap -- after a failover lost the commits since the one it holds,
            // the writer goes back to it, so nothing it acknowledged is lost.
            let at = tx
                .query_opt(
                    "SELECT sequence, at_ns FROM lake_write_ahead WHERE stream = $1 FOR UPDATE",
                    &[&batch.stream],
                )
                .map_err(unavailable)?
                .map(|row| WriteAheadPosition {
                    sequence: row.get::<_, i64>(0) as u64,
                    at_ns: row.get(1),
                });
            if at != batch.after {
                return Err(StoreError::PositionMoved(format!(
                    "the lake's place in {} is {at:?}, not {:?}",
                    batch.stream, batch.after
                )));
            }
            let mut answered: Vec<Result<Recorded>> = batch
                .parts
                .iter()
                .map(|_| Ok(Recorded::default()))
                .collect();
            // Each dataset's parts as one batch of it, the datasets taken in
            // their names' order: every batch takes the heads' locks in one order.
            let mut by_dataset: BTreeMap<String, Vec<(usize, Vec<Observation>)>> = BTreeMap::new();
            let part_datasets: Vec<String> = batch
                .parts
                .iter()
                .map(|(dataset, _)| dataset.clone())
                .collect();
            let part_sizes: Vec<usize> = batch.parts.iter().map(|(_, rows)| rows.len()).collect();
            // Every part's plugin shard's epoch checked at once, in one order,
            // before any head's lock (step 3d, checkpoint 5, item 32).
            let fenced = shards_checked(
                tx,
                (0..batch.parts.len()).map(|at| shard_at(&batch.shards, at)),
            )?;
            for (place, (dataset, rows)) in batch.parts.into_iter().enumerate() {
                by_dataset.entry(dataset).or_default().push((place, rows));
            }
            for (dataset, parts) in by_dataset {
                let (places, rows): (Vec<usize>, Vec<Vec<Observation>>) = parts.into_iter().unzip();
                let theirs: Vec<Option<ShardFenced>> = places
                    .iter()
                    .map(|place| fenced.get(*place).cloned().flatten())
                    .collect();
                let done = self.record_dataset(tx, &dataset, rows, &theirs, now_ns, &mut months)?;
                for (place, part) in places.into_iter().zip(done) {
                    answered[place] = part;
                }
            }
            // A range held by a move's switch, or another group's since this
            // member's view was read (step 3d; spec 6.1 and 6.8): the batch is
            // refused whole, nothing committed, and taken again -- once the
            // switch is done, or at once on the view the refusal corrected. A
            // part is one write's rows of a dataset, all its ranges together:
            // committed past, a held range's rows would be left to nobody if the
            // switch aborted, and a refused part's rows of this group's own
            // ranges to nobody at all.
            if let Some(refused) =
                write_ahead_refusal(answered.iter().filter_map(|part| part.as_ref().err()))
            {
                return Err(refused);
            }
            // What this group's rows of each write split across groups did
            // (step 3d; spec 6.7): with its rows and its position, for the
            // group answering the write to add. A row found unchanged is
            // counted but where another take counted it already: the source of
            // a range moved in (`taken_from`), or this group's own earlier take
            // of a write taken again -- as many rows as its part holds
            // already, each of which this take found unchanged.
            for counted in &mut batch.counted {
                let mut did = counted.already;
                for place in counted.parts.clone() {
                    match (answered.get_mut(place), part_datasets.get(place)) {
                        (Some(Ok(part)), Some(dataset)) => {
                            did.add(counted.did_and_answers(dataset, part));
                        }
                        // Refused by the lake's rule 5: kept with the part, for
                        // the group answering the write (ruled 2026-11-15).
                        (Some(Err(failed)), _) => {
                            counted.refuse(failed, part_sizes.get(place).copied().unwrap_or(0));
                        }
                        _ => {}
                    }
                }
                if did.none() && counted.refused == 0 {
                    continue;
                }
                let held: i64 = tx
                .query_opt(
                    "SELECT (recorded + restated + unchanged)::bigint FROM lake_write_ahead_part
                      WHERE stream = $1 AND sequence = $2",
                    &[&batch.stream, &(counted.sequence as i64)],
                )
                .map_err(unavailable)?
                .map_or(0, |row| row.get(0));
                did.unchanged = did.unchanged.saturating_sub(held.max(0) as u32);
                if did.none() && counted.refused == 0 {
                    continue;
                }
                // A part taken again refuses the same rows again: said once.
                tx.execute(
                    "INSERT INTO lake_write_ahead_part
                        (stream, sequence, recorded, restated, unchanged, committed_at_ns,
                         refused, refused_detail)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (stream, sequence) DO UPDATE
                    SET recorded = lake_write_ahead_part.recorded + EXCLUDED.recorded,
                        restated = lake_write_ahead_part.restated + EXCLUDED.restated,
                        unchanged = lake_write_ahead_part.unchanged + EXCLUDED.unchanged,
                        committed_at_ns = EXCLUDED.committed_at_ns,
                        refused = EXCLUDED.refused,
                        refused_detail = EXCLUDED.refused_detail",
                    &[
                        &batch.stream,
                        &(counted.sequence as i64),
                        &(did.recorded as i32),
                        &(did.restated as i32),
                        &(did.unchanged as i32),
                        &now_ns,
                        &(counted.refused as i32),
                        &counted.refused_detail,
                    ],
                )
                .map_err(unavailable)?;
            }
            if !batch.counted.is_empty() && self.parts_let_go(now_ns) {
                tx.execute(
                    "DELETE FROM lake_write_ahead_part WHERE stream = $1 AND committed_at_ns < $2",
                    &[&batch.stream, &(now_ns - crate::store::PART_KEPT_NS)],
                )
                .map_err(unavailable)?;
            }
            // What the batch found the stream dropped, each dataset's latest
            // valid time it recorded, and each gap it found: with its rows and
            // its position, or not at all (W10.14).
            for dropped in &batch.dropped {
                tx.execute(
                "INSERT INTO lake_write_ahead_dropped
                        (stream, first_sequence, last_sequence, after_at_ns, until_at_ns, noted_at_ns,
                         gap_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
                &[
                    &batch.stream,
                    &(dropped.first as i64),
                    &(dropped.last as i64),
                    &dropped.after_at_ns,
                    &dropped.until_at_ns,
                    &now_ns,
                    &dropped.gap_id,
                ],
            )
            .map_err(unavailable)?;
            }
            for (dataset, valid_ns) in &batch.valid {
                tx.execute(
                "INSERT INTO lake_write_ahead_dataset (stream, dataset, valid_ns) VALUES ($1, $2, $3)
                 ON CONFLICT (stream, dataset) DO UPDATE
                    SET valid_ns = greatest(lake_write_ahead_dataset.valid_ns, EXCLUDED.valid_ns)",
                &[&batch.stream, dataset, valid_ns],
            )
            .map_err(unavailable)?;
            }
            Self::gaps_kept(tx, &batch.gaps)?;
            let logged: Vec<(&str, Vec<u8>, i64)> = batch
                .gaps
                .iter()
                .map(|gap| {
                    (
                        crate::store::CONTROL_GAP,
                        gap.encode_to_vec(),
                        gap.recorded_at_ns,
                    )
                })
                .collect();
            self.log_control(tx, &logged)?;
            tx.execute(
                "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (stream) DO UPDATE
                SET sequence = EXCLUDED.sequence, at_ns = EXCLUDED.at_ns,
                    committed_at_ns = EXCLUDED.committed_at_ns",
                &[
                    &batch.stream,
                    &(batch.through.sequence as i64),
                    &batch.through.at_ns,
                    &now_ns,
                ],
            )
            .map_err(unavailable)?;
            Ok(answered)
        })?;
        self.analyse_months(&mut *conn);
        Ok(answered)
    }
}

/// A store's write-ahead stream in `ha` before the lake's writer has read
/// its identity (item 191): a move's switch waits for it.
pub const STREAM_NOT_READ: i64 = -1;

/// A store with no write-ahead stream (`tolerant`; item 191's review,
/// finding 2): a move's switch reads and writes no place in a stream.
pub const NO_STREAM: i64 = i64::MIN;

impl PostgresStore {
    /// The lake keeps a write-ahead stream (`ha`) whose identity its writer
    /// has not read yet: a move's switch is refused until it has (item 191).
    pub fn stream_not_read(&self) {
        self.stream
            .store(STREAM_NOT_READ, std::sync::atomic::Ordering::SeqCst);
    }

    /// The key of the write-ahead stream the lake's writer takes from
    /// ([`crate::write_ahead::stream_key`]), with its identity: none with
    /// no stream (`tolerant`, item 191's review, finding 2); refused while
    /// its identity is not read (item 191).
    pub(crate) fn stream_key(&self) -> Result<Option<(String, i64)>> {
        match self.stream.load(std::sync::atomic::Ordering::SeqCst) {
            STREAM_NOT_READ => Err(StoreError::Unavailable(
                "the lake's write-ahead stream's identity is not read yet: no range's switch \
                 until it is"
                    .into(),
            )),
            NO_STREAM => Ok(None),
            identity => Ok(Some((
                crate::write_ahead::stream_key(meridian_bus::write_ahead::STREAM, identity),
                identity,
            ))),
        }
    }

    /// The identity of the write-ahead stream this store's places are in:
    /// none in `tolerant`, or before the writer has read it.
    fn stream_identity(&self) -> Option<i64> {
        match self.stream.load(std::sync::atomic::Ordering::SeqCst) {
            STREAM_NOT_READ | NO_STREAM => None,
            identity => Some(identity),
        }
    }
}

impl Store for PostgresStore {
    fn in_stream(&self, identity: i64) {
        self.stream
            .store(identity, std::sync::atomic::Ordering::SeqCst);
    }

    fn read_owners_again(&self) -> Result<()> {
        self.read_owners().map(|_| ())
    }

    fn answers_as_routed(&self, range: &str, tried: Option<u32>) -> Result<()> {
        match self.routed_here(range, tried)? {
            Routed::Served => Ok(()),
            Routed::In(there) => Err(self.moving_between(range, there)),
        }
    }

    fn row_of_owner(&self, item: &str) -> Result<Option<Assigned>> {
        Ok(self.row_in_record(item)?.map(|(row, _)| row))
    }

    fn says_owner(&self, ranges: &[String]) {
        PostgresStore::says_owner(self, ranges)
    }

    fn record(&self, dataset: &str, rows: Vec<Observation>, now_ns: i64) -> Result<Recorded> {
        self.record_alone(dataset, rows, None, now_ns)
    }

    fn record_parts(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<ShardStamp>],
        now_ns: i64,
    ) -> Vec<Result<Recorded>> {
        if parts.len() < 2 {
            return parts
                .into_iter()
                .enumerate()
                .map(|(at, rows)| self.record_alone(dataset, rows, shard_at(shards, at), now_ns))
                .collect();
        }
        // Kept to be tried again alone: a batch is at most 512 KiB.
        let each = parts.clone();
        match self.record_together(dataset, parts, shards, now_ns) {
            Ok(done) => done,
            // An unexpected database error: each part tried again alone
            // (section 6.5), so it is refused only for the part it was. A
            // part that did commit is decided unchanged the second time.
            Err(
                StoreError::Unavailable(failed)
                | StoreError::Unserved(failed)
                | StoreError::RecordUnread(failed),
            ) => {
                tracing::warn!(
                    dataset,
                    parts = each.len(),
                    failed,
                    "a batch's transaction failed: each of its parts is tried alone"
                );
                each.into_iter()
                    .enumerate()
                    .map(|(at, rows)| {
                        self.record_alone(dataset, rows, shard_at(shards, at), now_ns)
                    })
                    .collect()
            }
            Err(failed) => each.iter().map(|_| Err(again(&failed))).collect(),
        }
    }

    fn write_ahead_position(&self, stream: &str) -> Result<Option<WriteAheadPosition>> {
        let mut conn = self.conn()?;
        Ok(conn
            .query_opt(
                "SELECT sequence, at_ns FROM lake_write_ahead WHERE stream = $1",
                &[&stream],
            )
            .map_err(unavailable)?
            .map(|row| WriteAheadPosition {
                sequence: row.get::<_, i64>(0) as u64,
                at_ns: row.get(1),
            }))
    }

    fn least_point(&self, stream: &str) -> Result<crate::store::LeastPoint> {
        let homed = |group: u32| {
            meridian_changes::databases::of_group(group, self.databases) == self.database
        };
        moves::least_point(&mut *self.conn()?, stream, (self.groups.count(), &homed))
    }

    fn write_ahead_carried(&self, from: &str, to: &str, made_ns: i64) -> Result<bool> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // The position under the name locked first, as a batch under it
            // locks it: a lake before item 191 still writing commits before
            // this or after it, never in between.
            let at: Option<i64> = tx
                .query_opt(
                    "SELECT at_ns FROM lake_write_ahead WHERE stream = $1 FOR UPDATE",
                    &[&from],
                )
                .map_err(unavailable)?
                .map(|row| row.get(0));
            let kept = tx
                .query_opt("SELECT 1 FROM lake_write_ahead WHERE stream = $1", &[&to])
                .map_err(unavailable)?
                .is_some();
            if kept || at.is_none_or(|at_ns| at_ns < made_ns) {
                return Ok(false);
            }
            for carry in [
                "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
             SELECT $2, sequence, at_ns, committed_at_ns FROM lake_write_ahead WHERE stream = $1
             ON CONFLICT DO NOTHING",
                "INSERT INTO lake_write_ahead_dropped
                    (stream, first_sequence, last_sequence, after_at_ns, until_at_ns, noted_at_ns,
                     gap_id)
             SELECT $2, first_sequence, last_sequence, after_at_ns, until_at_ns, noted_at_ns, gap_id
               FROM lake_write_ahead_dropped WHERE stream = $1
             ON CONFLICT DO NOTHING",
                "INSERT INTO lake_write_ahead_dataset (stream, dataset, valid_ns)
             SELECT $2, dataset, valid_ns FROM lake_write_ahead_dataset WHERE stream = $1
             ON CONFLICT DO NOTHING",
                "INSERT INTO lake_write_ahead_part
                    (stream, sequence, recorded, restated, unchanged, committed_at_ns, refused,
                     refused_detail)
             SELECT $2, sequence, recorded, restated, unchanged, committed_at_ns, refused,
                    refused_detail
               FROM lake_write_ahead_part WHERE stream = $1
             ON CONFLICT DO NOTHING",
            ] {
                tx.execute(carry, &[&from, &to]).map_err(unavailable)?;
            }
            // Where each range's source stood at its last move, kept before
            // `taken_in`: a place in this stream, the one the position was
            // taken in (item 202).
            tx.execute(
                "UPDATE lake_partition SET taken_in = $1
              WHERE taken_in IS NULL AND taken_from IS NOT NULL",
                &[&made_ns],
            )
            .map_err(unavailable)?;
            Ok(true)
        })
    }

    fn write_ahead_part(
        &self,
        key: &str,
        _group: u32,
        sequence: u64,
    ) -> Result<Option<crate::store::Counts>> {
        let mut conn = self.conn()?;
        Ok(conn
            .query_opt(
                "SELECT recorded, restated, unchanged FROM lake_write_ahead_part
                  WHERE stream = $1 AND sequence = $2",
                &[&key, &(sequence as i64)],
            )
            .map_err(unavailable)?
            .map(|row| crate::store::Counts {
                recorded: row.get::<_, i32>(0) as u32,
                restated: row.get::<_, i32>(1) as u32,
                unchanged: row.get::<_, i32>(2) as u32,
            }))
    }

    fn write_ahead_refused(&self, key: &str, _group: u32, sequence: u64) -> Result<Option<String>> {
        let mut conn = self.conn()?;
        Ok(conn
            .query_opt(
                "SELECT refused_detail FROM lake_write_ahead_part
                  WHERE stream = $1 AND sequence = $2 AND refused > 0",
                &[&key, &(sequence as i64)],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0)))
    }

    fn record_write_ahead(
        &self,
        batch: WriteAheadBatch,
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        // The stream's lane: one batch in flight (step 3d's advice).
        let (began, stream) = (std::time::Instant::now(), batch.stream.clone());
        let done = self.record_write_ahead_batch(batch, now_ns);
        meridian_changes::busy::record(&stream, began.elapsed(), meridian_changes::now_ns());
        if done.is_err() {
            self.forget_made();
        }
        done
    }

    fn write_ahead_found(
        &self,
        stream: &str,
    ) -> Result<(Vec<crate::store::Dropped>, BTreeMap<String, i64>)> {
        let mut conn = self.conn()?;
        let dropped = conn
            .query(
                "SELECT first_sequence, last_sequence, after_at_ns, until_at_ns, gap_id
                   FROM lake_write_ahead_dropped WHERE stream = $1 ORDER BY first_sequence",
                &[&stream],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| crate::store::Dropped {
                first: row.get::<_, i64>(0) as u64,
                last: row.get::<_, i64>(1) as u64,
                after_at_ns: row.get(2),
                until_at_ns: row.get(3),
                gap_id: row.get(4),
            })
            .collect();
        let valid = conn
            .query(
                "SELECT dataset, valid_ns FROM lake_write_ahead_dataset WHERE stream = $1",
                &[&stream],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        Ok((dropped, valid))
    }

    fn record_gap(&self, gap: &meridian_domain::v1::DatasetGap) -> Result<()> {
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            Self::gaps_kept(tx, std::slice::from_ref(gap))?;
            self.log_control(
                tx,
                &[(
                    crate::store::CONTROL_GAP,
                    gap.encode_to_vec(),
                    gap.recorded_at_ns,
                )],
            )?;
            Ok(())
        })
    }

    fn take_shard(
        &self,
        mut took: meridian_domain::v1::ShardTookOver,
        taking: &meridian_changes::shard_fence::Taking,
    ) -> Result<meridian_domain::v1::ShardTookOver> {
        if !self.groups.holds_control() {
            return Err(StoreError::Unavailable(
                "a shard's take is the lake's control writer's: writer group 0's".into(),
            ));
        }
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // Numbered by its row, committed on the synchronous standby (review
            // c5a2 N1); recorded only once every group raised it (c5a M4).
            let numbered = meridian_changes::shard_fence::take(
                tx,
                meridian_changes::shard_fence::LAKE,
                &took.instance,
                took.shard,
                taking,
            )
            .map_err(unavailable)?;
            took.epoch = match numbered {
                Ok(epoch) => epoch,
                Err(refused) => return Err(take_refused(&took, taking, refused)),
            };
            Ok(took)
        })
    }

    fn record_shard_take(&self, took: &meridian_domain::v1::ShardTookOver) -> Result<()> {
        if !self.groups.holds_control() {
            return Err(StoreError::Unavailable(
                "a shard's take is the lake's control writer's: writer group 0's".into(),
            ));
        }
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // On the synchronous standby, as the take's numbering (c5a2 N1).
            tx.batch_execute("SET LOCAL synchronous_commit = on")
                .map_err(unavailable)?;
            let entry = (
                crate::store::CONTROL_SHARD_TOOK_OVER,
                took.encode_to_vec(),
                took.took_over_at_ns,
            );
            self.log_control(tx, &[entry])?;
            Ok(())
        })
    }

    fn raise_shard(
        &self,
        instance: &str,
        shard: u32,
        epoch: u64,
        admit: Option<meridian_changes::shard_fence::Admit>,
    ) -> Result<u64> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held = meridian_changes::shard_fence::raise_to(
                tx,
                meridian_changes::shard_fence::LAKE,
                instance,
                shard,
                epoch,
                admit,
            )
            .map_err(unavailable)?;
            Ok(held)
        })
    }

    fn reseat_shards(&self) -> Result<usize> {
        self.reseat_shards_by(meridian_clock::steady_moment() + RESEAT_TRY)
    }

    fn record_switches(&self, switches: &[meridian_domain::v1::SourceSwitched]) -> Result<()> {
        if switches.is_empty() {
            return Ok(());
        }
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let logged: Vec<(&str, Vec<u8>, i64)> = switches
                .iter()
                .map(|switch| {
                    (
                        crate::store::CONTROL_SWITCH,
                        switch.encode_to_vec(),
                        switch.switched_at_ns,
                    )
                })
                .collect();
            self.log_control(tx, &logged)?;
            Ok(())
        })
    }

    fn record_assignments(
        &self,
        groups: meridian_changes::groups::Groups,
        at_ns: i64,
    ) -> Result<usize> {
        let held = self.partition_epochs()?;
        self.record_assignments_for(&held, groups, at_ns)
    }

    fn split_partition(
        &self,
        partition: &str,
        split_by: &str,
        reason: &str,
        now_ns: i64,
    ) -> Result<meridian_domain::v1::PartitionSplit> {
        let invalid = |words: String| StoreError::Invalid {
            field: "partition",
            words,
        };
        if partition == meridian_changes::CONTROL {
            return Err(invalid(
                "the lake's control partition is never split: it holds no dataset's rows".into(),
            ));
        }
        if is_book_partition(partition) {
            return Err(invalid(format!(
                "{partition} is a book partition: the book is split by bor.partitions, never by \
                 SplitPartition"
            )));
        }
        let (dataset, lo, hi) = crate::range::parse(partition);
        let Some(((lo_a, hi_a), (lo_b, hi_b))) = crate::range::halves(lo, hi) else {
            return Err(invalid(format!(
                "range {partition} holds one hash value, which cannot halve"
            )));
        };
        // A range another group writes is its writer's to split.
        self.owned(partition)?;
        self.epoch_now()?;
        self.ask_held(partition)?;
        let recorded = self.split_read(partition)?;
        let mut conn = self.conn()?;
        let mut tx = conn.transaction().map_err(unavailable)?;
        // Its commit waits for the standby as an open's does: the record is
        // written after it (DL 2026-12-24 22:37, 1).
        // INTERIM(v32): a split's commit whose wait for the standby was cancelled is taken as made, since no notice handler is installed to see the warning, and is lost only by a failover to a server without it, until v32 item 2's own connection driver reads it
        tx.batch_execute("SET LOCAL synchronous_commit = on")
            .map_err(unavailable)?;
        // Its batches wait for this one commit (section 6.1).
        lock_dataset(&mut tx, dataset)?;
        let held = tx
            .query_opt(
                &format!(
                    "SELECT head, epoch, origin, closed_at, lo, hi, writer_group, generation,
                            state, {IDENTITY}
                       FROM lake_partition WHERE dataset = $1 FOR UPDATE"
                ),
                &[&partition],
            )
            .map_err(unavailable)?;
        let Some(held) = held.filter(|row| {
            row.get::<_, Option<i64>>(3).is_none()
                && row.get::<_, i32>(4) as u16 == lo
                && row.get::<_, i32>(5) as u16 == hi
        }) else {
            return Err(invalid(format!(
                "{partition} is not a range this lake has open: a dataset not yet written, a \
                 range split before, or no partition of the lake"
            )));
        };
        // Moved to another group since this member last read it (step 3d;
        // ruled 2026-11-14): its writer's to split, never a fence.
        let named = held.get::<_, Option<i32>>(6);
        if self.groups.several() {
            self.groups
                .assign(partition, named.map(|group| group as u32));
            let group = self.groups.owner_by(partition, dataset);
            if group != self.groups.mine() {
                meridian_bus::owners::hand_to_named(group);
                return Err(StoreError::NotOwned {
                    partition: partition.to_string(),
                    group,
                });
            }
        }
        let epoch: i64 = held.get(1);
        // Let go by a move: moving between databases, split where it goes.
        if held.get::<_, &str>(8) == meridian_changes::moves::LET_GO {
            return Err(self.let_go_held(partition));
        }
        // The parent's token as compared, both parts: each child is made at
        // it, never at generation 0 with a live epoch, which a deposed
        // writer of this group at an earlier epoch would be above (R1; M2
        // 3.3, 4.1 E1).
        let (generation, epoch) = self.compared(
            &mut tx,
            held.get(9),
            (held.get(7), epoch),
            "UPDATE lake_partition SET epoch = $2, generation = $3 WHERE dataset = $1",
            partition,
        )?;
        let closing: i64 = held.get(0);
        let origin: String = held.get(2);
        // The parent closes at N with its rows kept; each child opens naming
        // it, numbering from N + 1, its log reaching from there.
        tx.execute(
            "UPDATE lake_partition SET closed_at = head WHERE dataset = $1",
            &[&partition],
        )
        .map_err(unavailable)?;
        let children = [
            crate::range::id(dataset, lo_a, hi_a),
            crate::range::id(dataset, lo_b, hi_b),
        ];
        for (child, (lo, hi)) in children.iter().zip([(lo_a, hi_a), (lo_b, hi_b)]) {
            tx.execute(
                "INSERT INTO lake_partition
                        (dataset, head, epoch, origin, kept_from, in_force, lo, hi, parent,
                         writer_group, generation)
                 VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, $9, $10)",
                &[
                    child,
                    &closing,
                    &epoch,
                    &origin,
                    &(closing + 1),
                    &i32::from(lo),
                    &i32::from(hi),
                    &partition,
                    &named,
                    &generation,
                ],
            )
            .map_err(unavailable)?;
        }
        // The children's tables, made in the split's own transaction: it has
        // read nothing of `lake_row`.
        crate::leaves::ensure_ranges(&mut tx, &children.iter().cloned().collect())
            .map_err(unavailable)?;
        let split = meridian_domain::v1::PartitionSplit {
            parent: partition.to_string(),
            children: children.to_vec(),
            closing_sequence: closing as u64,
            split_by: split_by.to_string(),
            reason: reason.to_string(),
            split_at_ns: now_ns,
        };
        self.log_control(
            &mut tx,
            &[(crate::store::CONTROL_SPLIT, split.encode_to_vec(), now_ns)],
        )?;
        let committed = tx.commit().map_err(unavailable).and_then(|()| {
            // What a test arms to lose this commit's answer.
            meridian_changes::moves::points::reached("lake.split.answered", partition)
                .map_err(StoreError::Unavailable)
        });
        if let Err(unanswered) = committed {
            // Whether it was made is not known: read before the next write.
            if recorded.is_some() {
                self.split_unanswered(partition, &unanswered);
            }
            return Err(unanswered);
        }
        // The children stay with the parent's group (section 6.1).
        self.held_as_their_parent(partition, &children, named.map(|group| group as u32));
        if let Some(read) = recorded {
            self.split_recorded(partition, &children, read);
        }
        Ok(split)
    }

    fn splits(&self) -> Result<Vec<meridian_domain::v1::PartitionSplit>> {
        self.conn()?
            .query(
                "SELECT body FROM lake_control_change WHERE kind = $1 ORDER BY sequence",
                &[&crate::store::CONTROL_SPLIT],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let body: Vec<u8> = row.get(0);
                meridian_domain::v1::PartitionSplit::decode(&body[..]).map_err(unreadable)
            })
            .collect()
    }

    fn source_switches(&self) -> Result<Vec<meridian_domain::v1::SourceSwitched>> {
        self.conn()?
            .query(
                "SELECT body FROM lake_control_change WHERE kind = $1 ORDER BY sequence",
                &[&crate::store::CONTROL_SWITCH],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let body: Vec<u8> = row.get(0);
                meridian_domain::v1::SourceSwitched::decode(&body[..]).map_err(unreadable)
            })
            .collect()
    }

    fn dataset_gaps(&self) -> Result<Vec<meridian_domain::v1::DatasetGap>> {
        self.conn()?
            .query("SELECT body FROM lake_dataset_gap ORDER BY change_id", &[])
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let body: Vec<u8> = row.get(0);
                meridian_domain::v1::DatasetGap::decode(&body[..]).map_err(unreadable)
            })
            .collect()
    }

    fn serve_unkept(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        readers: &[String],
        shard: Option<&ShardStamp>,
        now_ns: i64,
    ) -> Result<Recorded> {
        self.epoch_now()?;
        let several = self.groups.several();
        if !several {
            self.owned(dataset)?;
        }
        // Read before the transaction, as its rows were routed here; split
        // or not is the database's to say where this member knows no ranges.
        let split = !self.groups.ranges_of(dataset).is_empty()
            || open_ranges(&mut *self.conn()?, dataset)?.len() > 1;
        let anchors = crate::service::anchors_of_rows(split, self, dataset, &rows)?;
        self.asked_first(dataset, || Ok(anchors.iter().copied().collect()))?;
        let mut conn = self.conn()?;
        self.placed_first(&mut conn, &[dataset])?;
        transaction::write(&mut conn, unavailable, |tx| {
            // The write's plugin shard's epoch, first (step 3d, checkpoint 5,
            // item 32).
            if let Some(Some(fenced)) = shards_checked(tx, std::iter::once(shard))?.pop() {
                return Err(StoreError::ShardFenced(fenced));
            }
            lock_dataset(tx, dataset)?;
            // Each row in the open range holding its anchor (step 3d):
            // numbered there, its values kept nowhere.
            // With several groups, each range's row taken as a batch takes it,
            // and the rows refused whole where one is held by a move's switch
            // or another group's: the lake routes them again (section 6.8).
            let (ranges, states) = if several {
                open_ranges_taken(&mut **tx, dataset)?
            } else {
                (open_ranges(&mut **tx, dataset)?, BTreeMap::new())
            };
            if ranges.len() > 1 && !split {
                return Err(StoreError::Unavailable(format!(
                    "{dataset} was split as its rows were taken; send them again"
                )));
            }
            let mut by_range: BTreeMap<String, Vec<Observation>> = BTreeMap::new();
            for (row, anchor) in rows.into_iter().zip(anchors) {
                by_range
                    .entry(crate::range::placed(dataset, &ranges, anchor).into_owned())
                    .or_default()
                    .push(row);
            }
            if several {
                let mut parts: BTreeMap<String, Vec<(usize, Vec<Observation>)>> = by_range
                    .keys()
                    .map(|partition| (partition.clone(), vec![(0, Vec::new())]))
                    .collect();
                let mut answered = [Ok(Recorded::default())];
                self.refuse_not_ours(dataset, &states, &mut parts, &mut answered)?;
                let [answered] = answered;
                answered?;
            }
            let mut answer = Recorded::default();
            for (partition, rows) in by_range {
                let (mut head, epoch) = self.head(tx, &partition)?;
                let first = head + 1;
                let done = number(rows, &mut head, now_ns, |_| None, |_| 0);
                if !done.rows.is_empty() {
                    let served = served_of(dataset, &done.rows, first, head, readers, now_ns);
                    tx.execute(
                        "INSERT INTO lake_served
                            (dataset, first_sequence, last_sequence, subjects, fields, readers,
                             at_ns, epoch, partition)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                        &[
                            &served.dataset,
                            &(served.first_sequence as i64),
                            &(served.last_sequence as i64),
                            &served.subjects,
                            &served.fields,
                            &served.readers,
                            &served.at_ns,
                            &(epoch as i64),
                            &partition,
                        ],
                    )
                    .map_err(unavailable)?;
                }
                Self::move_head(tx, &partition, head, 0)?;
                answer.joined(dataset, done, &partition);
                answer.committed_under(&partition, epoch);
            }
            Ok(answer)
        })
    }

    fn read(&self, query: &Query) -> Result<Vec<Observation>> {
        let mut out = Vec::new();
        self.read_each(query, &mut |row| {
            out.push(row);
            Ok(())
        })?;
        Ok(out)
    }

    fn read_each(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        let mut tx = conn
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(unavailable)?;
        // Its heads from this snapshot, where its thread asked (stage C).
        note_snapshot(&mut tx, &query.datasets)?;
        if let When::After(watermark) = &query.when {
            // The rows each partition named recorded after its sequence
            // there, by the partition's own key (contract v19, the plan's Q33).
            // A range named reads on into every range split from it since,
            // each numbering past the sequence named (step 3d; section 6.1),
            // where the watermark does not name that range itself.
            let every = self.served_partitions(&mut tx, &query.datasets)?;
            let mut asked: BTreeMap<String, i64> = BTreeMap::new();
            for (named, sequence) in watermark {
                if query
                    .datasets
                    .iter()
                    .any(|dataset| crate::range::is_of(named, dataset))
                {
                    asked.insert(named.clone(), *sequence as i64);
                }
            }
            for (named, sequence) in watermark {
                let (dataset, lo, hi) = crate::range::parse(named);
                if !query.datasets.iter().any(|d| d == dataset) {
                    continue;
                }
                for partition in &every {
                    let (of, from, to) = crate::range::parse(partition);
                    if of == dataset && partition != named && lo <= from && to <= hi {
                        asked.entry(partition.clone()).or_insert(*sequence as i64);
                    }
                }
            }
            let (partitions, after): (Vec<String>, Vec<i64>) = asked.into_iter().unzip();
            let datasets: Vec<String> = partitions
                .iter()
                .map(|p| crate::range::dataset_of(p).to_string())
                .collect();
            let cut_off = if query.as_of_ns == 0 {
                i64::MAX
            } else {
                query.as_of_ns
            };
            // A chunk at a time from one portal, in the order the rows were
            // recorded, each handed on as it is decoded (stage M; the store
            // memory audit of 2026-11-09, item 4): a catch-up from an old
            // watermark is the whole dataset, and was read whole, decoded
            // and sorted before the first row was handed on. The version in
            // force of each row key among those after the watermark is
            // chosen by the database, by the order versions take force in
            // (ruling 1006 (b): published time, then version), as
            // `memory::as_of` chose it; every version where the read asks
            // for every one, by the time each was recorded.
            let chosen = if query.published_as_of_ns != 0 {
                "SELECT body FROM lake_row
                   JOIN unnest($1::text[], $2::bigint[], $6::text[]) AS asked(partition, after, dataset)
                     ON lake_row.dataset = asked.dataset AND lake_row.sequence > asked.after
                    AND coalesce(lake_row.partition, lake_row.dataset) = asked.partition
                  WHERE subjects && $3 AND data_type = $4 AND recorded_at_ns <= $5
                  ORDER BY lake_row.dataset, row_key, version"
            } else if crate::store::every_version(query) {
                "SELECT body FROM lake_row
                   JOIN unnest($1::text[], $2::bigint[], $6::text[]) AS asked(partition, after, dataset)
                     ON lake_row.dataset = asked.dataset AND lake_row.sequence > asked.after
                    AND coalesce(lake_row.partition, lake_row.dataset) = asked.partition
                  WHERE subjects && $3 AND data_type = $4 AND recorded_at_ns <= $5
                  ORDER BY lake_row.dataset, sequence"
            } else {
                "SELECT body FROM (
                     SELECT DISTINCT ON (lake_row.dataset, row_key) body,
                            lake_row.dataset AS in_dataset, sequence AS at_sequence
                       FROM lake_row
                       JOIN unnest($1::text[], $2::bigint[], $6::text[]) AS asked(partition, after, dataset)
                         ON lake_row.dataset = asked.dataset AND lake_row.sequence > asked.after
                        AND coalesce(lake_row.partition, lake_row.dataset) = asked.partition
                      WHERE subjects && $3 AND data_type = $4 AND recorded_at_ns <= $5
                      ORDER BY lake_row.dataset, row_key,
                               COALESCE(published_at_ns, 0) DESC, version DESC
                 ) AS in_force
                 ORDER BY in_dataset, at_sequence"
            };
            let data_type = query.data_type.code();
            let params: [&(dyn postgres::types::ToSql + Sync); 6] = [
                &partitions,
                &after,
                &query.subjects,
                &data_type,
                &cut_off,
                &datasets,
            ];
            let portal = tx.bind(chosen, &params).map_err(unavailable)?;
            // As published by a time (contract v27, W10.6): each row key's
            // versions read together, the one in force by then kept as they
            // are read ([`crate::read::ByPublished`]), as `as_published`
            // chose from every version held.
            let mut by_published = (query.published_as_of_ns != 0)
                .then(|| crate::read::ByPublished::new(query.published_as_of_ns));
            loop {
                let rows = tx.query_portal(&portal, READ_CHUNK).map_err(unavailable)?;
                if rows.is_empty() {
                    break;
                }
                let mut chunk = Vec::with_capacity(rows.len());
                for row in rows {
                    let body: &[u8] = row.get(0);
                    chunk.push(Observation::decode(query.data_type, body).map_err(unreadable)?);
                }
                let assessments = assessments_of(&mut tx, &chunk)?;
                let amendments = amendments_for(&mut tx, &chunk)?;
                as_flagged(&mut chunk, &amendments, query.as_of_ns);
                as_assessed(&mut chunk, &assessments, query.as_of_ns);
                for row in chunk {
                    match by_published.as_mut() {
                        Some(choosing) => {
                            if let Some(chosen) = choosing.admit(row) {
                                each(chosen)?;
                            }
                        }
                        None => each(row)?,
                    }
                }
            }
            drop(portal);
            tx.commit().map_err(unavailable)?;
            if let Some(chosen) = by_published.and_then(crate::read::ByPublished::finish) {
                each(chosen)?;
            }
            return Ok(());
        }
        let kinds: Vec<i16> = query.kinds.iter().map(|k| *k as i16).collect();
        // Every range of the datasets: the read reads their tables alone.
        let partitions = self.served_partitions(&mut tx, &query.datasets)?;
        let cut_off = if query.as_of_ns == 0 {
            i64::MAX
        } else {
            query.as_of_ns
        };
        let (date, from, until, at): (Option<String>, i64, i64, i64) = match &query.when {
            When::Latest { at_ns } => (
                None,
                i64::MIN,
                i64::MAX,
                if *at_ns == 0 { i64::MAX } else { *at_ns },
            ),
            When::BusinessDate(date) => (Some(date.to_string()), i64::MIN, i64::MAX, i64::MAX),
            When::Range { from_ns, until_ns } => (
                None,
                *from_ns,
                if *until_ns == 0 { i64::MAX } else { *until_ns },
                i64::MAX,
            ),
            When::After(_) => unreachable!("answered above"),
        };
        // The latest chosen in SQL where the read lets it (found on dev
        // 2026-10-26: every row a chain's dataset kept was loaded to choose
        // a few hundred); never where every version is answered.
        let every_version = crate::store::every_version(query);
        let latest =
            query.latest_only && matches!(query.when, When::Latest { .. }) && !every_version;
        if latest {
            // Its plan is a few hundred index probes, estimated as if each
            // ran a key's whole history: compiled, it took a second more
            // than it ran (ruling 770's bench), so never compiled.
            tx.batch_execute("SET LOCAL jit = off")
                .map_err(unavailable)?;
        }
        // Every row the database answers is a row key's version in force,
        // or one of every version where every one is asked: none is chosen
        // here, so each is handed on as it is read.
        // A read as published by a time: a rate's rows in force by then
        // chosen by the database; any other's, whose published time only
        // its body holds, chosen here a row key at a time as they are read.
        let published = query.published_as_of_ns != 0;
        let mut by_published = (published && query.data_type != DataType::Rate)
            .then(|| crate::read::ByPublished::new(query.published_as_of_ns));
        let cut_published = published && by_published.is_none();
        // Now and unwindowed, from `lake_latest` once it holds every key
        // (step 3d).
        let now_unwindowed = query.as_of_ns == 0
            && date.is_none()
            && from == i64::MIN
            && until == i64::MAX
            && at == i64::MAX;
        let from_latest = latest && now_unwindowed && self.latest_all(&mut tx)?;
        let sql = if from_latest {
            LATEST_NOW.as_str()
        } else if latest && query.data_type == DataType::Rate {
            LATEST_BY_PUBLISHED.as_str()
        } else if latest {
            LATEST.as_str()
        } else if cut_published {
            IN_FORCE_PUBLISHED
        } else if published {
            EVERY_VERSION_BY_KEY
        } else if every_version {
            EVERY_VERSION
        } else {
            IN_FORCE
        };
        let code = query.data_type.code();
        let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![
            &query.datasets,
            &query.subjects,
            &code,
            &kinds,
            &query.interval_ns,
            &cut_off,
            &date,
            &from,
            &until,
            &at,
            &partitions,
        ];
        if cut_published {
            params.push(&query.published_as_of_ns);
        }
        // A chunk at a time from one portal, each chunk's assessments read
        // beside it, each row handed on as it is decoded: never the whole
        // result held, as the database sent it or decoded (found on dev
        // 2026-11-09: the lake OOMKilled at 1 GiB, twice, by a chain's
        // statistics read a page at a time, each page every version).
        let portal = tx.bind(sql, &params[..]).map_err(unavailable)?;
        loop {
            let rows = tx.query_portal(&portal, READ_CHUNK).map_err(unavailable)?;
            if rows.is_empty() {
                break;
            }
            let mut chunk = Vec::with_capacity(rows.len());
            for row in rows {
                let body: &[u8] = row.get(0);
                chunk.push(Observation::decode(query.data_type, body).map_err(unreadable)?);
            }
            let assessments = assessments_of(&mut tx, &chunk)?;
            let amendments = amendments_for(&mut tx, &chunk)?;
            as_flagged(&mut chunk, &amendments, query.as_of_ns);
            as_assessed(&mut chunk, &assessments, query.as_of_ns);
            for row in chunk {
                match by_published.as_mut() {
                    Some(choosing) => {
                        if let Some(chosen) = choosing.admit(row) {
                            each(chosen)?;
                        }
                    }
                    None => each(row)?,
                }
            }
        }
        drop(portal);
        tx.commit().map_err(unavailable)?;
        if let Some(chosen) = by_published.and_then(crate::read::ByPublished::finish) {
            each(chosen)?;
        }
        Ok(())
    }

    fn rows_at(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        if places.is_empty() {
            return Ok(Vec::new());
        }
        let (datasets, sequences): (Vec<String>, Vec<i64>) = places
            .iter()
            .map(|(dataset, sequence, _)| (dataset.clone(), *sequence as i64))
            .unzip();
        self.reaches_all_of(&datasets)?;
        let mut conn = self.conn()?;
        let mut tx = conn
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(unavailable)?;
        // Its heads from this snapshot, where its thread asked (stage C).
        note_snapshot(
            &mut tx,
            &places.iter().map(|(d, _, _)| d.clone()).collect::<Vec<_>>(),
        )?;
        let code = data_type.code();
        // Each place by the month's unique (dataset, sequence) index alone:
        // its data type named so no index leads with it. A month not yet
        // analysed otherwise took the subject index, whose sequence follows
        // the subject, and scanned the dataset's every row of the type for
        // each place -- a page's 500 places in seconds, its burst past the
        // pool's wait (CI run 43560029609; base fd50b1b0 the same, half its
        // runs).
        let found = tx
            .query(
                "SELECT r.body, p.n
                   FROM unnest($1::text[], $2::bigint[]) WITH ORDINALITY AS p(dataset, sequence, n)
                   JOIN lake_row r ON r.dataset = p.dataset AND r.sequence = p.sequence
                  WHERE r.data_type + 0::smallint = $3
                  ORDER BY p.n",
                &[&datasets, &sequences, &code],
            )
            .map_err(unavailable)?;
        // Two ranges split from one number on from the same sequence: each
        // place's own row by its key's hash.
        let mut out = Vec::with_capacity(found.len());
        for row in found {
            let at = row.get::<_, i64>(1) as usize - 1;
            let body: &[u8] = row.get(0);
            let found = Observation::decode(data_type, body).map_err(unreadable)?;
            if crate::range::key_hash(&found.meta().row_key) == places[at].2 {
                out.push(found);
            }
        }
        let mut named: Vec<String> = datasets;
        named.sort();
        named.dedup();
        let amendments = amendments_for(&mut tx, &out)?;
        let assessments = assessments_of(&mut tx, &out)?;
        tx.commit().map_err(unavailable)?;
        as_flagged(&mut out, &amendments, as_of_ns);
        as_assessed(&mut out, &assessments, as_of_ns);
        Ok(out)
    }

    fn listing(
        &self,
        datasets: &[String],
        subjects: &[String],
        as_of_ns: i64,
    ) -> Result<Vec<Listed>> {
        let mut conn = self.conn()?;
        let mut tx = conn
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(unavailable)?;
        // Its heads from this snapshot, where its thread asked (stage C).
        note_snapshot(&mut tx, datasets)?;
        let cut_off = if as_of_ns == 0 { i64::MAX } else { as_of_ns };
        let partitions = self.served_partitions(&mut tx, datasets)?;
        let rows = tx
            .query(LISTING, &[&datasets, &subjects, &cut_off, &partitions])
            .map_err(unavailable)?;
        tx.commit().map_err(unavailable)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let body: Option<Vec<u8>> = row.get(4);
            if let Some(body) = body {
                let observation =
                    Observation::decode(DataType::Series, &body).map_err(unreadable)?;
                out.extend(listed_of(&observation));
                continue;
            }
            let expires: Option<String> = row.get(2);
            let kind: Option<i16> = row.get(3);
            out.push(Listed {
                dataset: row.get(0),
                series: row.get::<_, Option<String>>(1).unwrap_or_default(),
                expires: expires.and_then(|date| Date::parse(&date).ok()),
                listed_type: InstrumentType::try_from(i32::from(kind.unwrap_or(0)))
                    .unwrap_or(InstrumentType::ListedOption),
            });
        }
        Ok(out)
    }

    fn heads(&self) -> Result<BTreeMap<String, u64>> {
        let heads = self.listed(|conn| {
            conn.query("SELECT dataset, head FROM lake_partition", &[])
                .map_err(unavailable)
        })?;
        Ok(heads
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1) as u64))
            .collect())
    }

    fn counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        Ok(self
            .counted(|_, several| {
                format!(
                    "SELECT {}, count(*), count(*) FILTER (WHERE r.unconverted)
                       FROM lake_row r GROUP BY 1",
                    counted::of_row(several)
                )
            })?
            .into_iter()
            .map(|(dataset, [rows, unconverted])| (dataset, (rows, unconverted)))
            .collect())
    }

    fn rows_in_force(&self) -> Result<BTreeMap<String, u64>> {
        // The catalogue's own figure, kept as each batch commits: no row
        // read, no month table locked (v31a.17).
        Ok(self
            .counted(|_, _| {
                "SELECT dataset, in_force FROM lake_partition WHERE in_force > 0".to_string()
            })?
            .into_iter()
            .map(|(dataset, [rows])| (dataset, rows))
            .collect())
    }

    fn unconverted_counts(&self) -> Result<BTreeMap<String, u64>> {
        // Read from lake_row_unconverted, which holds only these rows
        // (migration 6), each counted while it is its row key's version in
        // force (ruling 1006 (c)).
        Ok(self
            .counted(unconverted_counts_statement)?
            .into_iter()
            .map(|(dataset, [count])| (dataset, count))
            .collect())
    }

    fn lowest_kept(&self, partition: &str) -> Result<Option<u64>> {
        self.reaches_all_of(&[partition.to_string()])?;
        let found: Option<i64> = self
            .conn()?
            .query_one(
                "SELECT min(sequence) FROM lake_row
                  WHERE dataset = $2 AND (partition = $1 OR (partition IS NULL AND dataset = $1))",
                &[&partition, &crate::range::dataset_of(partition)],
            )
            .map_err(unavailable)?
            .get(0);
        Ok(found.map(|sequence| sequence as u64))
    }

    fn set_priority(
        &self,
        priority: &SourcePriority,
        against_updated_at_ns: i64,
    ) -> Result<std::result::Result<SourcePriority, Stale>> {
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // One change to a priority at a time, so two against one read cannot
            // both pass the guard.
            tx.execute("SELECT pg_advisory_xact_lock($1)", &[&(SCHEMA_LOCK + 1)])
                .map_err(unavailable)?;
            let standing = tx
                .query_opt(
                    "SELECT priority FROM lake_priority_change
                  WHERE data_type = $1 AND kind = $2 ORDER BY change_id DESC LIMIT 1",
                    &[&priority.data_type, &priority.kind],
                )
                .map_err(unavailable)?
                .map(|r| {
                    let body: Vec<u8> = r.get(0);
                    SourcePriority::decode(&body[..]).map_err(unreadable)
                })
                .transpose()?
                .map_or(0, |p| p.updated_at_ns);
            if standing != against_updated_at_ns {
                return Ok(Err(Stale {
                    standing_at_ns: standing,
                }));
            }
            tx.execute(
                "INSERT INTO lake_priority_change (data_type, kind, priority, changed_at_ns)
             VALUES ($1, $2, $3, $4)",
                &[
                    &priority.data_type,
                    &priority.kind,
                    &priority.encode_to_vec(),
                    &priority.updated_at_ns,
                ],
            )
            .map_err(unavailable)?;
            self.log_control(
                tx,
                &[(
                    crate::store::CONTROL_PRIORITY,
                    priority.encode_to_vec(),
                    priority.updated_at_ns,
                )],
            )?;
            Ok(Ok(priority.clone()))
        })
    }

    fn priorities(&self) -> Result<Vec<SourcePriority>> {
        self.conn()?
            .query(
                "SELECT DISTINCT ON (data_type, kind) priority FROM lake_priority_change
                  ORDER BY data_type, kind, change_id DESC",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|r| {
                let body: Vec<u8> = r.get(0);
                SourcePriority::decode(&body[..]).map_err(unreadable)
            })
            .collect()
    }

    fn priority_changes(&self) -> Result<Vec<SourcePriority>> {
        self.conn()?
            .query(
                "SELECT priority FROM lake_priority_change ORDER BY change_id",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|r| {
                let body: Vec<u8> = r.get(0);
                SourcePriority::decode(&body[..]).map_err(unreadable)
            })
            .collect()
    }

    fn record_want(&self, change: &WantChange) -> Result<()> {
        let want = change.want.as_ref().map(|w| w.encode_to_vec());
        self.conn()?
            .execute(
                "INSERT INTO lake_want_change
                        (want_id, dataset, change, subjects, reason, by_whom, want, at_ns)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                &[
                    &change.want_id,
                    &change.dataset,
                    &change.kind.code(),
                    &change.subjects,
                    &change.reason,
                    &change.by,
                    &want,
                    &change.at_ns,
                ],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    fn want_changes(&self) -> Result<Vec<WantChange>> {
        self.conn()?
            .query(
                "SELECT want_id, dataset, change, subjects, reason, by_whom, want, at_ns
                   FROM lake_want_change ORDER BY change_id",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|r| {
                let want: Option<Vec<u8>> = r.get(6);
                Ok(WantChange {
                    want_id: r.get(0),
                    dataset: r.get(1),
                    kind: WantChangeKind::from_code(r.get(2)).ok_or_else(|| {
                        StoreError::Unavailable("a want change of no kind".into())
                    })?,
                    subjects: r.get(3),
                    reason: r.get(4),
                    by: r.get(5),
                    want: want
                        .map(|w| ObservationsWantedEvent::decode(&w[..]).map_err(unreadable))
                        .transpose()?,
                    at_ns: r.get(7),
                })
            })
            .collect()
    }

    fn served(&self) -> Result<Vec<Served>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, first_sequence, last_sequence, subjects, fields, readers, at_ns
                   FROM lake_served ORDER BY served_id",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|r| Served {
                dataset: r.get(0),
                first_sequence: r.get::<_, i64>(1) as u64,
                last_sequence: r.get::<_, i64>(2) as u64,
                subjects: r.get(3),
                fields: r.get(4),
                readers: r.get(5),
                at_ns: r.get(6),
            })
            .collect())
    }

    fn remove_before(
        &self,
        dataset: &str,
        recorded_before_ns: i64,
        why: &str,
        now_ns: i64,
    ) -> Result<u64> {
        let several = self.groups.several();
        if !several {
            self.owned(dataset)?;
        }
        self.epoch_now()?;
        for range in self.held_ranges(dataset) {
            // One its row here gives another group is not compared below.
            let named = self.range_tip(&range)?.and_then(|tip| tip.writer_group);
            let group = self.group_named(&range, named.map(|group| group as i32));
            if !several || group == self.groups.mine() {
                self.ask_held(&range)?;
            }
        }
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // A dataset's rows before a time, however many: without the
            // serving session's statement_timeout (section 10a).
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            // The partition held as a batch holds it, so no row key's next
            // version is recorded between finding a key left with none and
            // counting it out of the rows in force (contract v29, ruling 619
            // (2); migration 8).
            // Every range of the dataset held as a batch holds it (step 3d).
            lock_dataset(tx, dataset)?;
            let partitions = partitions_of(&mut **tx, &[dataset.to_string()])?;
            // With several groups, each group's own ranges, as this database's
            // rows name them (step 3d; section 6.4): a dataset whose ranges sit
            // in several groups and databases has each range's retention kept
            // by its own writer, in the database where it is read.
            let mut ours: Vec<String> = Vec::new();
            for held in tx
                .query(
                    &format!(
                        "SELECT dataset, epoch, writer_group, generation, state, {IDENTITY},
                                head
                           FROM lake_partition WHERE dataset = ANY($1)
                          ORDER BY dataset FOR UPDATE"
                    ),
                    &[&partitions],
                )
                .map_err(unavailable)?
            {
                let partition: String = held.get(0);
                if several {
                    let group = self.group_named(&partition, held.get(2));
                    if group != self.groups.mine() {
                        // A lineage's range a move copied here, read where it
                        // stays: its copies go by the same retention, with it.
                        let here = held.get::<_, i64>(6) as u64;
                        if !self.serves(&partition, held.get(2), here) {
                            ours.push(partition);
                        }
                        continue;
                    }
                }
                // A range let go by a move: its rows here go by the same
                // retention, as a copy's do, and its pointer admits nothing
                // and is never raised (3.3; review-b1-pr2 B-4).
                if held.get::<_, &str>(4) != meridian_changes::moves::LET_GO {
                    self.compared(
                        tx,
                        held.get(5),
                        (held.get(3), held.get(1)),
                        "UPDATE lake_partition SET epoch = $2, generation = $3 WHERE dataset = $1",
                        &partition,
                    )?;
                }
                ours.push(partition);
            }
            if several && ours.is_empty() {
                return Ok(0);
            }
            // The rows removed, and the row keys left with no version kept: a
            // key whose later version stays is still in force at it. Each range
            // its own: its last row removed, and its keys gone where their last
            // version was. With several groups, only this group's ranges' rows,
            // a key kept where another range keeps any version of it.
            let (only, kept) = if several {
                (
                    "AND coalesce(partition, dataset) = ANY($3)",
                    "(k.recorded_at_ns >= $2 OR NOT coalesce(k.partition, k.dataset) = ANY($3))",
                )
            } else {
                ("", "k.recorded_at_ns >= $2")
            };
            let sql = format!(
                "WITH gone AS (
                DELETE FROM lake_row WHERE dataset = $1 AND recorded_at_ns < $2 {only}
                RETURNING coalesce(partition, dataset) AS partition, data_type, row_key,
                          sequence, version),
             per_key AS (
                SELECT DISTINCT ON (data_type, row_key) partition, data_type, row_key
                  FROM gone ORDER BY data_type, row_key, version DESC),
             keys_gone AS (
                SELECT g.partition, count(*) AS n FROM per_key g
                 WHERE NOT EXISTS (
                       SELECT 1 FROM lake_row k
                        WHERE k.dataset = $1 AND k.data_type = g.data_type
                          AND k.row_key = g.row_key AND {kept})
                 GROUP BY g.partition),
             rows_gone AS (
                SELECT partition, count(*) AS n, max(sequence) AS last FROM gone
                 GROUP BY partition)
             SELECT r.partition, r.n, r.last, coalesce(k.n, 0)
               FROM rows_gone r LEFT JOIN keys_gone k USING (partition)"
            );
            let gone = if several {
                tx.query(&sql, &[&dataset, &recorded_before_ns, &ours])
            } else {
                tx.query(&sql, &[&dataset, &recorded_before_ns])
            }
            .map_err(unavailable)?;
            let mut removed = 0u64;
            for range in &gone {
                let partition: String = range.get(0);
                removed += range.get::<_, i64>(1) as u64;
                let last_gone: Option<i64> = range.get(2);
                let keys_gone = range.get::<_, i64>(3);
                // The log reaches no lower than the rows removed (step 3a): a
                // follower behind them reloads the partition at its head.
                tx.execute(
                    "UPDATE lake_partition SET in_force = greatest(in_force - $2, 0),
                        kept_from = greatest(kept_from, $3)
                  WHERE dataset = $1",
                    &[&partition, &keys_gone, &(last_gone.unwrap_or(0) + 1)],
                )
                .map_err(unavailable)?;
            }
            if removed > 0 {
                // `lake_latest` kept with the rows (step 3d): a key whose latest
                // version went is gone whole, its earlier versions recorded
                // before it; a key whose version in force went (a rate's, by
                // published time) is in force at the one left that takes it.
                tx.execute(
                    "DELETE FROM lake_latest l
                  WHERE l.dataset = $1
                    AND NOT EXISTS (SELECT 1 FROM lake_row r
                                     WHERE r.dataset = l.dataset AND r.data_type = l.data_type
                                       AND r.row_key = l.row_key AND r.version = l.version)",
                    &[&dataset],
                )
                .map_err(unavailable)?;
                tx.execute(
                    "UPDATE lake_latest l
                    SET (force_partition, force_sequence, force_version, force_published,
                         force_valid_from, subject, kind, venue_id, interval_ns, latest_key,
                         quality) =
                        (SELECT coalesce(r.partition, r.dataset), r.sequence, r.version,
                                r.published_at_ns, r.valid_from_ns, r.subject, r.kind,
                                r.venue_id, r.interval_ns, r.latest_key, r.quality
                           FROM lake_row r
                          WHERE r.dataset = l.dataset AND r.data_type = l.data_type
                            AND r.row_key = l.row_key
                          ORDER BY coalesce(r.published_at_ns, 0) DESC, r.version DESC
                          LIMIT 1)
                  WHERE l.dataset = $1
                    AND NOT EXISTS (SELECT 1 FROM lake_row f
                                     WHERE f.dataset = l.dataset AND f.data_type = l.data_type
                                       AND f.row_key = l.row_key
                                       AND f.version = l.force_version)",
                    &[&dataset],
                )
                .map_err(unavailable)?;
                tx.execute(
                "INSERT INTO lake_removal (dataset, rows_removed, recorded_before_ns, why, at_ns)
                 VALUES ($1, $2, $3, $4, $5)",
                &[
                    &dataset,
                    &(removed as i64),
                    &recorded_before_ns,
                    &why,
                    &now_ns,
                ],
            )
            .map_err(unavailable)?;
            }
            Ok(removed)
        })
    }

    fn removals(&self) -> Result<Vec<Removal>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, rows_removed, recorded_before_ns, why, at_ns
                   FROM lake_removal ORDER BY removal_id",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|r| Removal {
                dataset: r.get(0),
                rows: r.get::<_, i64>(1) as u64,
                recorded_before_ns: r.get(2),
                why: r.get(3),
                at_ns: r.get(4),
            })
            .collect())
    }

    fn count_miss(&self, instance: &str, at_ns: i64) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO lake_miss (instance, misses, last_at_ns) VALUES ($1, 1, $2)
                 ON CONFLICT (instance) DO UPDATE
                    SET misses = lake_miss.misses + 1, last_at_ns = excluded.last_at_ns",
                &[&instance, &at_ns],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    fn miss_counts(&self) -> Result<BTreeMap<String, u64>> {
        Ok(self
            .conn()?
            .query("SELECT instance, misses FROM lake_miss", &[])
            .map_err(unavailable)?
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1) as u64))
            .collect())
    }

    fn keep_alias(&self, replaced: &str, stays: &str, at_ns: i64) -> Result<()> {
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let kept = tx
                .execute(
                    "INSERT INTO lake_alias (replaced, stays, heard_at_ns) VALUES ($1, $2, $3)
                 ON CONFLICT (replaced) DO NOTHING",
                    &[&replaced, &stays, &at_ns],
                )
                .map_err(unavailable)?;
            // Logged once, when first kept: an alias heard again changes nothing.
            if kept == 1 {
                self.log_control(
                    tx,
                    &[(
                        crate::store::CONTROL_ALIAS,
                        crate::store::alias_body(replaced, stays, at_ns),
                        at_ns,
                    )],
                )?;
            }
            Ok(())
        })
    }

    fn anchors(
        &self,
        dataset: &str,
        keys: &[(i16, String)],
    ) -> Result<BTreeMap<(i16, String), u16>> {
        if keys.is_empty() {
            return Ok(BTreeMap::new());
        }
        let (types, row_keys): (Vec<i16>, Vec<String>) = keys.iter().cloned().unzip();
        // One lateral probe a key, led by it, as the write path's own
        // (`lake_latest_by_key`; the dataset named as no index takes it).
        let rows = self
            .conn()?
            .query(
                "SELECT k.data_type, k.row_key, l.anchor
                   FROM unnest($2::smallint[], $3::text[]) AS k(data_type, row_key)
                  CROSS JOIN LATERAL (
                        SELECT anchor FROM lake_latest
                         WHERE row_key = k.row_key AND (dataset || '') = $1
                           AND data_type = k.data_type
                         LIMIT 1) AS l
                  WHERE l.anchor IS NOT NULL",
                &[&dataset, &types, &row_keys],
            )
            .map_err(unavailable)?;
        Ok(rows
            .iter()
            .map(|row| {
                (
                    (row.get::<_, i16>(0), row.get::<_, String>(1)),
                    row.get::<_, i32>(2) as u16,
                )
            })
            .collect())
    }

    fn aliases(&self) -> Result<BTreeMap<String, String>> {
        Ok(self
            .conn()?
            .query("SELECT replaced, stays FROM lake_alias", &[])
            .map_err(unavailable)?
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect())
    }

    fn keep_configuration(&self, event: &EntitlementsChangedEvent) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO lake_configuration (one, event, heard_at_ns) VALUES (true, $1, $2)
                 ON CONFLICT (one) DO UPDATE SET event = excluded.event,
                        heard_at_ns = excluded.heard_at_ns",
                &[&event.encode_to_vec(), &event.changed_at_ns],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    fn configuration(&self) -> Result<Option<EntitlementsChangedEvent>> {
        self.conn()?
            .query_opt("SELECT event FROM lake_configuration", &[])
            .map_err(unavailable)?
            .map(|r| {
                let body: Vec<u8> = r.get(0);
                EntitlementsChangedEvent::decode(&body[..]).map_err(unreadable)
            })
            .transpose()
    }

    fn dated_range(&self, dataset: &str) -> Result<Option<(String, String)>> {
        let mut conn = self.conn()?;
        let partitions = self.served_partitions(&mut *conn, &[dataset.to_string()])?;
        let row = conn
            .query_one(
                "SELECT min(business_date)::text, max(business_date)::text FROM lake_row
                  WHERE dataset = $1 AND business_date IS NOT NULL
                    AND (partition = ANY($2) OR partition IS NULL)",
                &[&dataset, &partitions],
            )
            .map_err(unavailable)?;
        let first: Option<String> = row.get(0);
        let last: Option<String> = row.get(1);
        Ok(first.zip(last))
    }

    fn read_dataset(
        &self,
        dataset: &str,
        data_type: crate::row::DataType,
        as_of_ns: i64,
        published_as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        let cut_off = if as_of_ns == 0 { i64::MAX } else { as_of_ns };
        let mut conn = self.conn()?;
        if published_as_of_ns != 0 {
            // Each row key's versions together, a chunk at a time, each
            // key's version in force by the published-time cut kept as
            // they are read: never every version held (found 2026-11-09).
            let mut tx = conn
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .map_err(unavailable)?;
            let code = data_type.code();
            let partitions = self.served_partitions(&mut tx, &[dataset.to_string()])?;
            let portal = tx
                .bind(
                    "SELECT body FROM lake_row
                      WHERE dataset = $1 AND data_type = $2 AND recorded_at_ns <= $3
                        AND (partition = ANY($4) OR partition IS NULL)
                      ORDER BY row_key, version",
                    &[&dataset, &code, &cut_off, &partitions],
                )
                .map_err(unavailable)?;
            let mut choosing = crate::read::ByPublished::new(published_as_of_ns);
            let mut out = Vec::new();
            loop {
                let rows = tx.query_portal(&portal, READ_CHUNK).map_err(unavailable)?;
                if rows.is_empty() {
                    break;
                }
                for row in rows {
                    let body: &[u8] = row.get(0);
                    let row = Observation::decode(data_type, body).map_err(unreadable)?;
                    out.extend(choosing.admit(row));
                }
            }
            drop(portal);
            out.extend(choosing.finish());
            out.sort_by_key(|row| row.meta().sequence);
            let assessments = assessments_of(&mut tx, &out)?;
            tx.commit().map_err(unavailable)?;
            as_assessed(&mut out, &assessments, as_of_ns);
            return Ok(out);
        }
        // One snapshot, as every other read of a dataset's rows has: what
        // it answers is chosen from the rows it reads beside them.
        let mut tx = read_only(&mut conn)?;
        let partitions = self.served_partitions(&mut tx, &[dataset.to_string()])?;
        let rows = tx
            .query(
                "SELECT body FROM lake_row
                  WHERE dataset = $1 AND data_type = $2 AND recorded_at_ns <= $3
                    AND (partition = ANY($4) OR partition IS NULL)
                  ORDER BY sequence",
                &[&dataset, &data_type.code(), &cut_off, &partitions],
            )
            .map_err(unavailable)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let body: Vec<u8> = row.get(0);
            out.push(Observation::decode(data_type, &body).map_err(unreadable)?);
        }
        let mut out = as_of(out, as_of_ns);
        let assessments = assessments_of(&mut tx, &out)?;
        tx.commit().map_err(unavailable)?;
        as_assessed(&mut out, &assessments, as_of_ns);
        Ok(out)
    }

    fn read_dataset_each(
        &self,
        dataset: &str,
        data_type: crate::row::DataType,
        as_of_ns: i64,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        // Each row key at its version in force by the cut-off, chosen by
        // the database by the order versions take force in (ruling 1006
        // (b)), as `as_of` chose it; read a chunk at a time from one portal,
        // each chunk's assessments beside it (stage M).
        let cut_off = if as_of_ns == 0 { i64::MAX } else { as_of_ns };
        let code = data_type.code();
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            let partitions = self.served_partitions(&mut **tx, &[dataset.to_string()])?;
            let portal = tx
                .bind(
                    "SELECT body FROM (
                     SELECT DISTINCT ON (row_key) body, sequence AS at_sequence
                       FROM lake_row
                      WHERE dataset = $1 AND data_type = $2 AND recorded_at_ns <= $3
                        AND (partition = ANY($4) OR partition IS NULL)
                      ORDER BY row_key, COALESCE(published_at_ns, 0) DESC, version DESC
                 ) AS in_force
                 ORDER BY at_sequence",
                    &[&dataset, &code, &cut_off, &partitions],
                )
                .map_err(unavailable)?;
            loop {
                let rows = tx.query_portal(&portal, READ_CHUNK).map_err(unavailable)?;
                if rows.is_empty() {
                    break;
                }
                let mut chunk = Vec::with_capacity(rows.len());
                for row in rows {
                    let body: &[u8] = row.get(0);
                    chunk.push(Observation::decode(data_type, body).map_err(unreadable)?);
                }
                let assessments = assessments_of(&mut **tx, &chunk)?;
                as_assessed(&mut chunk, &assessments, as_of_ns);
                for row in chunk {
                    each(row)?;
                }
            }
            Ok(())
        })
    }

    fn read_dataset_versions(
        &self,
        dataset: &str,
        data_type: crate::row::DataType,
    ) -> Result<Vec<Observation>> {
        let mut conn = self.conn()?;
        let mut tx = read_only(&mut conn)?;
        let partitions = self.served_partitions(&mut tx, &[dataset.to_string()])?;
        let rows = tx
            .query(
                "SELECT body FROM lake_row
                  WHERE dataset = $1 AND data_type = $2
                    AND (partition = ANY($3) OR partition IS NULL)
                  ORDER BY sequence",
                &[&dataset, &data_type.code(), &partitions],
            )
            .map_err(unavailable)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let body: Vec<u8> = row.get(0);
            out.push(Observation::decode(data_type, &body).map_err(unreadable)?);
        }
        let assessments = assessments_of(&mut tx, &out)?;
        tx.commit().map_err(unavailable)?;
        as_assessed(&mut out, &assessments, 0);
        Ok(out)
    }

    fn dated_on(
        &self,
        dataset: &str,
        dates: &[String],
        after: u64,
        most: usize,
    ) -> Result<Vec<Observation>> {
        let mut conn = self.conn()?;
        let mut tx = conn
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(unavailable)?;
        // By the key, from where the last chunk ended: each chunk an index
        // range, never the dataset sorted again.
        let partitions = self.served_partitions(&mut tx, &[dataset.to_string()])?;
        let mut rows = tx
            .query(
                "SELECT data_type, body, sequence, row_key FROM lake_row
                  WHERE dataset = $1 AND sequence > $2
                    AND business_date = ANY($3::text[]::date[])
                    AND (partition = ANY($5) OR partition IS NULL)
                  ORDER BY sequence, row_key
                  LIMIT $4",
                &[
                    &dataset,
                    &(after as i64),
                    &dates,
                    &i64::try_from(most).unwrap_or(i64::MAX),
                    &partitions,
                ],
            )
            .map_err(unavailable)?;
        // Two ranges split from one number on from the same sequence: a
        // chunk ends after every row at its last sequence, never between
        // them, as the next starts after that sequence (step 3d).
        if rows.len() == most {
            if let Some(last) = rows.last() {
                let (at, key): (i64, String) = (last.get(2), last.get(3));
                rows.extend(
                    tx.query(
                        "SELECT data_type, body, sequence, row_key FROM lake_row
                          WHERE dataset = $1 AND sequence = $2 AND row_key > $3
                            AND business_date = ANY($4::text[]::date[])
                            AND (partition = ANY($5) OR partition IS NULL)
                          ORDER BY row_key",
                        &[&dataset, &at, &key, &dates, &partitions],
                    )
                    .map_err(unavailable)?,
                );
            }
        }
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let code: i16 = row.get(0);
            let body: &[u8] = row.get(1);
            let data_type = crate::row::DataType::from_code(code)
                .ok_or_else(|| StoreError::Unavailable(format!("data type {code} unknown")))?;
            out.push(Observation::decode(data_type, body).map_err(unreadable)?);
        }
        // The re-checks of these rows alone, never every one the dataset's
        // rows have had.
        let sequences: Vec<i64> = out.iter().map(|row| row.meta().sequence as i64).collect();
        let amendments = amendments_at(&mut tx, dataset, &sequences)?;
        tx.commit().map_err(unavailable)?;
        as_flagged(&mut out, &amendments, 0);
        Ok(out)
    }

    fn amend_closed_day(&self, amendments: &[ClosedDayAmendment]) -> Result<()> {
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            for amendment in amendments {
                tx.execute(
                    "INSERT INTO lake_closed_day
                        (dataset, sequence, reason, closed_day, why, at_ns, row_key)
                 VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''))",
                    &[
                        &amendment.dataset,
                        &(amendment.sequence as i64),
                        &closed_reason(amendment.closed_day.as_ref()),
                        &amendment
                            .closed_day
                            .as_ref()
                            .map(|check| check.encode_to_vec()),
                        &amendment.why,
                        &amendment.at_ns,
                        &amendment.row_key,
                    ],
                )
                .map_err(unavailable)?;
            }
            let logged: Vec<(&str, Vec<u8>, i64)> = amendments
                .iter()
                .map(|a| {
                    (
                        crate::store::CONTROL_CLOSED_DAY,
                        crate::store::amendment_body(a),
                        a.at_ns,
                    )
                })
                .collect();
            self.log_control(tx, &logged)?;
            Ok(())
        })
    }

    fn closed_day_amendments(&self) -> Result<Vec<ClosedDayAmendment>> {
        self.conn()?
            .query(
                "SELECT dataset, sequence, closed_day, why, at_ns, coalesce(row_key, '')
                   FROM lake_closed_day ORDER BY amendment_id",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(amendment_of)
            .collect()
    }

    fn quality_counts(&self) -> Result<BTreeMap<String, (u64, u64, u64)>> {
        // The rows in force from lake_partition, the flagged from the rows
        // recorded flagged (lake_row_quality) and the escalations
        // (lake_quality_assessment), each counted only while it is its row
        // key's version in force (SUPERSEDED, by lake_row_version): never
        // every row kept (ruling 816). One snapshot, so the two agree.
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            let superseded = self.superseded(&mut **tx)?;
            let served = self.served_everywhere(&mut **tx)?;
            let mut counts: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
            for row in tx
                .query(
                    "SELECT dataset, in_force FROM lake_partition WHERE in_force > 0",
                    &[],
                )
                .map_err(unavailable)?
            {
                // A dataset's ranges summed (step 3d), each where it is read.
                let partition: String = row.get(0);
                if served.as_ref().is_some_and(|served| !served(&partition)) {
                    continue;
                }
                counts
                    .entry(crate::range::dataset_of(&partition).to_string())
                    .or_default()
                    .0 += row.get::<_, i64>(1) as u64;
            }
            // Once `lake_latest` holds every key (step 3d), a flagged row or an
            // escalation counts where its version is its key's in force there:
            // no row's every month read to find it.
            // Each by the range it is in where there are several databases,
            // as the rows in force are (`counted`).
            let several = served.is_some();
            let flagged = if superseded == SUPERSEDED_NOW {
                let of = counted::of_latest(several);
                format!(
                    "SELECT {of},
                    count(*) FILTER (WHERE e.state = 2),
                    count(*) FILTER (WHERE e.state = 3)
               FROM (SELECT dataset, row_key, version, max(state) AS state
                       FROM (SELECT dataset, row_key, version, quality AS state
                               FROM lake_row WHERE quality IN (2, 3)
                             UNION ALL
                             SELECT dataset, row_key, version, state
                               FROM lake_quality_assessment) flagged
                      GROUP BY dataset, row_key, version) e
               JOIN lake_latest l ON l.dataset = e.dataset AND l.row_key = e.row_key
                                 AND l.force_version = e.version
              GROUP BY {of}"
                )
            } else {
                let of = counted::of_row(several);
                format!(
                    "SELECT {of},
                    count(*) FILTER (WHERE e.state = 2),
                    count(*) FILTER (WHERE e.state = 3)
               FROM (SELECT dataset, sequence, row_key, max(state) AS state
                       FROM (SELECT dataset, sequence, row_key, quality AS state
                               FROM lake_row WHERE quality IN (2, 3)
                             UNION ALL
                             SELECT dataset, sequence, row_key, state
                               FROM lake_quality_assessment) flagged
                      GROUP BY dataset, sequence, row_key) e
               JOIN lake_row r ON r.dataset = e.dataset AND r.sequence = e.sequence
                              AND r.row_key = e.row_key
              WHERE NOT {superseded}
              GROUP BY {of}"
                )
            };
            let flagged = tx.query(&flagged, &[]).map_err(unavailable)?;
            for (dataset, [suspicious, invalid]) in counted::by_dataset(&flagged, served) {
                let count = counts.entry(dataset).or_default();
                count.0 = count.0.saturating_sub(suspicious + invalid);
                count.1 = suspicious;
                count.2 = invalid;
            }
            Ok(counts)
        })
    }

    fn closed_day_counts(&self) -> Result<BTreeMap<String, (u64, u64)>> {
        Ok(self
            .counted(closed_day_counts_statement)?
            .into_iter()
            .map(|(dataset, [closed, early])| (dataset, (closed, early)))
            .collect())
    }

    fn row_version(&self, dataset: &str, row_key: &str, version: u64) -> Result<Vec<Observation>> {
        let mut conn = self.conn()?;
        let mut tx = read_only(&mut conn)?;
        let partitions = self.served_partitions(&mut tx, &[dataset.to_string()])?;
        let rows = tx
            .query(
                "SELECT data_type, body FROM lake_row
                  WHERE dataset = $1 AND row_key = $2 AND version = $3
                    AND (partition = ANY($4) OR partition IS NULL)
                  ORDER BY sequence",
                &[&dataset, &row_key, &(version as i64), &partitions],
            )
            .map_err(unavailable)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let code: i16 = row.get(0);
            let body: Vec<u8> = row.get(1);
            let data_type = crate::row::DataType::from_code(code)
                .ok_or_else(|| StoreError::Unavailable(format!("data type {code} unknown")))?;
            out.push(Observation::decode(data_type, &body).map_err(unreadable)?);
        }
        let assessments = assessments_of(&mut tx, &out)?;
        tx.commit().map_err(unavailable)?;
        as_assessed(&mut out, &assessments, 0);
        Ok(out)
    }

    fn assess(&self, assessments: &[Assessment]) -> Result<()> {
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            for assessment in assessments {
                let reasons: Vec<i16> = assessment.reasons.iter().map(|r| *r as i16).collect();
                tx.execute(
                    "INSERT INTO lake_quality_assessment
                        (dataset, sequence, row_key, version, state, reasons, by_instance, at_ns)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                    &[
                        &assessment.dataset,
                        &(assessment.sequence as i64),
                        &assessment.row_key,
                        &(assessment.version as i64),
                        &(assessment.state as i16),
                        &reasons,
                        &assessment.by_instance,
                        &assessment.at_ns,
                    ],
                )
                .map_err(unavailable)?;
            }
            let logged: Vec<(&str, Vec<u8>, i64)> = assessments
                .iter()
                .map(|a| {
                    (
                        crate::store::CONTROL_ASSESSMENT,
                        crate::store::assessment_body(a),
                        a.at_ns,
                    )
                })
                .collect();
            self.log_control(tx, &logged)?;
            Ok(())
        })
    }

    fn assessments(&self) -> Result<Vec<Assessment>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, sequence, row_key, version, state, reasons, by_instance, at_ns
                   FROM lake_quality_assessment ORDER BY assessment_id",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(assessment_of)
            .collect())
    }

    fn adopt(&self) -> Result<u64> {
        self.adopt_epoch(true)
    }

    fn epoch(&self) -> u64 {
        self.fence.epoch()
    }

    fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        // The record's answer, held before the raise: between the two, no
        // commit passes here under the token before it (M2 3.3).
        self.fence.hold_taken(by);
        // Not looked at first (`conn`): this raise is what a look would do,
        // and only it ends the deposed writer's session it may wait for.
        // Unless a look raised it here already: never twice (M2 4.6).
        if !self.raise_held(by)? {
            return Err(StoreError::Unavailable(
                meridian_changes::timeline::NOT_RETAKEN.into(),
            ));
        }
        // The take stands whatever comes of this: left owed, for a write.
        if let Ok(conn) = self.pool.get() {
            self.finish_taken_splits(conn, by);
        }
        Ok(self.fence.epoch())
    }

    fn forget_taken(&self) {
        Self::forget_taken_in(&[self]);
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
        // The whole token compared in the statement (review-b2-part1 F8).
        let row = if self.groups.holds_control() {
            conn.query_opt(
                "SELECT (generation, epoch) = ($1::integer, $2::bigint), \
                        (generation, epoch) > ($1::integer, $2::bigint) \
                 FROM lake_change_head WHERE partition = 'control'",
                &[&generation, &epoch],
            )
        } else {
            // A group past the first: its own row's (step 3d).
            conn.query_opt(
                "SELECT (generation, epoch) = ($1::integer, $2::bigint), \
                        (generation, epoch) > ($1::integer, $2::bigint) \
                 FROM lake_writer_group WHERE writer_group = $3",
                &[&generation, &epoch, &(self.groups.mine() as i32)],
            )
        }
        .map_err(unavailable)?;
        Ok(row.map_or(Shown::Other, |row| {
            Shown::from_compared(row.get(0), row.get(1))
        }))
    }

    fn head_epoch(&self) -> Result<u64> {
        let mut conn = self.conn()?;
        // Its own row's (step 3d; `look::own_row`).
        let (_, row) =
            look::group_row(&mut *conn, self.groups, self.database).map_err(unavailable)?;
        Ok(row.map_or(0, |row| row.token.epoch))
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        use meridian_changes::{ReadChangesReply, ReadError};
        let failed = |failed: StoreError| ReadError::Unavailable(failed.to_string());
        self.reaches(|item| item == partition).map_err(failed)?;
        let mut conn = self.conn().map_err(failed)?;
        let mut tx = conn
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(|e| failed(unavailable(e)))?;
        if partition == meridian_changes::CONTROL {
            let row = tx
                .query_one(
                    "SELECT sequence, epoch, origin FROM lake_change_head WHERE partition = 'control'",
                    &[],
                )
                .map_err(|e| failed(unavailable(e)))?;
            let head = row.get::<_, i64>(0) as u64;
            let own_origin: String = row.get(2);
            // Kept for good: the log reaches from its first change.
            let lowest_kept = u64::from(head > 0);
            meridian_changes::check_kept(after, lowest_kept, head)?;
            let mut page = meridian_changes::Page::new(most_bytes);
            let mut from = after.min(i64::MAX as u64) as i64;
            'pages: while (from as u64) < head {
                let rows = tx
                    .query(
                        "SELECT sequence, epoch, origin, committed_at_ns, kind, body
                           FROM lake_control_change WHERE sequence > $1 ORDER BY sequence LIMIT 512",
                        &[&from],
                    )
                    .map_err(|e| failed(unavailable(e)))?;
                if rows.is_empty() {
                    break;
                }
                for row in rows {
                    let origin: Option<String> = row.get(2);
                    from = row.get(0);
                    let change = meridian_changes::Change {
                        partition: meridian_changes::CONTROL.to_string(),
                        sequence: from as u64,
                        epoch: row.get::<_, i64>(1) as u64,
                        origin: origin.unwrap_or_else(|| own_origin.clone()),
                        committed_at_ns: row.get(3),
                        kind: row.get(4),
                        digest: meridian_changes::integrity::digest(&row.get::<_, Vec<u8>>(5)),
                        body: row.get(5),
                    };
                    if !page.take(change) {
                        break 'pages;
                    }
                }
                if page.is_full() {
                    break;
                }
            }
            let _ = tx.commit();
            return Ok(ReadChangesReply {
                changes: page.changes,
                head,
                lowest_kept,
                epoch: row.get::<_, i64>(1) as u64,
                after_sequence: 0,
            });
        }
        let row = tx
            .query_opt(
                "SELECT head, epoch, origin, kept_from FROM lake_partition WHERE dataset = $1",
                &[&partition],
            )
            .map_err(|e| failed(unavailable(e)))?
            .ok_or_else(|| ReadError::UnknownPartition(partition.to_string()))?;
        let head = row.get::<_, i64>(0) as u64;
        let epoch = row.get::<_, i64>(1) as u64;
        let own_origin: String = row.get(2);
        let kept_from = row.get::<_, i64>(3) as u64;
        let lowest_kept = if head >= kept_from { kept_from } else { 0 };
        meridian_changes::check_kept(after, lowest_kept, head)?;
        // Read a window of sequences at a time: its rows and the ranges it
        // served, merged in sequence order, until the page is full.
        const WINDOW: i64 = 512;
        let mut page = meridian_changes::Page::new(most_bytes);
        let mut from = after.max(kept_from.saturating_sub(1));
        let mut full = false;
        while from < head && !full {
            let until = (from as i64).saturating_add(WINDOW);
            let mut window: Vec<meridian_changes::Change> = Vec::new();
            for row in tx
                .query(
                    "SELECT sequence, epoch, origin, recorded_at_ns, data_type, body, digest FROM lake_row
                      WHERE dataset = $4 AND (partition = $1 OR (partition IS NULL AND dataset = $1))
                        AND sequence > $2 AND sequence <= $3
                      ORDER BY sequence",
                    &[&partition, &(from as i64), &until, &crate::range::dataset_of(partition)],
                )
                .map_err(|e| failed(unavailable(e)))?
            {
                let origin: Option<String> = row.get(2);
                let kind = DataType::from_code(row.get(4)).map_or("row", DataType::name);
                window.push(meridian_changes::Change {
                    partition: partition.to_string(),
                    sequence: row.get::<_, i64>(0) as u64,
                    epoch: row.get::<_, i64>(1) as u64,
                    origin: origin.unwrap_or_else(|| own_origin.clone()),
                    committed_at_ns: row.get(3),
                    kind: kind.to_string(),
                    body: row.get(5),
                    digest: row.get::<_, Option<Vec<u8>>>(6).unwrap_or_default(),
                });
            }
            for row in tx
                .query(
                    "SELECT first_sequence, last_sequence, subjects, fields, readers, at_ns, epoch,
                            origin
                       FROM lake_served
                      WHERE dataset = $4 AND coalesce(partition, dataset) = $1
                        AND last_sequence > $2 AND last_sequence <= $3",
                    &[
                        &partition,
                        &(from as i64),
                        &until,
                        &crate::range::dataset_of(partition),
                    ],
                )
                .map_err(|e| failed(unavailable(e)))?
            {
                let served = Served {
                    dataset: partition.to_string(),
                    first_sequence: row.get::<_, i64>(0) as u64,
                    last_sequence: row.get::<_, i64>(1) as u64,
                    subjects: row.get(2),
                    fields: row.get(3),
                    readers: row.get(4),
                    at_ns: row.get(5),
                };
                let origin: Option<String> = row.get(7);
                window.push(crate::store::served_change(
                    &served,
                    row.get::<_, i64>(6) as u64,
                    &origin.unwrap_or_else(|| own_origin.clone()),
                ));
            }
            window.sort_by_key(|change| change.sequence);
            from = until as u64;
            for change in window {
                if !page.take(change) {
                    full = true;
                    break;
                }
            }
            full = full || page.is_full();
        }
        let _ = tx.commit();
        Ok(ReadChangesReply {
            changes: page.changes,
            head,
            lowest_kept,
            epoch,
            after_sequence: 0,
        })
    }
}

/// The lake's head tables, each with its generation (M2 3.3, a head first
/// made): the control head, each range's row, each writer group's row. The
/// shard fences keep no generation.
const LAKE_HEADS: &[&str] = &["lake_partition", "lake_change_head", "lake_writer_group"];

/// Raise the epoch of the `control` partition and of every dataset's head
/// in `tx` -- with several writer groups (step 3d), of `groups`' group's
/// datasets and its own epoch alone, past every epoch the lake holds -- and
/// record who raised it and why (step 3b, `WriterTookOver`): answer the
/// token, and the identity the group's own row keeps beside it (M2 4.6).
/// What a takeover does, and a writer on a new database timeline (contract
/// v30, stage C), each group for itself.
fn raise(
    tx: &mut Transaction<'_>,
    by: &meridian_changes::TookOver,
    away: &Away,
    groups: meridian_changes::groups::Groups,
    retakes_as: &str,
    here: u32,
) -> std::result::Result<(meridian_changes::token::Token, String), postgres::Error> {
    // The control partition first: a dataset a deposed writer is beginning
    // holds it shared until it commits, and is then raised with the rest.
    let control_row = tx.query_one(
        "SELECT epoch, generation FROM lake_change_head WHERE partition = 'control' FOR UPDATE",
        &[],
    )?;
    let control: i64 = control_row.get(0);
    let control_generation: i32 = control_row.get(1);
    let highest: i64 = tx
        .query_one(
            "SELECT greatest(coalesce((SELECT max(epoch) FROM lake_partition), 0),
                             coalesce((SELECT max(epoch) FROM lake_writer_group), 0))",
            &[],
        )?
        .get(0);
    // An open row behind the sequence its range's last move closed at: a
    // failover lost the end of what was compared before the record named it
    // here. Not raised, so never served short (M2 4.2 step 5; 4.6);
    // `hold_short` names it.
    let short = |dataset: &str, state: &str, head: i64| {
        state != meridian_changes::moves::LET_GO
            && by.short_of_close(dataset, "", head.max(0) as u64).is_some()
    };
    let owned: Vec<(String, meridian_changes::token::Token)> = tx
        .query(
            "SELECT dataset, writer_group, epoch, generation, state, head FROM lake_partition
              ORDER BY dataset FOR UPDATE",
            &[],
        )?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        .filter(|row| !short(row.get(0), row.get(4), row.get(5)))
        .map(|row| {
            // A range let go by a move is under no writer's epoch, whatever
            // a take stamped it to: compared at its generation's lowest.
            let let_go = row.get::<_, &str>(4) == meridian_changes::moves::LET_GO;
            let epoch: i64 = if let_go { 0 } else { row.get(2) };
            (
                row.get::<_, String>(0),
                meridian_changes::captured::stored(row.get(3), epoch),
            )
        })
        // An item the record names in another database is raised there,
        // where its data lives, not here (M2 2.2, A11; 4.1 step 2).
        .filter(|(dataset, _)| !by.lives_elsewhere(dataset, here))
        // Nor one the take did not answer and the record places in another
        // group or database, as read before this transaction (`placed_away`).
        .filter(|(dataset, _)| !away.contains_key(dataset))
        .collect();
    let own_row = look::own_row(groups, here);
    // The control head only where it is this group's own row. In a database
    // another group leads it is that group's (`raise_here`): group 0's raise
    // there neither compares its token with it nor writes over it (PR 257,
    // run 51484592394).
    let raises_control = own_row.is_none();
    let (generation, epoch): (i32, i64) = match by.token {
        // The record's token (M2 2.3, 4.1 step 2): what this raise reaches
        // -- the control head where it holds it, the group's ranges and its
        // own row -- raised to its epoch, none minted here. Where its own
        // row holds it already they are raised; above it, refused, nothing
        // written (3.3, lower).
        Some(token) => {
            let own: Option<meridian_changes::token::Token> = match own_row {
                Some(group) => tx
                    .query_opt(
                        "SELECT generation, epoch FROM lake_writer_group WHERE writer_group = $1",
                        &[&group],
                    )?
                    .map(|row| meridian_changes::captured::stored(row.get(0), row.get(1))),
                None if groups.several() => None,
                None => tx
                    .query_opt(
                        "SELECT generation, epoch FROM lake_writer_group
                          ORDER BY generation DESC, epoch DESC LIMIT 1",
                        &[],
                    )?
                    .map(|row| meridian_changes::captured::stored(row.get(0), row.get(1))),
            };
            // A move's pointer (-1) is under no writer's token.
            // Each item the record answered above the seat's token -- one
            // a move raised past it (M2 2.3) -- raised to its own, and
            // compared with its own.
            let above: Vec<(String, meridian_changes::token::Token)> = owned
                .iter()
                .filter_map(|(dataset, _)| {
                    by.above_the_seat(dataset)
                        .map(|token| (dataset.clone(), token))
                })
                .collect();
            meridian_changes::captured::raise_items_above(
                tx,
                "lake_partition",
                "dataset",
                &above,
                "lake_writer_took_over",
                &by.member,
            )?;
            // Each let-go range the record gives this group in this
            // database, stamped to its item's token, let go still
            // (`stamp_let_go`: M2 4.1 step 2; DL 2026-12-20, rows 5h's
            // questions, 3). Under the rows' locks taken above: an open
            // or a reopen under a token before this take's (`open_under`,
            // `reopen_let_go`) that comes after is refused at the row as
            // fenced, and one that came first is open, and raised with
            // the open ranges below.
            meridian_changes::captured::stamp_let_go(tx, "lake_partition", "dataset", by, here)?;
            let held = owned
                .iter()
                .filter(|(dataset, _)| !above.iter().any(|(item, _)| item == dataset))
                .map(|(_, token)| *token)
                .chain(raises_control.then_some(meridian_changes::captured::stored(
                    control_generation,
                    control,
                )))
                .chain(own)
                .max()
                .unwrap_or_default();
            let (_, row) = look::group_row(tx, groups, here)?;
            let raised = row.as_ref().map_or_else(Default::default, |row| row.token);
            match meridian_changes::captured::raise_to_token(
                tx,
                token,
                (held, raised),
                "lake_writer_took_over",
                &by.member,
            )? {
                Some(to) => to,
                // Raised already: what its own row says of the identity.
                None => {
                    let good_on = row
                        .filter(|row| row.token == token)
                        .map_or_else(String::new, |row| row.good_on);
                    return Ok((token, good_on));
                }
            }
        }
        // A sole member's raise on a new timeline (no lease, no seat): past
        // every epoch the lake holds, as before. No member with a lease
        // comes here (`Holding::seated`), and a seated writer's look that
        // does is refused by name (M2 3.2; review-b1-pr2 B-3).
        None => {
            meridian_changes::captured::mints_none_where_seated(tx, retakes_as)?;
            let generation: i32 = tx
                .query_one(
                    "SELECT greatest(
                        (SELECT coalesce(max(generation), 0) FROM lake_change_head),
                        (SELECT coalesce(max(generation), 0) FROM lake_partition),
                        (SELECT coalesce(max(generation), 0) FROM lake_writer_group))",
                    &[],
                )?
                .get(0);
            (generation, control.max(highest) + 1)
        }
    };
    let datasets: Vec<String> = owned.into_iter().map(|(dataset, _)| dataset).collect();
    // Every head at the seat's token but those raised to their own above.
    let at_the_seat: Vec<&String> = datasets
        .iter()
        .filter(|dataset| by.above_the_seat(dataset).is_none())
        .collect();
    if raises_control {
        tx.execute(
            "UPDATE lake_change_head SET epoch = $1, generation = $2 WHERE partition = 'control'",
            &[&epoch, &generation],
        )?;
    }
    // A range let go by a move is not raised with the open ones.
    tx.execute(
        "UPDATE lake_partition SET epoch = $1, generation = $3
          WHERE dataset = ANY($2) AND state = 'open'",
        &[&epoch, &at_the_seat, &generation],
    )?;
    if !groups.several() {
        // Every group's own epoch with the rest (review c5r3, M1): a writer
        // of a group the count was lowered past, not stopped yet, is fenced
        // by its own group's row -- it begins no dataset under its old epoch
        // -- and its epoch's watch sees the takeover.
        tx.execute(
            "UPDATE lake_writer_group SET epoch = $1, generation = $2",
            &[&epoch, &generation],
        )?;
    } else {
        if let Some(group) = own_row {
            tx.execute(
                "INSERT INTO lake_writer_group (writer_group, epoch, origin, generation)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (writer_group)
                     DO UPDATE SET epoch = EXCLUDED.epoch, generation = EXCLUDED.generation",
                &[&group, &epoch, &meridian_changes::origin(), &generation],
            )?;
        }
        // And each group's past the count, as at one group (review c5w's
        // residual; the several groups' counterpart of review c5r3 M1):
        // a writer of a group the count was lowered past, not stopped
        // yet, begins no dataset under its old epoch that a group left
        // now owns, and its epoch's watch sees the takeover.
        tx.execute(
            "UPDATE lake_writer_group SET epoch = $1, generation = $3 WHERE writer_group >= $2",
            &[&epoch, &(groups.count() as i32), &generation],
        )?;
    }
    let good_on = look::keep_identity(tx, groups, here)?;
    // A dataset a batch of a group past the first began in the meantime,
    // under its row's old epoch held shared: that batch has committed once
    // the row is updated above, and a statement now reads it, so it is
    // raised with the rest, never left under the epoch the takeover fenced
    // (review-delta B1). Group 0's batch holds the control partition shared
    // and is serialised before the first statement.
    let begun: Vec<String> = tx
        .query(
            "SELECT dataset, writer_group, state, head FROM lake_partition
              WHERE NOT (dataset = ANY($1)) ORDER BY dataset FOR UPDATE",
            &[&datasets],
        )?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        // Nor one left out above, short of its last move's close.
        .filter(|row| !short(row.get(0), row.get(2), row.get(3)))
        .map(|row| row.get::<_, String>(0))
        // Never one the record names in another database (above).
        .filter(|dataset| !by.lives_elsewhere(dataset, here) && !away.contains_key(dataset))
        .collect();
    if !begun.is_empty() {
        tx.execute(
            "UPDATE lake_partition SET epoch = $1, generation = $3
              WHERE dataset = ANY($2) AND state = 'open'",
            &[&epoch, &begun, &generation],
        )?;
    }
    let mut partitions = datasets;
    partitions.extend(begun);
    if raises_control {
        partitions.push(meridian_changes::CONTROL.to_string());
    }
    // Who raised it and why, in the same transaction (step 3b).
    tx.execute(
        "INSERT INTO lake_writer_took_over
            (epoch, member, partitions, why, origin, at_ns, generation)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        &[
            &epoch,
            &by.member,
            &partitions,
            &by.why,
            &meridian_changes::origin(),
            &by.at_ns,
            &generation,
        ],
    )?;
    // And in the control partition, in the same transaction (contract v30,
    // stage D): the record the conductor reads.
    meridian_changes::captured::log_control_bytes(
        tx,
        LOG_PREFIX,
        LOG_HEAD,
        &meridian_changes::records::Record::TookOver(meridian_changes::records::took_over(
            "lake",
            by,
            partitions,
            epoch as u64,
        )),
        by.at_ns,
    )?;
    Ok((
        meridian_changes::captured::stored(generation, epoch),
        good_on,
    ))
}

/// Whether `groups`' group owns the range in `row` (its ID, then its
/// `writer_group`): the group the row names, else its dataset's rendezvous
/// owner (step 3d; ruled 2026-11-14). Read from the row, never the member's
/// view alone, so an epoch is raised only on what the group owns now.
fn owned_in_row(groups: meridian_changes::groups::Groups, row: &postgres::Row) -> bool {
    let partition: String = row.get(0);
    let named = row.get::<_, Option<i32>>(1).map(|group| group as u32);
    if groups.several() {
        groups.assign(&partition, named);
    }
    groups.owner_by(&partition, crate::range::dataset_of(&partition)) == groups.mine()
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
/// ranges it owns under it where no takeover recorded it (review t7, M1):
/// every epoch above the first is raised by a recorded takeover
/// (decisions/031; ruling 1105). Named by this member, why the group's
/// datasets were assigned to it, as a takeover at its start is; kept in
/// `lake_writer_took_over` and logged in the control partition, as a
/// takeover is. An epoch recorded already, or the first, is left as it is.
/// Looked up and recorded by the whole token, `adopted`: the same epoch
/// answered at an earlier generation is another takeover (R4, ruled
/// 2026-12-13; M2 2.4).
fn record_adopted(
    client: &mut postgres::Client,
    groups: meridian_changes::groups::Groups,
    adopted: meridian_changes::token::Token,
) -> std::result::Result<(), postgres::Error> {
    let epoch = adopted.epoch;
    if epoch <= 1 {
        return Ok(());
    }
    let generation = i32::try_from(adopted.generation).unwrap_or(i32::MAX);
    let mut tx = client.transaction()?;
    let recorded = tx
        .query_opt(
            "SELECT 1 FROM lake_writer_took_over
              WHERE generation = $1 AND epoch = $2 FOR UPDATE",
            &[&generation, &(epoch as i64)],
        )?
        .is_some();
    if recorded {
        return tx.commit();
    }
    let mut partitions: Vec<String> = tx
        .query(
            "SELECT dataset, writer_group FROM lake_partition
              WHERE generation = $1 AND epoch = $2 ORDER BY dataset",
            &[&generation, &(epoch as i64)],
        )?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        .map(|row| row.get::<_, String>(0))
        .collect();
    if groups.holds_control() {
        partitions.push(meridian_changes::CONTROL.to_string());
    }
    let by = by_this_member(meridian_changes::groups::ASSIGNED);
    let made = tx.execute(
        "INSERT INTO lake_writer_took_over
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
    )?;
    if made == 1 {
        meridian_changes::captured::log_control_bytes(
            &mut tx,
            LOG_PREFIX,
            LOG_HEAD,
            &meridian_changes::records::Record::TookOver(meridian_changes::records::took_over(
                "lake",
                &by,
                partitions.clone(),
                epoch,
            )),
            by.at_ns,
        )?;
        tracing::warn!(
            epoch,
            partitions = partitions.len(),
            "the lake's writer adopted an epoch no takeover recorded: recorded now as its takeover"
        );
    }
    tx.commit()
}

/// The epochs of the datasets `groups`' group owns, and every other group's
/// epoch, its datasets' and its own row's. The control partition's is
/// another's to a group past the first; group 0's own where it is its row
/// ([`look::own_row`]), and neither in a database another group leads.
fn epochs_of(
    client: &mut impl postgres::GenericClient,
    groups: meridian_changes::groups::Groups,
) -> Result<(Vec<u64>, std::collections::BTreeSet<u64>)> {
    let mut others = std::collections::BTreeSet::new();
    if !groups.holds_control() {
        let control: i64 = client
            .query_one(
                "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
                &[],
            )
            .map_err(unavailable)?
            .get(0);
        others.insert(control as u64);
    }
    for row in client
        .query("SELECT writer_group, epoch FROM lake_writer_group", &[])
        .map_err(unavailable)?
    {
        let (group, epoch): (i32, i64) = (row.get(0), row.get(1));
        // A group's row past the count is no live group's: a takeover at the
        // count raises it with its own (review c5w's residual), so read as
        // another's it would have the writer that took over take over again
        // at every restart (review c5s, L1).
        if group as u32 >= groups.count() {
            continue;
        }
        if group as u32 != groups.mine() {
            others.insert(epoch as u64);
        }
    }
    let mut mine = Vec::new();
    for row in client
        .query(
            "SELECT dataset, writer_group, epoch, state FROM lake_partition",
            &[],
        )
        .map_err(unavailable)?
    {
        let epoch: i64 = row.get(2);
        // A range let go by a move is under no writer's epoch.
        if row.get::<_, &str>(3) == meridian_changes::moves::LET_GO {
            continue;
        }
        if owned_in_row(groups, &row) {
            mine.push(epoch as u64);
        } else {
            others.insert(epoch as u64);
        }
    }
    Ok((mine, others))
}

/// End every other session holding a dataset lock of `groups`' group before
/// its takeover raises their epoch (step 3d): its own deposed writer stopped
/// mid-batch, never another group's -- and never a session of another
/// database on the same server (another of the lake's databases, section
/// 6.4, or another lake's), whose locks carry the same keys (B12; the
/// book's filter).
fn end_deposed_holders(
    tx: &mut Transaction<'_>,
    groups: meridian_changes::groups::Groups,
) -> std::result::Result<i64, postgres::Error> {
    // The lock of each dataset a range of the group's is of (a dataset's
    // batches take it, whichever group writes them).
    let keys: Vec<i64> = tx
        .query("SELECT dataset, writer_group FROM lake_partition", &[])?
        .iter()
        .filter(|row| owned_in_row(groups, row))
        .map(|row| crate::range::dataset_of(&row.get::<_, String>(0)).to_string())
        .collect::<std::collections::BTreeSet<_>>()
        .iter()
        .map(|dataset| dataset_lock(dataset))
        .collect();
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
            "ended this writer group's deposed writer's sessions still holding its datasets' locks"
        );
    }
    Ok(ended)
}

/// The lake's log's names, by which its own records are appended to its
/// `control` partition: its control change table `{LOG_PREFIX}_control_change`
/// and its head table ([`meridian_changes::captured::log_control_bytes`]).
pub const LOG_PREFIX: &str = "lake";
pub const LOG_HEAD: &str = "lake_change_head";

/// [`PostgresStore::scrub`]'s reading, its errors Postgres's own so a page
/// failing its checksum is told apart.
///
/// INTERIM(v32): the lake's scrub reads lake_row whole and does not complete past a size; status
/// says since when (batch k2, item 10) until M4 section 5.7 row 23 walks it leaf by leaf.
fn scrub_rows(
    conn: &mut impl postgres::GenericClient,
) -> std::result::Result<meridian_changes::integrity::Scrubbed, postgres::Error> {
    let mut filled = 0u64;
    loop {
        let done = conn.execute(
            "UPDATE lake_row SET digest = sha256(body)
                      WHERE (dataset, sequence, row_key) IN (
                          SELECT dataset, sequence, row_key FROM lake_row
                           WHERE digest IS NULL LIMIT 2000)",
            &[],
        )?;
        filled += done;
        if done == 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let checked = conn
        .query_one("SELECT count(*) FROM lake_row", &[])?
        .get::<_, i64>(0) as u64;
    let findings = conn
        .query(
            "SELECT coalesce(partition, dataset) AS at, min(sequence), min(recorded_at_ns)
                   FROM lake_row
                  WHERE digest <> sha256(body) GROUP BY at ORDER BY at",
            &[],
        )?
        .iter()
        .map(|row| meridian_changes::integrity::Finding {
            partition: row.get(0),
            sequence: row.get::<_, i64>(1) as u64,
            committed_at_ns: row.get(2),
            what: "a row does not match its digest: the record changed beneath the lake"
                .to_string(),
        })
        .collect();
    Ok(meridian_changes::integrity::Scrubbed {
        checked,
        filled,
        findings,
    })
}

fn apply_migrations(conn: &mut Connection, clock: &dyn meridian_clock::Clock) -> Result<()> {
    conn.batch_execute(migrations::HISTORY)
        .map_err(unavailable)?;
    let applied: Option<i64> = conn
        .query_one("SELECT max(version) FROM lake_schema_migration", &[])
        .map_err(unavailable)?
        .get(0);
    for migration in migrations::MIGRATIONS {
        if applied.is_some_and(|at| at >= migration.version) {
            continue;
        }
        let mut tx = conn.transaction().map_err(unavailable)?;
        tx.batch_execute(migration.sql).map_err(unavailable)?;
        let at_ns = clock.now_ns();
        if meridian_changes::begun::begins(applied, migration.version) {
            meridian_changes::begun::say(&mut tx, "lake_schema_migration", at_ns)
                .map_err(unavailable)?;
        }
        migrations::record(&mut tx, migration, at_ns)?;
        tx.commit().map_err(unavailable)?;
    }
    let filled = backfill_latest_keys(conn)?;
    if filled > 0 {
        tracing::info!(filled, "rows given the key their latest is chosen by");
    }
    let listed = backfill_listing(conn)?;
    if listed > 0 {
        tracing::info!(listed, "series rows given their expiry and listed type");
    }
    let published = backfill_published(conn)?;
    if published > 0 {
        tracing::info!(published, "rate rows given their published time");
    }
    Ok(())
}

fn unreadable(failed: prost::DecodeError) -> StoreError {
    StoreError::Unavailable(format!("a row of the lake did not read: {failed}"))
}

/// How long the raise of the plugin shards' epochs as the lake starts
/// ([`PostgresStore::reseat_shards`]) waits for a connection, of database
/// 0's pool and of its own: short beside the pool's own 30 s, as
/// `STANDING_CHECKOUT` is (the review of PR 254's two waits, finding 1).
pub const RESEAT_CHECKOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// One try's own time, over every database it raises: looked at before each
/// connection and each statement, and none begun once it is used. A
/// database raised by then stays raised, so each try goes on from there.
pub const RESEAT_TRY: std::time::Duration = std::time::Duration::from_secs(5);

/// One try's bound, as a figure, however many shards and databases: 15 s.
/// [`RESEAT_TRY`], 5 s, and the one step in flight as it runs out: a
/// statement, 10 s, being prepared and then run, each 5 s by the serving
/// session's `statement_timeout`; or a connection, [`RESEAT_CHECKOUT`]'s
/// 1 s. So a writer with a Lease whose raise gets nothing through holds it
/// 39 s at most: the first failed try (15 s), one lease duration counted
/// from it (6 s by default), the pause before the last try (2 s), that try
/// (15 s) and the Lease's release (1 s); and one told to stop under a try
/// ends within 16 s, a try and the release, under Kubernetes' 30 s.
// INTERIM(v33): the 15 s of one try of the plugin shards' raise as the lake starts counts a database that answers or refuses; not in it, and bounded by nothing here: on a new database timeline, the connection's own `follow_on` (its lock, the seat's re-take, its statements, and its wait of the pool's own 30 s for database 0 where that is out too); COMMIT's wait for the synchronous standby where a row was made, which `statement_timeout` may not end (not tested); and a server or a link that goes silent (packets dropped, or a stopped process whose host still acknowledges them), where each step in flight, an idle connection's check at its checkout included, waits the connection's own give-up (5 s unacknowledged, about 9 s idle) or for ever; and a database that is back can be found later than the 6 s, the pool trying again only every 15 s by then; so a holder whose raise hangs so keeps its Lease past the 39 s stated; owned by the proposal owed for M2 4.1.1(d), as the take's and the raise's own sum is (the reviews of PR 254's two waits; the CTO, 2026-12-24, batch h point 1)
pub const RESEAT_TRY_AT_MOST: std::time::Duration = std::time::Duration::from_secs(15);

fn unavailable(failed: impl std::error::Error + 'static) -> StoreError {
    // With each cause, because this driver's own message for most failures
    // is the words "db error" and everything useful is one level down; and
    // its SQLSTATE, so a query cancelled at the serving session's
    // statement_timeout is answered with this component's own refusal for
    // load (the resilience spec's section 10a).
    StoreError::Unavailable(meridian_changes::serving::described(&failed))
}

/// How many times a takeover ended by a deadlock is tried again (review
/// c5s, L8): each is a batch of a group past the count meeting it, so a few.
const TAKE_OVER_DEADLOCKS_AT_MOST: u32 = 5;

impl PostgresStore {
    /// One attempt at a takeover (`take_over`), in one transaction: the epoch
    /// raised, not yet adopted.
    fn take_over_once(
        &self,
        conn: &mut postgres::Client,
        by: &meridian_changes::TookOver,
        away: &Away,
        numbered: &look::Numbered,
    ) -> std::result::Result<(meridian_changes::token::Token, String), postgres::Error> {
        let mut tx = conn.transaction()?;
        // A deposed writer stopped mid-batch holds the rows it took.
        if self.groups.several() {
            // Only its own group's deposed writer, by its datasets' locks:
            // another group's writer holds its own.
            end_deposed_holders(&mut tx, self.groups)?;
        } else {
            meridian_changes::end_deposed_writers(
                &mut tx,
                &["lake_change_head", "lake_partition"],
            )?;
        }
        let raised = self.raise_here(&mut tx, by, away, numbered)?;
        self.fence.raise_sent(raised.0, &raised.1);
        tx.commit()?;
        Ok(raised)
    }
}

/// Where a range's head is, over the lake's several databases (step 3d;
/// ruled 2026-11-14: each range is written and read where its head is).
impl PostgresStore {
    /// Serve each of `items` still held for the words beside it
    /// ([`meridian_changes::Fence::serve_held_for`]).
    pub fn serve_held_for(&self, items: &std::collections::BTreeMap<String, String>) {
        self.fence.serve_held_for(items);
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

    /// Every database's store, this one's among them.
    pub fn link_databases(&self, stores: &[std::sync::Arc<PostgresStore>]) {
        let _ = self
            .linked
            .set(stores.iter().map(std::sync::Arc::downgrade).collect());
        self.pool
            .answers()
            .named(format!("the lake's database {}", self.database));
    }

    /// The lake's other databases' stores; none where it has one database.
    fn other_databases(&self) -> Vec<std::sync::Arc<PostgresStore>> {
        let linked = self.linked.get().into_iter().flatten();
        linked
            .filter_map(std::sync::Weak::upgrade)
            .filter(|store| !std::ptr::eq(store.as_ref(), self))
            .collect()
    }

    /// The store of writer group `group`'s home database, where several.
    fn home_of(&self, group: u32) -> Option<std::sync::Arc<PostgresStore>> {
        let linked = self.linked.get().filter(|linked| linked.len() > 1)?;
        linked
            .get(meridian_changes::databases::of_group(group, linked.len() as u32) as usize)
            .and_then(std::sync::Weak::upgrade)
    }

    /// Whether `partition`'s group's home database, not this one, holds it
    /// at or past this one's head, named that group: moved home, or never
    /// here. Once so, always so -- only a move home settles it. `here` is this
    /// database's head of it as the caller's own look read it (0 with no
    /// row): a caller holds a session, and asks this database for no second
    /// one, which a pool with none left kept it waiting for, then refused.
    ///
    /// INTERIM(v32): chosen by this member's own counts and kept in `away_settled` for its life, though the ownership record is wired, so a member of other counts reckons a moved range read where it is not and its answer is refused (`Answered::where_named`); gone when `serves` takes the database from the record's row, rows part 6 (DL 2026-12-23, "A member whose counts differ")
    // INTERIM(v33): a read holds its session here while it asks the home's pool for that head, so reads of ranges standing away from home in two databases can wait for each other's sessions, up to the pool's 30 s, and are then refused, never short; ended by the homes' heads asked before a session is taken, or that ask bounded
    fn headed_home(&self, partition: &str, group: u32, here: u64) -> bool {
        let Some(home) = self.home_of(group) else {
            return true;
        };
        if std::ptr::eq(home.as_ref(), self) {
            return false;
        }
        if self
            .away_settled
            .lock()
            .expect("settled poisoned")
            .contains(partition)
        {
            return true;
        }
        let count = self.groups.count();
        let dataset = crate::range::dataset_of(partition);
        let there = match home.range_tip(partition) {
            Ok(tip) => tip.filter(|tip| {
                tip.writer_group
                    .filter(|named| *named < count)
                    .unwrap_or_else(|| meridian_changes::groups::owner(dataset, count))
                    == group
            }),
            Err(_) => return true,
        };
        let held = there.is_some_and(|tip| tip.head >= here) || here == 0;
        if held && here > 0 {
            self.away_settled
                .lock()
                .expect("settled poisoned")
                .insert(partition.to_string());
        }
        held
    }

    /// Whether `partition`, this member's group's, standing at `here` in
    /// this database, is to be written in another (the same-group fence):
    /// away from home, its home holds it at or past `here`; at home,
    /// another database holds it further on -- the database count was
    /// raised and it is not moved home yet. Refused where another database
    /// could not be asked and the ownership record has not said it is here:
    /// one not read never settles where a range is written.
    fn headed_elsewhere(&self, partition: &str, here: u64) -> Result<bool> {
        let mine = self.groups.mine();
        let Some(home) = self.home_of(mine) else {
            return Ok(false);
        };
        if !std::ptr::eq(home.as_ref(), self) {
            let count = self.groups.count();
            let dataset = crate::range::dataset_of(partition);
            // A home that does not answer is read as holding no such range.
            // With an ownership record wired nothing is written here unasked
            // of it: a dataset not begun here is placed by the record
            // (`placed_first`) and a head below the token is admitted by it
            // (`admitted_below`), each refused, to be asked again, where the
            // record does not answer; a head at the token was raised by a take
            // or a look that asked the record of every open range the take did
            // not answer (`placed_away`), and one a failover brought back is
            // on a timeline the token is not good on (`good_here`) until a
            // look has asked again. With none, no shipped start serves several
            // databases (`databases::refuse_unserved`).
            // But a range the record holds no row of is raised unasked, and
            // this store alone would write it: a head never written that the
            // seed passes by away from its group's home (`seed_heads`), and a
            // dataset a release that places none began since the seed. The
            // router refuses either while a database is silent (`Spread::of`).
            // A split's child whose split is owed has no row either, and is
            // where its parent's row says.
            return Ok(home.range_tip(partition).ok().flatten().is_some_and(|tip| {
                !tip.closed
                    && tip
                        .writer_group
                        .filter(|named| *named < count)
                        .unwrap_or_else(|| meridian_changes::groups::owner(dataset, count))
                        == mine
                    && tip.head >= here
            }));
        }
        if self
            .home_settled
            .lock()
            .expect("settled poisoned")
            .contains(partition)
        {
            return Ok(false);
        }
        let count = self.groups.count();
        let dataset = crate::range::dataset_of(partition);
        let linked = self.linked.get().map(Vec::as_slice).unwrap_or_default();
        for other in linked.iter().filter_map(std::sync::Weak::upgrade) {
            if std::ptr::eq(other.as_ref(), self) {
                continue;
            }
            let tip = match other.range_tip(partition) {
                Ok(tip) => tip,
                // The ownership record's answer that it is here stands for
                // that database's.
                Err(_) if self.recorded_here(partition) => continue,
                Err(failed) => return Err(whereabouts_unread(partition, other.database, &failed)),
            };
            let ahead = tip.is_some_and(|tip| {
                !tip.closed
                    && !tip.let_go
                    && tip
                        .writer_group
                        .filter(|named| *named < count)
                        .unwrap_or_else(|| meridian_changes::groups::owner(dataset, count))
                        == mine
                    && tip.head > here
            });
            if ahead {
                return Ok(true);
            }
        }
        self.home_settled
            .lock()
            .expect("settled poisoned")
            .insert(partition.to_string());
        Ok(false)
    }

    /// The open ranges this database holds named writer group `group` (or
    /// its dataset's rendezvous owner), with their heads.
    pub fn open_ranges_of(&self, group: u32) -> Result<Vec<(String, u64)>> {
        let count = self.groups.count();
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, head, writer_group FROM lake_partition
                  WHERE closed_at IS NULL AND state = 'open'",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .filter(|row| {
                let partition: String = row.get(0);
                row.get::<_, Option<i32>>(2)
                    .map(|named| named as u32)
                    .filter(|named| *named < count)
                    .unwrap_or_else(|| {
                        meridian_changes::groups::owner(crate::range::dataset_of(&partition), count)
                    })
                    == group
            })
            .map(|row| (row.get(0), row.get::<_, i64>(1).max(0) as u64))
            .collect())
    }
}

/// A database past the first (step 3d; the resilience spec's section 6.4):
/// what database 0 decided, copied into the database holding the rows it is
/// about, and what this database's own control journal recorded, relayed
/// into database 0's.
impl PostgresStore {
    /// The lake's count of databases (step 3d; section 6.4), and whether
    /// this store's writer group leads this database (`lead`).
    pub fn with_databases(mut self, count: u32) -> Self {
        self.databases = count.max(1);
        self.lead();
        self
    }

    /// The same store, as database `d` of the lake's (step 3d; section
    /// 6.4): its reads answer the ranges whose group writes it.
    pub fn in_database(mut self, d: u32) -> Self {
        self.database = d;
        self.lead();
        self
    }

    /// Whether this store's writer group leads this database, past the
    /// first: the lowest group writing there, its own home, which follows
    /// its timeline and raises every epoch in it, as group 0 does database
    /// 0's. Never another database it holds a range in ahead of home (CI
    /// 43788516279: group 1's takeover in database 0 raised its control
    /// head, and group 0's writer stepped down without its lease).
    fn lead(&mut self) {
        let mine = self.groups.mine();
        self.leads_database = self.databases > 1
            && meridian_changes::databases::leads(mine, self.databases)
            && meridian_changes::databases::of_group(mine, self.databases) == self.database;
    }

    /// Every partition of `datasets` a read here answers (step 3d; section
    /// 6.4): with one database, every one; with several, those whose group
    /// -- its row's `writer_group`, else its dataset's -- writes this
    /// database. A range moved to another database is read there, and the
    /// ranges its lineage copied here are read where they stay.
    fn served_partitions(
        &self,
        client: &mut impl GenericClient,
        datasets: &[String],
    ) -> Result<Vec<String>> {
        self.reaches_all_of(datasets)?;
        let every = partitions_of(client, datasets)?;
        if self.databases <= 1 {
            return Ok(every);
        }
        // Each one's row, and whether it is answered here: what a read
        // over several databases is held to ([`standing_during`]).
        let mut rows: Vec<Standing> = client
            .query(
                "SELECT dataset, head, state = 'open', writer_group, closed_at IS NOT NULL,
                        generation, epoch
                   FROM lake_partition WHERE dataset = ANY($1)",
                &[&every],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| self.standing_from(row))
            .collect();
        for row in &mut rows {
            let named = row.group.map(|group| group as i32);
            row.served = self.serves(&row.partition, named, row.head);
        }
        // One with no row here is its group's by its dataset, as before.
        let answered: BTreeMap<&str, bool> = rows
            .iter()
            .map(|row| (row.partition.as_str(), row.served))
            .collect();
        let served = every
            .iter()
            .filter(|partition| {
                answered
                    .get(partition.as_str())
                    .copied()
                    .unwrap_or_else(|| self.serves(partition, None, 0))
            })
            .cloned()
            .collect();
        noted(rows);
        Ok(served)
    }

    /// The writer group of `partition` as this database's row names it
    /// (`named`), else its dataset's rendezvous owner (step 3d).
    fn group_named(&self, partition: &str, named: Option<i32>) -> u32 {
        let count = self.groups.count();
        named
            .map(|group| group as u32)
            .filter(|group| *group < count)
            .unwrap_or_else(|| {
                meridian_changes::groups::owner(crate::range::dataset_of(partition), count)
            })
    }

    /// Whether a read here answers `partition`, its row naming `named` and
    /// standing at `here` by the caller's own look: where its group writes
    /// this database.
    fn serves(&self, partition: &str, named: Option<i32>, here: u64) -> bool {
        let group = self.group_named(partition, named);
        meridian_changes::databases::of_group(group, self.databases) == self.database
            // Held here, its group's home not at or past it yet: its head
            // is here (step 3d; ruled 2026-11-14).
            || !self.headed_home(partition, group, here)
    }

    /// Whether a read here answers each partition, of every dataset (step
    /// 3d; section 6.4): `None` with one database, where it answers every
    /// one. A count of what the lake holds counts these alone, so a range a
    /// move copied to another database is counted once, where it is read.
    fn served_everywhere(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<Option<impl Fn(&str) -> bool + '_>> {
        self.reaches(|_| true)?;
        if self.databases <= 1 {
            return Ok(None);
        }
        // Noted as a read's are, by the same rows: a sum over several
        // databases is held to them ([`standing_during`]).
        let mut rows: Vec<Standing> = client
            .query(
                "SELECT dataset, head, state = 'open', writer_group, closed_at IS NOT NULL,
                        generation, epoch
                   FROM lake_partition",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| self.standing_from(row))
            .collect();
        for row in &mut rows {
            let named = row.group.map(|group| group as i32);
            row.served = self.serves(&row.partition, named, row.head);
        }
        let served: BTreeMap<String, bool> = rows
            .iter()
            .map(|row| (row.partition.clone(), row.served))
            .collect();
        noted(rows);
        // A test commits a copy here, between the heads and the rows.
        if cfg!(debug_assertions) {
            meridian_changes::moves::points::reached("lake.sum.heads", &self.database.to_string())
                .map_err(StoreError::Unavailable)?;
        }
        Ok(Some(move |partition: &str| {
            served
                .get(partition)
                .copied()
                .unwrap_or_else(|| self.serves(partition, None, 0))
        }))
    }

    /// Every alias this database keeps: `(replaced, stays, heard_at_ns)`.
    pub fn alias_rows(&self) -> Result<Vec<(String, String, i64)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT replaced, stays, heard_at_ns FROM lake_alias ORDER BY replaced",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect())
    }

    /// The alias this database keeps of each of `replaced`, as
    /// [`Self::alias_rows`] answers it.
    pub(crate) fn alias_rows_of(&self, replaced: &[&str]) -> Result<Vec<(String, String, i64)>> {
        let sql = "SELECT replaced, stays, heard_at_ns FROM lake_alias WHERE replaced = ANY($1)";
        let rows = self.conn()?.query(sql, &[&replaced]);
        let rows = rows.map_err(unavailable)?;
        let alias = |row: &postgres::Row| (row.get(0), row.get(1), row.get(2));
        Ok(rows.iter().map(alias).collect())
    }

    /// Aliases database 0 kept, copied here where missing: answers how many
    /// were missing. Idempotent; logs nothing, as database 0 logged each.
    pub fn copy_aliases(&self, aliases: &[(String, String, i64)]) -> Result<u64> {
        if aliases.is_empty() {
            return Ok(0);
        }
        let (replaced, rest): (Vec<&str>, Vec<(&str, i64)>) = aliases
            .iter()
            .map(|(r, s, at)| (r.as_str(), (s.as_str(), *at)))
            .unzip();
        let (stays, at): (Vec<&str>, Vec<i64>) = rest.into_iter().unzip();
        let copied = self
            .conn()?
            .execute(
                "INSERT INTO lake_alias (replaced, stays, heard_at_ns)
                 SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[])
                 ON CONFLICT (replaced) DO NOTHING",
                &[&replaced, &stays, &at],
            )
            .map_err(unavailable)?;
        Ok(copied)
    }

    /// Closed-day re-checks database 0 kept, copied here where missing (the
    /// same row, re-check, reason and time): answers how many were missing.
    pub fn copy_amendments(&self, amendments: &[ClosedDayAmendment]) -> Result<u64> {
        if amendments.is_empty() {
            return Ok(0);
        }
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let mut copied = 0;
            for amendment in amendments {
                copied += tx
                    .execute(
                        "INSERT INTO lake_closed_day
                            (dataset, sequence, reason, closed_day, why, at_ns, row_key)
                     SELECT $1, $2, $3, $4, $5, $6, NULLIF($7, '')
                      WHERE NOT EXISTS (
                            SELECT 1 FROM lake_closed_day
                             WHERE dataset = $1 AND sequence = $2 AND at_ns = $6 AND why = $5
                               AND coalesce(row_key, '') = $7)",
                        &[
                            &amendment.dataset,
                            &(amendment.sequence as i64),
                            &closed_reason(amendment.closed_day.as_ref()),
                            &amendment
                                .closed_day
                                .as_ref()
                                .map(|check| check.encode_to_vec()),
                            &amendment.why,
                            &amendment.at_ns,
                            &amendment.row_key,
                        ],
                    )
                    .map_err(unavailable)?;
            }
            Ok(copied)
        })
    }

    /// Quality assessments database 0 kept, copied here where missing:
    /// answers how many were missing.
    pub fn copy_assessments(&self, assessments: &[Assessment]) -> Result<u64> {
        if assessments.is_empty() {
            return Ok(0);
        }
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let mut copied = 0;
            for a in assessments {
                let reasons: Vec<i16> = a.reasons.iter().map(|r| *r as i16).collect();
                copied += tx
                .execute(
                    "INSERT INTO lake_quality_assessment
                            (dataset, sequence, row_key, version, state, reasons, by_instance, at_ns)
                     SELECT $1, $2, $3, $4, $5, $6, $7, $8
                      WHERE NOT EXISTS (
                            SELECT 1 FROM lake_quality_assessment
                             WHERE dataset = $1 AND sequence = $2 AND row_key = $3
                               AND version = $4 AND by_instance = $7 AND at_ns = $8)",
                    &[
                        &a.dataset,
                        &(a.sequence as i64),
                        &a.row_key,
                        &(a.version as i64),
                        &(a.state as i16),
                        &reasons,
                        &a.by_instance,
                        &a.at_ns,
                    ],
                )
                .map_err(unavailable)?;
            }
            Ok(copied)
        })
    }

    /// Every entry of this database's own control journal, in order: `(kind,
    /// body, committed_at_ns)`. A database past the first keeps a short one
    /// -- its writer groups' takeovers, its ranges' splits and moves, its
    /// datasets' gaps -- which database 0's relays.
    pub fn control_entries(&self) -> Result<Vec<(String, Vec<u8>, i64)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT kind, body, committed_at_ns FROM lake_control_change ORDER BY sequence",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect())
    }

    /// `entries` from another database's control journal, each logged in
    /// this one's where it holds none of the same kind and body, in order,
    /// in one transaction under this writer's epoch: answers how many. A
    /// record keeps its own times; only its place in this journal is new.
    pub fn relay_control(&self, entries: &[(String, Vec<u8>, i64)]) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let kinds: Vec<&str> = {
                let mut kinds: Vec<&str> = entries.iter().map(|(k, _, _)| k.as_str()).collect();
                kinds.sort_unstable();
                kinds.dedup();
                kinds
            };
            let held: std::collections::HashSet<(String, Vec<u8>)> = tx
                .query(
                    "SELECT kind, body FROM lake_control_change WHERE kind = ANY($1)",
                    &[&kinds],
                )
                .map_err(unavailable)?
                .iter()
                .map(|row| {
                    let body: Vec<u8> = row.get(1);
                    (row.get(0), meridian_changes::integrity::digest(&body))
                })
                .collect();
            let owed: Vec<(&str, Vec<u8>, i64)> = entries
                .iter()
                .filter(|(kind, body, _)| {
                    !held.contains(&(kind.clone(), meridian_changes::integrity::digest(body)))
                })
                .map(|(kind, body, at)| (kind.as_str(), body.clone(), *at))
                .collect();
            if owed.is_empty() {
                return Ok(0);
            }
            self.log_control(tx, &owed)?;
            Ok(owed.len())
        })
    }
}

/// Assignments (step 3d; sections 6.1 and 6.4): what each database's
/// partitions are, and their writer groups recorded in this one's control
/// partition.
impl PostgresStore {
    /// Each partition this database holds, with its epoch.
    pub fn partition_epochs(&self) -> Result<Vec<(String, i64)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, epoch FROM lake_partition ORDER BY dataset",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect())
    }

    /// `other`'s partitions' writer groups recorded in this store's control
    /// partition where they changed: database 0's record of a database past
    /// it.
    pub fn record_assignments_of(
        &self,
        other: &PostgresStore,
        groups: meridian_changes::groups::Groups,
        at_ns: i64,
    ) -> Result<usize> {
        let held = other.partition_epochs()?;
        self.record_assignments_for(&held, groups, at_ns)
    }

    /// Each of `held`'s partitions whose group the control partition last
    /// recorded otherwise (none: group 0) recorded as `groups` assigns it.
    fn record_assignments_for(
        &self,
        held: &[(String, i64)],
        groups: meridian_changes::groups::Groups,
        at_ns: i64,
    ) -> Result<usize> {
        self.epoch_now()?;
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            // Each dataset's group as last recorded: none, group 0.
            let mut recorded: BTreeMap<String, u32> = BTreeMap::new();
            for row in tx
                .query(
                    "SELECT body FROM lake_control_change WHERE kind = $1 ORDER BY sequence",
                    &[&crate::store::CONTROL_OWNER],
                )
                .map_err(unavailable)?
            {
                let body: Vec<u8> = row.get(0);
                let owner =
                    meridian_domain::v1::PartitionOwner::decode(&body[..]).map_err(unreadable)?;
                recorded.insert(owner.partition, owner.group);
            }
            let mut changed = Vec::new();
            for (dataset, epoch) in held {
                // A range is its dataset's group's.
                let group = groups.owner(crate::range::dataset_of(dataset));
                if recorded.get(dataset).copied().unwrap_or(0) != group {
                    let owner = meridian_domain::v1::PartitionOwner {
                        component: "lake".into(),
                        partition: dataset.clone(),
                        group,
                        writer: String::new(),
                        epoch: (*epoch as u64).max(1),
                    };
                    changed.push((crate::store::CONTROL_OWNER, owner.encode_to_vec(), at_ns));
                }
            }
            if changed.is_empty() {
                return Ok(0);
            }
            self.log_control(tx, &changed)?;
            Ok(changed.len())
        })
    }
}
