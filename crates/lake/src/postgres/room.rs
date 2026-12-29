//! What each transaction of this store that names no month asks of its
//! member's [`Gate`], and how many months that is: each range's count, from
//! Postgres's catalogue, as this store last read it.
//!
//! The place is asked for before a session is taken, by the count known by
//! then. A transaction that finds more once begun takes the more where
//! there is room and is refused where there is none, never waiting as it
//! holds a snapshot or a lock: what it found is known to the next.
//!
//! KNOWN GAP: a server whose owner set `plan_cache_mode =
//! force_generic_plan` locks more than is counted here: a statement run
//! again on a session is planned for any ranges, and locks every month the
//! lake keeps.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use meridian_clock::Deadline;
use postgres::{GenericClient, Transaction};

use super::{unavailable, Connection, PostgresStore, Result, StoreError};
use crate::gate::{
    in_its_own_time, Asks, Gate, LockTables, NoRoom, Place, A_MONTH_READ, A_MONTH_WRITTEN,
    RAISED_BY,
};
use crate::leaves::MONTHS_A_TRANSACTION;
use crate::row::Observation;

/// What a read made in runs leaves of its caller's deadline for its answer's
/// way back.
const HANDED_BACK: Duration = Duration::from_millis(250);

/// How old the lake's own count of months may be: it is every range's, which
/// no one transaction reads.
const EVERY_MONTH_KEPT_FOR: Duration = Duration::from_secs(60);

/// The most months, of its ranges together, a read by its window locks
/// uncounted: those a year of one range touches.
const FEW_MONTHS: u64 = 13;

/// The window of a read that has none: every month its ranges keep.
pub(super) const EVERY_MONTH_KEPT: u64 = u64::MAX;

/// Every partition of the datasets ($1), open and closed, with the months'
/// tables each has.
const RANGES_AND_MONTHS: &str = "SELECT p.dataset,
            (SELECT count(*) FROM pg_inherits i
              WHERE i.inhparent = to_regclass('lake_row_' ||
                    left(encode(sha256(convert_to(p.dataset, 'UTF8')), 'hex'), 16)))
       FROM lake_partition p
      WHERE p.dataset = ANY($1)
         OR EXISTS (SELECT 1 FROM unnest($1::text[]) AS d(id)
                     WHERE starts_with(p.dataset, d.id || '/'))";

/// Every month's table of `lake_row`, whatever its range.
const EVERY_MONTH: &str = "SELECT count(*) FROM pg_inherits m
       JOIN pg_inherits r ON r.inhrelid = m.inhparent
      WHERE r.inhparent = 'lake_row'::regclass";

/// The bound of each table of `lake_row` that no row of `lake_partition`
/// names: a range's, made and not opened yet or its record gone, or the
/// release before's, which holds rows of any, while it is still converted.
const RANGES_UNNAMED: &str = "SELECT pg_get_expr(c.relpartbound, c.oid)
       FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
      WHERE i.inhparent = 'lake_row'::regclass
        AND c.relname::text NOT IN (
            SELECT 'lake_row_' || left(encode(sha256(convert_to(p.dataset, 'UTF8')), 'hex'), 16)
              FROM lake_partition p)
     UNION ALL SELECT 'DEFAULT' WHERE to_regclass('lake_row_legacy') IS NOT NULL";

/// Whether a table of `lake_row` with this bound could hold a row of
/// `dataset`: a range's is made for its ID alone (`lake_make_range`), which
/// names its dataset; one read any other way could.
fn may_hold(bound: Option<&str>, dataset: &str) -> bool {
    bound
        .and_then(|bound| bound.strip_prefix("FOR VALUES IN ('")?.strip_suffix("')"))
        .filter(|range| !range.contains('\''))
        .is_none_or(|range| crate::range::is_of(range, dataset))
}

/// The datasets ($1) once each, in the order the database keeps their rows in.
const IN_ITS_ORDER: &str = "SELECT d.id FROM unnest($1::text[]) AS d(id)
      GROUP BY d.id ORDER BY d.id";

/// The locks every other session of the server holds, in whichever database.
const HELD_BY_OTHERS: &str = "SELECT count(*) FROM pg_locks
      WHERE pid IS DISTINCT FROM pg_backend_pid()";

/// The months' tables a store knows of.
#[derive(Debug, Default)]
pub(super) struct Months {
    /// Each dataset's partitions, each with its own.
    of: Mutex<HashMap<String, BTreeMap<String, u64>>>,
    /// Every one the lake keeps, and when that is read again.
    every: Mutex<Option<(u64, Deadline)>>,
}

impl Months {
    fn of(&self) -> std::sync::MutexGuard<'_, HashMap<String, BTreeMap<String, u64>>> {
        self.of.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn every(&self) -> std::sync::MutexGuard<'_, Option<(u64, Deadline)>> {
        self.every.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Each read again before its next transaction: a batch failed.
    pub(super) fn forget(&self) {
        self.of().clear();
        *self.every() = None;
    }

    /// The datasets of `partitions` read again likewise: some were made.
    pub(super) fn made_in<'a>(&self, partitions: impl IntoIterator<Item = &'a str>) {
        let mut known = self.of();
        for partition in partitions {
            known.remove(crate::range::dataset_of(partition));
        }
    }
}

/// The locks of a read of `window` months at most of each of `ranges`, each
/// with the months it keeps.
fn locks_to_read(ranges: &BTreeMap<String, u64>, window: u64) -> u64 {
    let months = ranges.values().map(|kept| window.min(*kept));
    months.sum::<u64>() * A_MONTH_READ
}

/// What one write's transaction may lock, across its datasets.
pub(super) struct Room<'a> {
    place: &'a mut Place,
    locks: u64,
}

impl<'a> Room<'a> {
    pub(super) fn of(place: &'a mut Place) -> Self {
        Self {
            place,
            locks: MADE_IN_IT,
        }
    }
}

/// The months a write's own transaction may make.
const MADE_IN_IT: u64 = MONTHS_A_TRANSACTION as u64 * A_MONTH_WRITTEN;

/// The months of those of `known`'s ranges that hold one of `anchors`: the
/// open one each is written to and every one that was split from.
fn months_of_lineages(known: &BTreeMap<String, u64>, anchors: &BTreeSet<u16>) -> u64 {
    known
        .iter()
        .filter(|(partition, _)| {
            let (_, lo, hi) = crate::range::parse(partition);
            anchors.range(lo..=hi).next().is_some()
        })
        .map(|(_, months)| months)
        .sum()
}

/// Every partition of `datasets`, and its months' tables.
pub(super) fn ranges_and_months(
    client: &mut impl GenericClient,
    datasets: &[String],
) -> Result<BTreeMap<String, u64>> {
    let found = client
        .query(RANGES_AND_MONTHS, &[&datasets])
        .map_err(unavailable)?;
    Ok(found
        .iter()
        .map(|row| (row.get(0), row.get::<_, i64>(1) as u64))
        .filter(|(partition, _): &(String, u64)| crate::range::is_of_any(partition, datasets))
        .collect())
}

/// The sooner of `end` and `other`, where there is another.
fn sooner(end: Deadline, other: Option<Deadline>) -> Deadline {
    match other {
        Some(other) if other.left() < end.left() => other,
        _ => end,
    }
}

/// What the reads of one request may still wait, over all of them: the runs
/// of one, a page's choosing of its rows and its reading of them, a read of
/// each of several databases.
///
/// For room, the time the request may wait in all
/// ([`meridian_budget::Waits`]), its turn and its first room included: what
/// it spends reading, handing its rows on, or on anything else between two
/// waits, is no wait and is not counted. The wait for one of the listing's
/// counts (`hot/counts.rs`) and for a place to build a whole answer
/// (`pages.rs`) are among them. For a session, the pool's own time
/// at each transaction. Each wait but the request's first ends as its caller
/// has gone, less the answer's way back, and neither a run nor a later read
/// is begun after that; a thread that knows no caller's deadline adds no
/// bound, and one that answers no request none for room.
pub(crate) struct Waits {
    gone: Option<Deadline>,
    of: Option<Arc<meridian_budget::Waits>>,
}

impl Waits {
    /// Of the request this thread answers, where it answers one.
    pub(crate) fn of_this_request() -> Self {
        let gone = meridian_bus::read_after::deadline()
            .map(|deadline| Deadline::at(deadline.checked_sub(HANDED_BACK).unwrap_or(deadline)));
        let of = meridian_budget::waiting().map(|waiting| waiting.waits);
        Self { gone, of }
    }

    /// Whether the request read the store, or waited for room there, before.
    fn again(&self) -> bool {
        self.of.as_ref().is_some_and(|of| of.had_its_first())
    }

    /// When the next transaction's waits end, the pool giving it until `end`:
    /// refused where its caller has gone by now.
    pub(super) fn end(&self, end: Deadline) -> Result<Deadline> {
        match self.gone.filter(|gone| gone.left().is_zero()) {
            Some(_) => Err(StoreError::Unavailable(
                "the caller's deadline left no time to read the rest; ask again".into(),
            )),
            None => Ok(sooner(end, self.gone)),
        }
    }

    /// When a read's waits end, the pool giving it until `end`: that, where
    /// it is the request's first.
    pub(super) fn begin(&self, end: Deadline) -> Result<Deadline> {
        match self.again() {
            true => self.end(end),
            false => Ok(end),
        }
    }

    /// Of a request that may wait until `until`, for a test of what waits.
    #[cfg(test)]
    pub(crate) fn of_one_until(until: Option<std::time::Instant>) -> Self {
        let of = until.map(|end| Arc::new(meridian_budget::Waits::of_one_whose_first_ends(end)));
        Self { gone: None, of }
    }

    /// `wait` for room, given when it ends: the time it took is taken from
    /// what the request has left.
    pub(crate) fn for_room<T>(&self, wait: impl FnOnce(Option<Deadline>) -> T) -> T {
        let gone = self.gone.filter(|_| self.again());
        match self.of.as_ref().map(|of| of.begin()) {
            None => wait(None),
            Some(counted) => wait(Some(sooner(counted.until, gone))),
        }
    }

    /// The request reads the store with no room asked for: what it does from
    /// here on is no wait either.
    pub(super) fn none_for_room(&self) {
        self.for_room(|_| ());
    }
}

/// How long a look at the server whose wait is spent is given for a session
/// ([`PostgresStore::room`]): one that is idle, or, the pool keeping none
/// idle and every other held or closed as it was given back, one opened in
/// that time (the connect, TLS, the timeline's read and [`Opened`]'s). None
/// in it, the look fails and what asked is refused to ask again, or
/// retention's round removes nothing: late, never wrong.
const A_LOOK: Duration = Duration::from_millis(50);

/// What the other sessions of `client`'s server hold in its lock table.
fn held_by_others(client: &mut impl GenericClient) -> Result<u64> {
    let held: i64 = client
        .query_one(HELD_BY_OTHERS, &[])
        .map_err(unavailable)?
        .get(0);
    Ok(held as u64)
}

impl PostgresStore {
    /// The store, one of `connections` the lake's members may hold to its
    /// database in all, as the chart counts them: its share of the locks
    /// its server has room for is by them ([`crate::gate`]).
    pub fn among(self, connections: u32) -> Self {
        self.joined.among(connections);
        self
    }

    /// The store, counted with its member's others in `tables` where they
    /// are on one server.
    pub fn sharing(self, tables: &LockTables) -> Self {
        self.joined.shares(tables);
        self
    }

    /// The store, `budget` in place of what its server has room for: a
    /// test's.
    #[doc(hidden)]
    pub fn with_lock_budget(self, budget: u64) -> Self {
        self.joined.gate().given(budget);
        self
    }

    /// The store, its transactions waiting `waits` at most to begin, in place
    /// of the pool's own time for a session: a test's.
    #[doc(hidden)]
    pub fn with_waits(self, waits: Duration) -> Self {
        let waits = Some(waits);
        Self { waits, ..self }
    }

    /// The member's share of its server's locks, none where it holds
    /// nothing back; what its transactions in flight may take of it; and
    /// how many wait: a test's.
    #[doc(hidden)]
    pub fn locks_in_flight(&self) -> (Option<u64>, u64, usize) {
        let (in_flight, waiting) = self.joined.gate().in_flight();
        (self.joined.gate().share(), in_flight, waiting)
    }

    /// When a transaction asked for now is given up on: the pool's own time
    /// for a session, the place's wait within it.
    pub(super) fn given_up_at(&self) -> Deadline {
        Deadline::after(self.waits.unwrap_or_else(|| self.pool.wait()))
    }

    /// The gate of this store's server, which its first session tells: one
    /// is opened for it where there was none yet, as a store made without
    /// waiting for its database has none
    /// ([`Self::connect_without_waiting`]).
    fn gate(&self, end: Deadline) -> Result<Arc<Gate>> {
        if !self.joined.knows_its_server() {
            self.conn_by(end)?;
        }
        Ok(self.joined.gate())
    }

    /// Room for `locks`, waited for until `end`, and no longer than the
    /// request this thread answers may still wait.
    fn room(&self, asks: Asks, locks: u64, end: Deadline) -> Result<Place> {
        let waits = Waits::of_this_request();
        waits.for_room(|until| self.room_by(asks, locks, end, until, waits.gone))
    }

    /// [`Self::room`], its request waiting until `waits` and its caller
    /// `gone` where it said.
    fn room_by(
        &self,
        asks: Asks,
        locks: u64,
        end: Deadline,
        waits: Option<Deadline>,
        gone: Option<Deadline>,
    ) -> Result<Place> {
        let (_, own) = meridian_changes::answering::within(end.left());
        let until = sooner(own, waits);
        // On this store's own server: a read replica may share a gate with
        // another, each with a lock table of its own. The session goes back
        // as it is answered.
        let held = || {
            let spent = StoreError::Unavailable("its caller waits no longer".into());
            in_its_own_time(sooner(own, gone), spent, || {
                // The wait spent, a session that is idle or opened within a
                // look: none is given in no time at all.
                let by = match until.left().is_zero() {
                    true => Deadline::after(A_LOOK),
                    false => until,
                };
                held_by_others(&mut *self.conn_by(by)?)
            })
        };
        let entered = self.joined.gate().enter(asks, locks, until, held);
        entered.map_err(|none| match none {
            NoRoom::Share(others, share) => no_room(
                asks,
                others.max(locks) > share,
                &format!(
                    "{locks} locks, beside the {others} its member's others may take of a \
                     share of {share}"
                ),
            ),
            NoRoom::Server(others, budget) => no_room(
                asks,
                // Its server is asked only of one past the share.
                true,
                &format!(
                    "{locks} locks, beside the {others} its server's other sessions hold, of a \
                     budget of {budget}"
                ),
            ),
            NoRoom::Unasked(failed) => failed,
            NoRoom::Never(budget) => never_fits(locks, budget),
        })
    }

    /// A session for the transaction that holds `place`, closed after one
    /// past the member's share: Postgres keeps some 4 KiB in it for each
    /// table and index it read.
    fn conn_at(&self, place: Place, end: Deadline) -> Result<(Place, Connection)> {
        let mut conn = self.conn_by(end)?;
        conn.closed_where(place.wide());
        Ok((place, conn))
    }

    /// Whether a read of `window` months of each of `datasets`' ranges is of
    /// too few to be counted, by the ranges known by now: nothing is asked,
    /// and a dataset of none known is taken for one range.
    pub(super) fn reads_few(&self, datasets: &[String], window: u64) -> bool {
        let known = self.months.of();
        let ranges = |of: &String| known.get(of).map_or(1, |its| its.len().max(1) as u64);
        let named: BTreeSet<&String> = datasets.iter().collect();
        window.saturating_mul(named.into_iter().map(ranges).sum()) <= FEW_MONTHS
    }

    /// The months of each of `datasets`' ranges, read where one is not known.
    fn months_known(
        &self,
        datasets: &[String],
        end: Deadline,
    ) -> Result<HashMap<String, BTreeMap<String, u64>>> {
        // Answered from this look and what is read after it: another thread
        // may forget them all meanwhile.
        let mut answer: HashMap<String, BTreeMap<String, u64>> = {
            let known = self.months.of();
            let each = datasets.iter();
            each.filter_map(|of| Some((of.clone(), known.get(of)?.clone())))
                .collect()
        };
        let unknown = datasets.iter().filter(|of| !answer.contains_key(*of));
        let unknown: Vec<String> = unknown.cloned().collect();
        if !unknown.is_empty() {
            let found = ranges_and_months(&mut *self.conn_by(end)?, &unknown)?;
            self.know(&unknown, &found);
            answer.extend(unknown.into_iter().map(|of| {
                let its = months_of(&found, &of);
                (of, its)
            }));
        }
        Ok(answer)
    }

    /// `found`, every partition of `datasets`, known from here on.
    fn know(&self, datasets: &[String], found: &BTreeMap<String, u64>) {
        let mut known = self.months.of();
        for dataset in datasets {
            known.insert(dataset.clone(), months_of(found, dataset));
        }
    }

    /// A session to read every month of `datasets`' ranges on, and its place
    /// among its member's. One of them past the budget alone is refused
    /// before the read's session is taken.
    pub(super) fn conn_to_read(&self, datasets: &[String]) -> Result<(Place, Connection)> {
        let end = Waits::of_this_request().begin(self.given_up_at())?;
        self.conn_for(datasets, EVERY_MONTH_KEPT, end, too_wide)
    }

    /// [`Self::conn_to_read`] for a statement that names `partition` alone:
    /// its own months, and every one of its dataset's where it was made since
    /// they were counted.
    pub(super) fn conn_to_read_range(&self, partition: &str) -> Result<(Place, Connection)> {
        let end = Waits::of_this_request().begin(self.given_up_at())?;
        let mut locks = 0;
        if let Some(budget) = self.gate(end)?.budget() {
            let dataset = crate::range::dataset_of(partition);
            for its in self.months_known(&[dataset.to_string()], end)?.values() {
                let months = its.get(partition).copied();
                locks = months.unwrap_or_else(|| its.values().sum()) * A_MONTH_READ;
            }
            too_wide(dataset, locks, budget)?;
        }
        let place = self.room(Asks::Read, locks, end)?;
        self.conn_at(place, end)
    }

    /// `datasets` in the runs a read of `window` months of each of their
    /// ranges is made in, where one transaction would pass the member's share: each of as many as the
    /// share has room for, one past it going alone, and none in two. One
    /// past the budget by itself is refused before any is read.
    pub(super) fn runs_to_read(
        &self,
        datasets: &[String],
        window: u64,
        end: Deadline,
    ) -> Result<Option<Vec<Vec<String>>>> {
        let gate = self.gate(end)?;
        let (Some(budget), Some(share)) = (gate.budget(), gate.share()) else {
            return Ok(None);
        };
        let known = self.months_known(datasets, end)?;
        let locks_of = |dataset: &String| locks_to_read(&known[dataset], window);
        for dataset in datasets {
            too_wide(dataset, locks_of(dataset), budget)?;
        }
        if known.len() == 1 || known.keys().map(locks_of).sum::<u64>() <= share {
            return Ok(None);
        }
        let ordered = self
            .conn_by(end)?
            .query(IN_ITS_ORDER, &[&datasets])
            .map_err(unavailable)?;
        let mut runs: Vec<Vec<String>> = Vec::new();
        let mut locks = 0;
        for dataset in ordered.iter().map(|row| row.get::<_, String>(0)) {
            let its = locks_of(&dataset);
            match runs.last_mut().filter(|_| locks + its <= share) {
                Some(run) => {
                    locks += its;
                    run.push(dataset);
                }
                None => {
                    locks = its;
                    runs.push(vec![dataset]);
                }
            }
        }
        Ok(Some(runs))
    }

    /// [`Self::conn_to_read`], a session waited for until `end`, for a read
    /// that was cut: the whole of it, or one run of it. One that grew past the budget since it was cut is refused to be asked
    /// again, as any is once rows of the read were `handed` on.
    pub(super) fn conn_to_read_run(
        &self,
        run: &[String],
        window: u64,
        end: Deadline,
        handed: bool,
    ) -> Result<(Place, Connection)> {
        let locks = Cell::new(0);
        self.conn_for(run, window, end, |dataset, its, budget| {
            if !handed {
                too_wide(dataset, its, budget)?;
            }
            locks.set(locks.get() + its);
            match locks.get() <= budget {
                true => Ok(()),
                false => Err(self.no_room_grown(Asks::Read, locks.get())),
            }
        })
    }

    /// [`Self::conn_to_read`] for the member's own work and an act's look at
    /// the row it names: past the budget it goes alone, as a write does.
    pub(super) fn conn_to_read_its_own(&self, dataset: &str) -> Result<(Place, Connection)> {
        let dataset = [dataset.to_string()];
        let end = self.given_up_at();
        self.conn_for(&dataset, EVERY_MONTH_KEPT, end, |_, _, _| Ok(()))
    }

    /// `holds` is asked of each dataset, with its locks and the budget.
    fn conn_for(
        &self,
        datasets: &[String],
        window: u64,
        end: Deadline,
        holds: impl Fn(&str, u64, u64) -> Result<()>,
    ) -> Result<(Place, Connection)> {
        let mut locks = 0;
        if let Some(budget) = self.gate(end)?.budget() {
            for (dataset, months) in self.months_known(datasets, end)? {
                let its = locks_to_read(&months, window);
                holds(&dataset, its, budget)?;
                locks += its;
            }
        }
        let place = self.room(Asks::Read, locks, end)?.by_window(window);
        self.conn_at(place, end)
    }

    /// The ranges retention names to remove `dataset`'s rows, and the months
    /// it locks: its own, each with every month kept of it here, whichever
    /// database answers for it; or none, and every month of the lake, where
    /// one of its rows may be of a range that nothing names
    /// ([`RANGES_UNNAMED`], [`may_hold`]).
    pub(super) fn ranges_of_it(
        &self,
        client: &mut impl GenericClient,
        dataset: &str,
    ) -> Result<(Option<Vec<String>>, u64)> {
        let unnamed = client.query(RANGES_UNNAMED, &[]).map_err(unavailable)?;
        if unnamed.iter().any(|table| may_hold(table.get(0), dataset)) {
            let months = client.query_one(EVERY_MONTH, &[]).map_err(unavailable)?;
            return Ok((None, months.get::<_, i64>(0) as u64));
        }
        let found = ranges_and_months(client, &[dataset.to_string()])?;
        let months = found.values().sum();
        Ok((Some(found.into_keys().collect()), months))
    }

    /// A session to remove `dataset`'s rows on, and its place: for the lake's
    /// own timer, which no caller waits on, so it takes a read's turn: behind
    /// the writes asked before it, and behind later ones for a third of its
    /// wait at most. Refused room at each look, it goes alone at the end of
    /// its wait, within twice the budget ([`Asks::Upkeep`]); what it is
    /// refused there its next round does.
    pub(super) fn conn_to_remove(&self, dataset: &str) -> Result<(Place, Connection)> {
        let end = self.given_up_at();
        if self.gate(end)?.share().is_none() {
            return self.conn_at(Place::uncounted(), end);
        }
        let (_, months) = self.ranges_of_it(&mut *self.conn_by(end)?, dataset)?;
        let place = self.room(Asks::Upkeep, months * A_MONTH_WRITTEN, end)?;
        self.conn_at(place, end)
    }

    /// [`Self::ranges_of_it`] as retention's transaction reads them, their
    /// months held to its `place`, never waited for.
    pub(super) fn removal_holds(
        &self,
        tx: &mut Transaction<'_>,
        place: &mut Place,
        dataset: &str,
    ) -> Result<Option<Vec<String>>> {
        let (named, months) = self.ranges_of_it(tx, dataset)?;
        let locks = months * A_MONTH_WRITTEN;
        match place.grows_to(locks, || held_by_others(tx))? {
            true => Ok(named),
            false => Err(self.no_room_grown(Asks::Read, locks)),
        }
    }

    /// A session for a statement that names no range, and its place: it
    /// locks every month the lake keeps.
    pub(super) fn conn_to_read_every_month(&self) -> Result<(Place, Connection)> {
        self.conn_for_every_month(Asks::Read, A_MONTH_READ)
    }

    /// [`Self::conn_to_read_every_month`] at `a_month` each: for the scrub,
    /// one of whose statements writes, in a read's turn all the same.
    pub(super) fn conn_for_every_month(
        &self,
        asks: Asks,
        a_month: u64,
    ) -> Result<(Place, Connection)> {
        let end = self.given_up_at();
        if self.gate(end)?.share().is_none() {
            return self.conn_at(Place::uncounted(), end);
        }
        let known = *self.months.every();
        let months = match known.filter(|(_, until)| !until.left().is_zero()) {
            Some((months, _)) => months,
            None => {
                let months: i64 = self
                    .conn_by(end)?
                    .query_one(EVERY_MONTH, &[])
                    .map_err(unavailable)?
                    .get(0);
                let until = Deadline::after(EVERY_MONTH_KEPT_FOR);
                *self.months.every() = Some((months as u64, until));
                months as u64
            }
        };
        let place = self.room(asks, months * a_month, end)?;
        self.conn_at(place, end)
    }

    /// Every partition of `datasets` kept in this database, for a read to
    /// name in its transaction, their months held to its `place`: whichever
    /// database answers for each.
    pub(super) fn kept_partitions(
        &self,
        client: &mut impl GenericClient,
        datasets: &[String],
        place: &mut Place,
    ) -> Result<Vec<String>> {
        let found = ranges_and_months(client, datasets)?;
        self.read_holds(client, place, datasets, &found)?;
        Ok(super::with_their_own(datasets, found.into_keys()))
    }

    /// `found`, the ranges a read is about to name in its transaction, held
    /// to `place`.
    fn read_holds(
        &self,
        client: &mut impl GenericClient,
        place: &mut Place,
        datasets: &[String],
        found: &BTreeMap<String, u64>,
    ) -> Result<()> {
        self.know(datasets, found);
        let locks = locks_to_read(found, place.window());
        match place.grows_to(locks, || held_by_others(client))? {
            true => Ok(()),
            false => Err(self.no_room_grown(Asks::Read, locks)),
        }
    }

    /// A session to record `parts` on, each a dataset and its rows, in one
    /// transaction, and its place: a write reads its subjects' last
    /// sequences in every month of the ranges they were ever in. `asks` says
    /// whether they were taken from the write-ahead stream.
    pub(super) fn conn_to_write<'a>(
        &self,
        asks: Asks,
        parts: impl Iterator<Item = (&'a str, &'a [Observation])>,
    ) -> Result<(Place, Connection)> {
        let end = self.given_up_at();
        let (mut months, mut writes) = (0, 0);
        if self.gate(end)?.share().is_some() {
            let mut anchors: BTreeMap<&str, BTreeSet<u16>> = BTreeMap::new();
            for (dataset, rows) in parts {
                writes += 1;
                let subjects: BTreeSet<&str> = rows.iter().map(Observation::subject).collect();
                let hashed = subjects.into_iter().map(crate::range::hash);
                anchors.entry(dataset).or_default().extend(hashed);
            }
            let datasets: Vec<String> = anchors.keys().map(|of| of.to_string()).collect();
            let known = self.months_known(&datasets, end)?;
            let every_key = self.every_key_latest();
            for (dataset, anchors) in &anchors {
                let known = &known[*dataset];
                months += match every_key {
                    true => months_of_lineages(known, anchors),
                    false => known.values().sum(),
                };
            }
        }
        let locks = months * A_MONTH_WRITTEN + MADE_IN_IT;
        let place = self.room(asks, locks, end).inspect_err(|failed| {
            // Several together are each tried alone, and may fit.
            if writes == 1 && matches!(failed, StoreError::PastLockBudget(_)) {
                let gate = self.joined.gate();
                gate.says_refused(locks, gate.budget().unwrap_or_default());
            }
        })?;
        self.conn_at(place, end)
    }

    /// Whether `lake_latest` was found to hold every key, so a write reads
    /// its keys' latest versions there and not in every range.
    fn every_key_latest(&self) -> bool {
        self.latest_all.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// `dataset`'s rows about to be written in `tx` to the ranges holding
    /// `anchors`, held to `room` with what `tx` wrote of others before:
    /// `open` its open ranges as `tx` read them, one of which this store may
    /// not know. Before any head's lock is taken.
    pub(super) fn write_holds(
        &self,
        tx: &mut Transaction<'_>,
        dataset: &str,
        open: &[crate::range::Open],
        anchors: &BTreeSet<u16>,
        room: &mut Room<'_>,
    ) -> Result<()> {
        if self.joined.gate().share().is_none() {
            return Ok(());
        }
        let known = self.months.of().get(dataset).cloned();
        let known = known.filter(|known| open.iter().all(|o| known.contains_key(&o.partition)));
        let known = match known {
            Some(known) => known,
            None => {
                let datasets = [dataset.to_string()];
                let found = ranges_and_months(tx, &datasets)?;
                self.know(&datasets, &found);
                found
            }
        };
        let months = match self.every_key_latest() {
            true => months_of_lineages(&known, anchors),
            false => known.values().sum(),
        };
        room.locks += months * A_MONTH_WRITTEN;
        match room.place.grows_to(room.locks, || held_by_others(tx))? {
            true => Ok(()),
            false => match (room.place.asks(), self.joined.gate().budget()) {
                (Asks::Write, Some(budget)) if room.locks > budget => {
                    Err(never_fits(room.locks, budget))
                }
                (asks, _) => Err(self.no_room_grown(asks, room.locks)),
            },
        }
    }

    /// Refused as it found that it takes `locks`, more than it asked for.
    fn no_room_grown(&self, asks: Asks, locks: u64) -> StoreError {
        let share = self.joined.gate().share();
        no_room(
            asks,
            share.is_some_and(|share| locks > share),
            &format!("{locks} locks, more than were asked for before it began"),
        )
    }

    /// How many of the first of `datasets`, each a write's, one transaction
    /// is to record: as many as its member's share has room for, and one at
    /// least.
    pub(super) fn writes_a_transaction(&self, datasets: &[&str]) -> Result<usize> {
        let end = self.given_up_at();
        let Some(share) = self.gate(end)?.share() else {
            return Ok(datasets.len());
        };
        let named: BTreeSet<&str> = datasets.iter().copied().collect();
        let named: Vec<String> = named.into_iter().map(str::to_string).collect();
        let mut known = self.months_known(&named, end)?;
        let mut locks = MADE_IN_IT;
        let fit = datasets.iter().position(|dataset| {
            // Counted once: the next write to it reads the same months.
            let its = known.remove(*dataset).unwrap_or_default();
            locks += its.values().sum::<u64>() * A_MONTH_WRITTEN;
            locks > share
        });
        Ok(fit.unwrap_or(datasets.len()).max(1))
    }
}

/// Refused for good where `dataset`'s own read passes the budget: the same
/// read asked again is refused again until the server's setting is raised.
fn too_wide(dataset: &str, asked: u64, budget: u64) -> Result<()> {
    use meridian_pb::v1::{refusal_facts::Kind, RefusalFacts, RefusalReason, TooWideFacts};
    if asked <= budget {
        return Ok(());
    }
    let facts = TooWideFacts {
        asked,
        budget,
        rule: "max_locks_per_transaction".into(),
    };
    let words = meridian_bus::refusal_with_facts(
        RefusalReason::TooWide as i32,
        &RefusalFacts {
            kind: Some(Kind::TooWide(facts)),
        },
        format!(
            "dataset {dataset}: this read of it may take {asked} locks, and the \
             database's lock table has room for {budget}: raise max_locks_per_transaction \
             ({RAISED_BY})"
        ),
    );
    Err(StoreError::TooWide {
        dataset: dataset.to_string(),
        words,
    })
}

/// A write refused before it is sent, or with its transaction taken back,
/// and not for good: its caller cannot make it take fewer. Its request may
/// have recorded rows of another dataset, or in another database, before.
fn never_fits(locks: u64, budget: u64) -> StoreError {
    StoreError::PastLockBudget(format!(
        "overloaded: the write may take {locks} locks, and the database's lock table has room \
         for {budget}: this try did not record all of it, and the rest may be recorded once \
         max_locks_per_transaction is raised ({RAISED_BY})"
    ))
}

/// `dataset`'s ranges among those `found`, and their months.
fn months_of(found: &BTreeMap<String, u64>, dataset: &str) -> BTreeMap<String, u64> {
    let its = found.iter();
    its.filter(|(p, _)| crate::range::is_of(p, dataset))
        .map(|(p, months)| (p.clone(), *months))
        .collect()
}

/// Refused for load, before anything is sent or with nothing kept: a read
/// in the words a full lock table is answered in, a write as
/// [`StoreError::Overloaded`], and one the stream's writer took as
/// [`StoreError::Held`], the one kind it waits on and tells its callers of.
/// `alone` where it or what it waited for is past the member's share: what
/// lets more go beside each other is said too.
fn no_room(asks: Asks, alone: bool, why: &str) -> StoreError {
    let mut said = format!("the database's lock table has no room yet for {why}; ask again");
    if alone {
        said.push_str(&format!(
            ". A statement over a long history goes alone: a higher max_locks_per_transaction \
             ({RAISED_BY}) lets more go beside each other"
        ));
    }
    match asks {
        Asks::Read | Asks::Upkeep | Asks::Scrub => {
            StoreError::Unavailable(format!("{said} {}", meridian_bus::OUT_OF_LOCKS))
        }
        Asks::Write => StoreError::Overloaded(said),
        Asks::Taken => StoreError::Held(said),
    }
}

/// What a connection opened reads of its server for the member's [`Gate`],
/// after its timeline ([`meridian_changes::timeline::Watching`]): which
/// server it is, and its two figures, either of which changes only as the server is started again, which ends every
/// connection to it.
///
/// [`Gate`]: crate::gate::Gate
#[derive(Debug)]
pub(super) struct Opened {
    pub(super) watching: meridian_changes::timeline::Watching,
    pub(super) joined: std::sync::Arc<crate::gate::Joined>,
}

impl r2d2::CustomizeConnection<postgres::Client, postgres::Error> for Opened {
    fn on_acquire(
        &self,
        client: &mut postgres::Client,
    ) -> std::result::Result<(), postgres::Error> {
        self.watching.on_acquire(client)?;
        // Within the opening's own time, as the timeline's look is.
        let end = Deadline::after(meridian_changes::DATABASE_GIVE_UP);
        let read = meridian_changes::answering::until(end, || {
            client.query_one(
                "SELECT (SELECT system_identifier FROM pg_control_system())::text,
                        current_setting('max_locks_per_transaction')::bigint,
                        current_setting('max_connections')::bigint",
                &[],
            )
        })?;
        let (server, setting, connections): (&str, i64, i64) =
            (read.get(0), read.get(1), read.get(2));
        self.joined
            .server(server, setting as u64, connections as u64);
        Ok(())
    }
}
