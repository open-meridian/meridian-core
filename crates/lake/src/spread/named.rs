//! A read's answer taken only from the database the ownership record names
//! for each item (M2 section 5 rule 3; DL 2026-12-23, "A member whose
//! counts differ"). A member whose counts of writer groups or databases are
//! not the record's reckons a moved range read where it is not; what that
//! database answers is refused, retryably, and never given. So the member
//! serves nothing of it until its rollout replaces it.

use std::collections::BTreeMap;
use std::sync::Arc;

use meridian_bus::read_after::Head;
use meridian_changes::assignment::Assigned;

use super::{owners, Answered, Routed, Spread};
use crate::postgres::{PostgresStore, Standing};
use crate::row::{DataType, Observation};
use crate::store::{Result, Store, StoreError};

type Items = BTreeMap<String, (u32, meridian_changes::token::Token)>;

/// Whether the record's row for `item` says the database it names held rows
/// of it: a move's switch wrote its close, after the copy, or a split made
/// it there before the record named it. A row that says neither may be a
/// first placement nothing was written to.
// INTERIM(v32): a range first placed here, written, then lost with its database is read as never written, and answers empty, until a restore's reconcile (M2 4.7) finds it
pub(super) fn rows_were_there(item: &str, assigned: &Assigned) -> bool {
    assigned.closed_sequence.is_some() || crate::partition_moves::held::of_a_split(item)
}

/// A read of `item` refused: the record says database `named` held rows of
/// it, and it holds no row of it.
pub(super) fn no_row_of(item: &str, named: u32) -> StoreError {
    StoreError::Unavailable(format!(
        "range {item} is in database {named} by the ownership record, which holds no row of it: \
         its copy there is not made yet, or was lost with the database: ask again"
    ))
}

/// Whether the database whose rows of a dataset are `rows` holds the whole
/// of `partition`, split since: its row, and rows of ranges covering it. The
/// database it was split in keeps a row of each; a move of one takes that
/// range's row and its part of `partition`'s rows to another.
fn holds_every_part(rows: &[Standing], partition: &str) -> bool {
    let (_, lo, hi) = crate::range::parse(partition);
    let parts = rows
        .iter()
        .filter(|row| row.partition != partition)
        .map(|row| crate::range::parse(&row.partition))
        .filter(|(_, from, to)| lo <= *from && *to <= hi)
        .map(|(_, from, to)| (from, to));
    rows.iter().any(|row| row.partition == partition) && covered(parts, (lo, hi))
}

/// Whether `ranges` leave no hash of `lo` to `hi` out.
pub(super) fn covered(ranges: impl Iterator<Item = (u16, u16)>, (lo, hi): (u16, u16)) -> bool {
    let mut ranges: Vec<_> = ranges.collect();
    ranges.sort_unstable();
    let next = ranges.into_iter().fold(u32::from(lo), |next, (from, to)| {
        if u32::from(from) <= next {
            next.max(u32::from(to) + 1)
        } else {
            next
        }
    });
    next > u32::from(hi)
}

impl Answered {
    /// Whether each of `items` was answered by the database the ownership
    /// record names for it, and by no other. A row let go where it is named
    /// is [`Answered::under`]'s to refuse; one behind a move's pointer
    /// answers nothing that counts ([`Answered::whole`]).
    pub(super) fn where_named(&self, items: &Items) -> Result<()> {
        let rows = self.0.borrow();
        for (item, (named, _)) in items {
            let of = || rows.iter().filter(|row| row.partition == *item);
            let pointed = of()
                .filter(|row| !row.closed && !row.written && !row.served)
                .map(|row| row.head)
                .max()
                .unwrap_or(0);
            let unserved =
                of().any(|row| row.database == *named && row.written && !row.closed && !row.served);
            let other = of().find(|row| {
                row.database != *named && row.served && !row.closed && row.head >= pointed
            });
            let by = match other {
                Some(row) => format!("database {} answered it", row.database),
                None if unserved => "no database answered it".to_string(),
                None => continue,
            };
            return Err(StoreError::Unavailable(format!(
                "range {item} is in database {named} by the ownership record, and {by}: a move of \
                 it went by under the read, or this member's counts of writer groups and databases \
                 are not the record's: ask again"
            )));
        }
        Ok(())
    }

    /// Whether each item the record says had rows where it names it
    /// ([`rows_were_there`]) has a row there: one with none was lost with
    /// its database, or is not copied yet, and what was answered lacks its
    /// rows without saying so (DL 2026-12-24 23:16, 4).
    pub(super) fn none_lost(&self, routed: &Routed) -> Result<()> {
        let rows = self.0.borrow();
        for item in &routed.begun {
            let Some((named, _)) = routed.items.get(item) else {
                continue;
            };
            if !rows
                .iter()
                .any(|row| row.database == *named && row.partition == *item)
            {
                return Err(no_row_of(item, *named));
            }
        }
        Ok(())
    }

    /// Why a read is refused, asked again or not, where a range of it whose
    /// writer group is past the count is above the token the record routed
    /// it by: the group the count places it in raised it.
    // INTERIM(v32): past a lowered count of writer groups, in a lake of several databases, a range that the group the count places it in has raised is refused to every read, and every sum over the lake's datasets with it, while its head is above the token of the record's row for it, until the count is raised again or the record's seed at the lowered count, an upgrade's migrate, brings the row to the head, and from that group's next raise again; ended by rows part 6, a lowering refused while a going group holds an item (M2 4.3 step 8)
    pub(super) fn raised_past(&self, routed: &Routed) -> Option<StoreError> {
        let rows = self.0.borrow();
        routed.past_the_count.iter().find_map(|(item, way_back)| {
            let (named, held) = routed.items.get(item)?;
            rows.iter()
                .find(|row| row.database == *named && row.partition == *item)
                .filter(|row| row.written && !row.closed && row.token > *held)?;
            Some(StoreError::Unavailable(format!(
                "range {item} is not read: its head in database {named} is above the token the \
                 ownership record holds for it, until the count of writer groups is raised again \
                 or an upgrade's migrate seeds the record at this count: {way_back}"
            )))
        })
    }
}

impl Spread {
    /// The store `partition` is read in, alone of the lake's: the one the
    /// ownership record names, where one is wired, its map followed once
    /// more where the range is let go there, or not there though the record
    /// says it was ([`rows_were_there`]). Where the record names no such
    /// item: [`Self::unnamed`]. [`Self::of`]'s, by this member's own counts,
    /// only where no record is wired.
    pub(super) fn holding(&self, partition: &str) -> Result<&Arc<PostgresStore>> {
        if self.stores.len() > 1 && partition != meridian_changes::CONTROL {
            if let Some(open) = self.own().record_open() {
                let dataset = [crate::range::dataset_of(partition).to_string()];
                for fresh in [false, true] {
                    let routed = self.routed_by_record(&open, &dataset, fresh)?;
                    let Some((named, _)) = routed.items.get(partition) else {
                        match self.unnamed(partition, &routed, fresh)? {
                            Some(store) => return Ok(store),
                            None => continue,
                        }
                    };
                    let store = self.database(*named);
                    let tip = store.range_tip(partition).map_err(|failed| {
                        crate::postgres::whereabouts_unread(partition, *named, &failed)
                    })?;
                    let lost = tip.is_none() && routed.begun.contains(partition);
                    if !lost && !tip.is_some_and(|tip| tip.let_go) {
                        return Ok(store);
                    }
                    if fresh && lost {
                        return Err(no_row_of(partition, *named));
                    }
                    if fresh {
                        return Err(StoreError::Unavailable(format!(
                            "range {partition} is let go in database {named}, where the ownership \
                             record names it: a move of it is under way: ask again"
                        )));
                    }
                }
            }
        }
        Ok(self.database(self.of(partition)?))
    }

    /// The store `partition` is read in where `routed`, its dataset's items
    /// by the record, does not name it, never by asking every database (DL
    /// 2026-12-25 00:19, 2): a dataset the record holds nothing of, its
    /// owner's home, which answers it empty, as any read of it; one split,
    /// the first database that holds all of its rows
    /// ([`holds_every_part`]) of those the record names for its ranges, one
    /// or several, its owner's home asked last: one named alone may have
    /// lost the split (DL 2026-12-25 02:12, 6); and a range of
    /// an item the record does not hold as split yet, the map `fresh`, that
    /// item's. None where the map is not fresh and does not find it; refused
    /// where it is.
    fn unnamed(
        &self,
        partition: &str,
        routed: &Routed,
        fresh: bool,
    ) -> Result<Option<&Arc<PostgresStore>>> {
        let (of, lo, hi) = crate::range::parse(partition);
        let mut databases = std::collections::BTreeSet::new();
        let mut split = false;
        for (item, (named, _)) in &routed.items {
            let (_, from, to) = crate::range::parse(item);
            let part = lo <= from && to <= hi;
            split |= part;
            if part || (fresh && from <= lo && hi <= to) {
                databases.insert(*named);
            }
        }
        if routed.items.is_empty() {
            databases.extend(routed.followed.get(of).into_iter().flatten());
        }
        if fresh && databases.is_empty() {
            return Err(StoreError::Unavailable(format!(
                "range {partition} is in no item the ownership record holds of {of}: ask again"
            )));
        }
        if !split {
            return Ok(databases.first().map(|d| self.database(*d)));
        }
        // Split: a move of one of its ranges copied `partition`'s closed row
        // with that range's rows of it alone. Whole where every part of it
        // was, and where none of these is, at its owner's home.
        let owner = self.groups.owner_by(partition, of);
        let home = meridian_changes::databases::of_group(owner, self.count());
        let elsewhere = (!databases.contains(&home)).then_some(home);
        for d in databases.into_iter().chain(elsewhere) {
            let rows = self
                .database(d)
                .standing_of(of, false)
                .map_err(|failed| crate::postgres::whereabouts_unread(partition, d, &failed))?;
            if holds_every_part(&rows, partition) {
                return Ok(Some(self.database(d)));
            }
        }
        if !fresh {
            return Ok(None);
        }
        Err(StoreError::Unavailable(format!(
            "range {partition} was split, and no database the ownership record names for its \
             ranges, nor its writer group's own, holds all of its rows: ask again"
        )))
    }

    /// Each database's counts, a dataset's summed across them (step 3d):
    /// each database counts what is read there, so nothing twice. Where the
    /// ownership record is wired, each item is counted in the database it
    /// names, open there under the token the map holds it at, or the sum is
    /// refused by name, made once more first with the map followed: held to
    /// what a read is ([`Answered::stands`]; M2 section 5 rule 4; DL
    /// 2026-12-25 02:12, 1). A range that moves between two databases'
    /// answers is in neither's count, and its let-go row says so.
    pub(super) fn summed<V: Default>(
        &self,
        each: impl Fn(&PostgresStore) -> Result<BTreeMap<String, V>>,
        add: impl Fn(&mut V, V),
    ) -> Result<BTreeMap<String, V>> {
        let sum = |answered: &Answered| {
            let mut out: BTreeMap<String, V> = BTreeMap::new();
            for d in 0..self.count() {
                for (dataset, counted) in self.asked(d, answered, &each)? {
                    add(out.entry(dataset).or_default(), counted);
                }
                // A test moves a range here, between two databases' answers.
                if cfg!(debug_assertions) {
                    meridian_changes::moves::points::reached("lake.sum.database", &d.to_string())
                        .map_err(StoreError::Unavailable)?;
                }
            }
            Ok(out)
        };
        let record = (self.stores.len() > 1).then(|| self.own().record_open());
        let Some(open) = record.flatten() else {
            return sum(&Answered::default());
        };
        let mut fresh = false;
        loop {
            let routed = self.every_item(&open, fresh)?;
            let answered = Answered::default();
            let out = sum(&answered)?;
            match answered.stands(&routed) {
                Ok(()) => return Ok(out),
                Err(_) if !fresh => fresh = true,
                Err(crossed) => return Err(answered.raised_past(&routed).unwrap_or(crossed)),
            }
        }
    }

    /// Each partition's head over every database: its owner's, never that of
    /// a row a move let go past it, by the rule a reader's start and the
    /// book go by ([`Head::over`]).
    pub(super) fn heads_over(&self) -> Result<BTreeMap<String, u64>> {
        let mut held = Vec::new();
        for (d, store) in (0..).zip(&self.stores) {
            held.push((d, store.heads_to_merge()?));
        }
        let named = self.own().named_in_record().unwrap_or_default();
        let heads = Head::over(held, |item| named.get(item).copied().flatten());
        Ok(heads
            .into_iter()
            .map(|(of, at)| (of, at.sequence))
            .collect())
    }

    /// The heads of `datasets`' partitions, asked of the databases the
    /// ownership record names for their items and of no other: an item's
    /// from the one it names, and a partition's the record names nowhere,
    /// one split, its owner's among them ([`Head::over`]). So one silent
    /// holds only what is asked of the datasets it keeps (M2 6.2). A range
    /// not open there as it was routed has moved, or was taken over: the map
    /// is followed once and the heads asked again. One not open after that
    /// stands as it was read, a sequence its database did commit; one whose
    /// row its database lost is refused ([`Answered::none_lost`]). The
    /// control partition's, where it is kept.
    ///
    /// With no record wired, every database's: nothing names one.
    pub(super) fn heads_where_named(&self, datasets: &[String]) -> Result<BTreeMap<String, u64>> {
        self.heads_named_in(None, datasets)
    }

    /// [`Self::heads_where_named`], the first look by the map `held` where
    /// the caller has one: the record is not asked again for a dataset that
    /// map lacks.
    fn heads_named_in(
        &self,
        held: Option<&owners::Items>,
        datasets: &[String],
    ) -> Result<BTreeMap<String, u64>> {
        if self.stores.len() == 1 {
            return self.own().heads_of(datasets);
        }
        let control = |dataset: &&String| *dataset == meridian_changes::CONTROL;
        let Some(open) = self.own().record_open() else {
            let mut heads = self.heads()?;
            heads.retain(|partition, _| crate::range::is_of_any(partition, datasets));
            return Ok(heads);
        };
        let mut heads = BTreeMap::new();
        if let Some(control) = datasets.iter().find(control) {
            let kept = self.database(self.of(control)?);
            heads.extend(kept.heads_of(std::slice::from_ref(control))?);
        }
        let named: Vec<String> = datasets.iter().filter(|d| !control(d)).cloned().collect();
        if named.is_empty() {
            return Ok(heads);
        }
        for fresh in [false, true] {
            // The second pass's alone: what a stale map's database said is
            // not where the item is (DL 2026-12-25 03:56, 3).
            let mut read = Vec::new();
            let routed = match held.filter(|_| !fresh) {
                Some(held) => self.routed_in(held, &named)?,
                None => self.routed_by_record(&open, &named, fresh)?,
            };
            let mut databases: BTreeMap<u32, Vec<String>> = BTreeMap::new();
            for (dataset, among) in &routed.followed {
                for d in among {
                    databases.entry(*d).or_default().push(dataset.clone());
                }
            }
            let answered = Answered::default();
            for (d, of) in databases {
                let rows = self.asked(d, &answered, |store| store.standing_among(&of, false))?;
                let elsewhere = |row: &&Standing| {
                    let item = routed.items.get(&row.partition);
                    item.is_some_and(|(named, _)| *named != d)
                };
                let here = rows.iter().filter(|row| !elsewhere(row));
                let here = here.map(|row| (row.partition.clone(), row.head_to_merge()));
                read.push((d, here.collect::<Vec<_>>()));
                answered.0.borrow_mut().extend(rows);
            }
            if fresh {
                answered.none_lost(&routed)?;
            }
            if fresh || answered.stands(&routed).is_ok() {
                let read = Head::over(read, |_| None).into_iter();
                heads.extend(read.map(|(of, at)| (of, at.sequence)));
                break;
            }
        }
        Ok(heads)
    }

    /// The record's map as a read of `datasets` goes by it: as held, or
    /// followed to the record's last change where it was never read, where
    /// `fresh`, or where any of `datasets` has no item in it (a miss: placed
    /// since the map was read, or never), all those together in one look. A
    /// record that does not answer refuses, naming the control database
    /// (T12); the map held is kept.
    pub(super) fn map_of(
        &self,
        open: &Arc<crate::partition_moves::OpenRecord>,
        datasets: &[String],
        fresh: bool,
    ) -> Result<Arc<owners::Items>> {
        let has = |held: &Arc<owners::Items>| !fresh && datasets.iter().all(|of| held.holds(of));
        match self.owners.held().filter(has) {
            Some(held) => Ok(held),
            None => self.owners.follow(open),
        }
    }

    /// [`Self::heads_where_named`] of the datasets the record names in the
    /// same databases, together: one database silent, or the datasets the
    /// map lacks while the record is, leave out what is asked of them alone.
    /// Each is waited for once, and the record looked at once at most,
    /// however many datasets the map lacks.
    pub(super) fn heads_by_database(
        &self,
        datasets: &[String],
    ) -> (BTreeMap<String, u64>, BTreeMap<String, String>) {
        let (mut heads, mut unread) = (BTreeMap::new(), BTreeMap::new());
        let mut together: BTreeMap<Vec<u32>, Vec<String>> = BTreeMap::new();
        let control = |dataset: &String| dataset == meridian_changes::CONTROL;
        let open = self.own().record_open().filter(|_| self.stores.len() > 1);
        let mut silent: Option<String> = None;
        let map = open.map(|open| {
            let named: Vec<String> = datasets.iter().filter(|d| !control(d)).cloned().collect();
            self.map_of(&open, &named, false).unwrap_or_else(|failed| {
                silent = Some(failed.to_string());
                self.owners.held().unwrap_or_default()
            })
        });
        for dataset in datasets {
            let among = match (&map, &silent) {
                (None, _) => Ok(Vec::new()),
                (Some(_), _) if control(dataset) => Ok(Vec::new()),
                (Some(map), Some(silent)) if !map.holds(dataset) => Err(silent.clone()),
                (Some(map), _) => self
                    .routed_in(map, std::slice::from_ref(dataset))
                    .map(|routed| routed.followed.into_values().flatten().collect())
                    .map_err(|failed| failed.to_string()),
            };
            match among {
                Ok(among) => together.entry(among).or_default().push(dataset.clone()),
                Err(failed) => {
                    unread.insert(dataset.clone(), failed);
                }
            }
        }
        for of in together.into_values() {
            match self.heads_named_in(map.as_deref(), &of) {
                Ok(held) => heads.extend(held),
                Err(failed) => {
                    let failed = failed.to_string();
                    unread.extend(of.into_iter().map(|dataset| (dataset, failed.clone())));
                }
            }
        }
        (heads, unread)
    }

    /// For [`Store::standing_ranges`]: asked of the databases a read of
    /// `dataset` is routed to and no other, so a silent one holds up only
    /// what is in it (M2 6.2). A range a move let go here is named here
    /// only where none of them has it open.
    pub(super) fn ranges_standing(&self, dataset: &str) -> Result<Vec<(String, usize)>> {
        let databases = match self.own().record_open().filter(|_| self.stores.len() > 1) {
            Some(open) => {
                let datasets = [dataset.to_string()];
                let routed = self.routed_by_record(&open, &datasets, false)?;
                routed.followed.into_values().flatten().collect()
            }
            None => self.follow_owners(dataset)?,
        };
        let (mut open, mut let_go) = (Vec::new(), Vec::new());
        for database in databases {
            for (range, is_open) in self.database(database).standing_here(dataset)? {
                let to = if is_open { &mut open } else { &mut let_go };
                to.push((range, database as usize));
            }
        }
        let_go.retain(|(range, _)| open.iter().all(|(named, _)| named != range));
        open.extend(let_go);
        Ok(open)
    }

    /// Every item the record holds, at its database and its token: by the
    /// map held, followed first where `fresh` or never read. One in a
    /// database this member does not reach, or in none, refuses the sum by
    /// name, as it does a read of it ([`Self::route`]).
    fn every_item(
        &self,
        open: &Arc<crate::partition_moves::OpenRecord>,
        fresh: bool,
    ) -> Result<Routed> {
        let items = match self.owners.held().filter(|_| !fresh) {
            Some(held) => held,
            None => self.owners.follow(open)?,
        };
        let mut routed = Routed::default();
        for (item, held) in items.iter() {
            self.route(&mut routed, item.clone(), held)?;
        }
        Ok(routed)
    }

    /// The first and last business date `dataset`'s kept rows name, over
    /// every database a range of it is in.
    pub(super) fn dated_over(&self, dataset: &str) -> Result<Option<(String, String)>> {
        self.standing_one(dataset, true, |databases, answered| {
            let mut out: Option<(String, String)> = None;
            for d in databases {
                let dated = self.asked(*d, answered, |store| store.dated_range(dataset))?;
                out = match (out, dated) {
                    (Some(a), Some(b)) => Some((a.0.min(b.0), a.1.max(b.1))),
                    (held, more) => held.or(more),
                };
            }
            Ok(out)
        })
    }

    /// The rows at `places`, in the order they were named: each dataset's
    /// from the database it is read in, and those not there -- written
    /// where a range of it moved -- from the others. A row's place names
    /// its dataset and not its range, and never changes.
    pub(super) fn rows_over(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        let mut held: BTreeMap<&str, u32> = BTreeMap::new();
        for (dataset, _, _) in places {
            if !held.contains_key(dataset.as_str()) {
                held.insert(dataset, self.holding(dataset)?.database_number());
            }
        }
        let mut found: BTreeMap<(String, u64, u32), Observation> = BTreeMap::new();
        for first in [true, false] {
            for d in 0..self.count() {
                let asked: Vec<_> = places
                    .iter()
                    .filter(|place| (held[place.0.as_str()] == d) == first)
                    .filter(|place| !found.contains_key(*place))
                    .cloned()
                    .collect();
                if asked.is_empty() {
                    continue;
                }
                for row in self.database(d).rows_at(data_type, &asked, as_of_ns)? {
                    let key = crate::range::key_hash(&row.meta().row_key);
                    let place = (row.dataset().to_string(), row.meta().sequence, key);
                    found.insert(place, row);
                }
            }
        }
        Ok(places
            .iter()
            .filter_map(|place| found.get(place).cloned())
            .collect())
    }
}
