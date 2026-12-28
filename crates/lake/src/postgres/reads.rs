//! A read of rows, cut where its datasets' months pass its member's share of
//! the lock table (v32; [`crate::gate`]): in runs of whole datasets, one
//! after the other, each a transaction of its own that is counted alone and
//! lets go of its locks before the next is begun. One that fits the share
//! stays one transaction.
//!
//! What a read in runs keeps: its rows' order, the runs being cut in the
//! database's own order of the names; the heads it says it answers from,
//! every dataset's read before its first run; its one cut-off, so a row
//! stamped past it is in no run. Given none it has none, and those heads are
//! its only bound: a row recorded between two runs may be in the later, past
//! the heads the read says, and is never left out below them. A run is
//! refused as the whole read is: once a row was handed on, always for the
//! read to be asked again. Its waits are counted with its request's others
//! ([`room::Waits`]).

use std::cell::Cell;

use super::*;
use crate::gate::Place;
use crate::leaves::Month;

/// The heads a whole read answers from, where a transaction of it is a run.
pub(super) type Before<'a> = Option<&'a BTreeMap<String, u64>>;

/// One transaction of a read of `datasets`: its heads from its own snapshot,
/// where its thread asked (stage C), or no run short of those of `before`.
pub(super) fn begun<'a>(
    conn: &'a mut Connection,
    datasets: &[String],
    before: Before<'_>,
) -> Result<Transaction<'a>> {
    let mut tx = read_only(conn)?;
    match before {
        None => note_snapshot(&mut tx, datasets)?,
        Some(before) => reaches(&mut tx, datasets, before)?,
    }
    Ok(tx)
}

impl PostgresStore {
    /// [`Store::read_each`], in as many transactions as the member's share
    /// asks for.
    pub(super) fn read_in_runs(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        let mut window = room::EVERY_MONTH_KEPT;
        if let When::Range { from_ns, until_ns } = &query.when {
            if *until_ns != 0 {
                window = Month::in_window(*from_ns, *until_ns);
            }
            // Its window names its months, and they are few.
            if self.reads_few(&query.datasets, window) {
                let waits = room::Waits::of_this_request();
                let conn = self.conn_by(waits.begin(self.given_up_at())?)?;
                waits.none_for_room();
                let at = (Place::uncounted(), conn);
                return self.read_run(query, None, at, each);
            }
        }
        let handed = Cell::new(false);
        let mut run = query.clone();
        self.in_runs(&query.datasets, window, &handed, |datasets, before, at| {
            run.datasets = datasets.to_vec();
            self.read_run(&run, before, at, &mut |row| {
                handed.set(true);
                each(row)
            })
        })
    }

    /// `read` of `datasets`, whole or a run at a time, in as many
    /// transactions as the member's share asks for, counted at `window`
    /// months of each range: each is given the
    /// datasets it reads, the heads the whole read answers from where it is
    /// a run of one ([`begun`]), and its place and session. `handed`:
    /// whether a row of it was handed on by then, never where its caller
    /// has none until it is whole.
    pub(super) fn in_runs(
        &self,
        datasets: &[String],
        window: u64,
        handed: &Cell<bool>,
        mut read: impl FnMut(&[String], Before<'_>, (Place, Connection)) -> Result<()>,
    ) -> Result<()> {
        let waits = room::Waits::of_this_request();
        let end = waits.begin(self.given_up_at())?;
        let Some(runs) = self.runs_to_read(datasets, window, end)? else {
            let at = self.conn_to_read_run(datasets, window, end, false)?;
            return read(datasets, None, at);
        };
        let heads = self.heads_before(datasets, waits.end(end)?)?;
        for run in runs {
            let end = waits.end(self.given_up_at())?;
            let at = self.conn_to_read_run(&run, window, end, handed.get())?;
            read(&run, Some(&heads), at)?;
        }
        Ok(())
    }

    /// The heads of `datasets` before the first run of a read, where its
    /// thread asked for them: none elsewhere.
    fn heads_before(
        &self,
        datasets: &[String],
        end: meridian_clock::Deadline,
    ) -> Result<BTreeMap<String, u64>> {
        if !stamping() {
            return Ok(BTreeMap::new());
        }
        let mut conn = self.conn_by(end)?;
        let mut tx = read_only(&mut conn)?;
        let heads = heads_of(&mut tx, datasets)?;
        tx.commit().map_err(unavailable)?;
        note_heads(&heads);
        Ok(heads)
    }

    /// `query` in one transaction on the session of `at`. `before`: the heads
    /// its whole read answers from, where it is a run of one.
    fn read_run(
        &self,
        query: &Query,
        before: Before<'_>,
        (mut place, mut conn): (Place, Connection),
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        let mut tx = begun(&mut conn, &query.datasets, before)?;
        if let When::After(watermark) = &query.when {
            // The rows each partition named recorded after its sequence
            // there, by the partition's own key (contract v19, the plan's Q33).
            // A range named reads on into every range split from it since,
            // each numbering past the sequence named (step 3d; section 6.1),
            // where the watermark does not name that range itself.
            let every = self.served_partitions(&mut tx, &query.datasets, &mut place)?;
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
            // for every one, by the time each was recorded. The partitions
            // are named beside the join too: by the join alone every month
            // the lake keeps was locked ([`crate::leaves`]).
            let chosen = if query.published_as_of_ns != 0 {
                "SELECT body FROM lake_row
                   JOIN unnest($1::text[], $2::bigint[], $6::text[]) AS asked(partition, after, dataset)
                     ON lake_row.dataset = asked.dataset AND lake_row.sequence > asked.after
                    AND coalesce(lake_row.partition, lake_row.dataset) = asked.partition
                  WHERE (lake_row.partition = ANY($1) OR lake_row.partition IS NULL)
                    AND subjects && $3 AND data_type = $4 AND recorded_at_ns <= $5
                  ORDER BY lake_row.dataset, row_key, version"
            } else if crate::store::every_version(query) {
                "SELECT body FROM lake_row
                   JOIN unnest($1::text[], $2::bigint[], $6::text[]) AS asked(partition, after, dataset)
                     ON lake_row.dataset = asked.dataset AND lake_row.sequence > asked.after
                    AND coalesce(lake_row.partition, lake_row.dataset) = asked.partition
                  WHERE (lake_row.partition = ANY($1) OR lake_row.partition IS NULL)
                    AND subjects && $3 AND data_type = $4 AND recorded_at_ns <= $5
                  ORDER BY lake_row.dataset, sequence"
            } else {
                "SELECT body FROM (
                     SELECT DISTINCT ON (lake_row.dataset, row_key) body,
                            lake_row.dataset AS in_dataset, sequence AS at_sequence
                       FROM lake_row
                       JOIN unnest($1::text[], $2::bigint[], $6::text[]) AS asked(partition, after, dataset)
                         ON lake_row.dataset = asked.dataset AND lake_row.sequence > asked.after
                        AND coalesce(lake_row.partition, lake_row.dataset) = asked.partition
                      WHERE (lake_row.partition = ANY($1) OR lake_row.partition IS NULL)
                        AND subjects && $3 AND data_type = $4 AND recorded_at_ns <= $5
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
        let partitions = self.served_partitions(&mut tx, &query.datasets, &mut place)?;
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
}

/// Refused where `tx`, a run's over `datasets`, reads any of them short of
/// the heads read `before` the first run: another replica answers it, and
/// the read's rows would lack some its watermark says it held.
fn reaches(
    tx: &mut Transaction<'_>,
    datasets: &[String],
    before: &BTreeMap<String, u64>,
) -> Result<()> {
    if before.is_empty() {
        return Ok(());
    }
    let heads = heads_of(tx, datasets)?;
    let mut its = before
        .iter()
        .filter(|(partition, _)| crate::range::is_of_any(partition, datasets));
    match its.find(|(partition, head)| heads.get(*partition).is_none_or(|now| now < *head)) {
        None => Ok(()),
        Some((partition, head)) => Err(StoreError::Unavailable(format!(
            "partition {partition} is read short of {head}, which the first part of this read was \
             answered at; ask again"
        ))),
    }
}
