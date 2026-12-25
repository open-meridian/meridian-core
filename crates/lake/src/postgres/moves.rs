//! A lake range moved to another writer group, as its database holds it
//! (step 3d; spec/a-deployment-scales-out-and-fails-over-by-configuration
//! section 6.8; `writer_group` ruled 2026-11-14): each range's tip, its
//! switch under its row's lock, and each member's view of the ranges'
//! groups. The warm, the gate and the records are [`crate::moves`]'.

use super::*;
use meridian_changes::as_read::AsRead;

mod held;
mod latest;
mod named;
mod opened;
mod reopen;
mod strays;
mod switching;
mod take_back;

pub use switching::Switching;
pub(super) use take_back::least_point;
use take_back::{stream_position, take_back, TakeBack};

/// Where a range stands in one database, as a move reads it: its head, the
/// last row of its own this database holds (its sequence, digest and
/// recording time), the group its row names and its epoch.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RangeTip {
    pub head: u64,
    pub epoch: u64,
    pub writer_group: Option<u32>,
    pub closed: bool,
    /// Let go by a move (M2 3.3): nothing commits under it.
    pub let_go: bool,
    pub held: u64,
    pub held_digest: Vec<u8>,
    pub held_at_ns: i64,
}

/// A range's row as one of the lake's databases holds it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Head {
    pub let_go: bool,
    pub sequence: u64,
    pub token: meridian_changes::token::Token,
    pub writer_group: Option<u32>,
}

impl Head {
    /// `row`, its columns from `first` on `state, head, generation, epoch,
    /// writer_group`.
    pub(super) fn of(row: &postgres::Row, first: usize) -> Self {
        Self {
            let_go: row.get::<_, &str>(first) == meridian_changes::moves::LET_GO,
            sequence: row.get::<_, i64>(first + 1).max(0) as u64,
            token: meridian_changes::captured::stored(row.get(first + 2), row.get(first + 3)),
            writer_group: row
                .get::<_, Option<i32>>(first + 4)
                .map(|group| group as u32),
        }
    }
}

/// How long a range's switch between databases took, part by part (step
/// 3d; section 6.8): what its hold is made of, said in the member's log
/// and asserted by the crate's tests.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SwitchTimes {
    /// Before the hold: what was warmed compared on both sides.
    pub before: std::time::Duration,
    /// Waiting for the range's row: the source's batch in flight.
    pub waited: std::time::Duration,
    /// Under the row: the rest of the range's rows copied.
    pub tail: std::time::Duration,
    /// Under the row: both sides' digests taken again to the close.
    pub digest: std::time::Duration,
    /// Under the row: the target pointed or opened, and the source let go.
    pub let_go: std::time::Duration,
    /// From the row taken to the switch's answer: the hold.
    pub held: std::time::Duration,
}

/// How a range's switch ended (section 6.8).
#[derive(Debug, Clone, PartialEq)]
pub enum Switched {
    /// The target owns the range from `closing` on, under `epoch`.
    Moved { closing: u64, epoch: u64 },
    /// The target's digest at the source's close differs: the source owns.
    DigestDiffers {
        closing: u64,
        source: Vec<u8>,
        target: Vec<u8>,
        at_ns: i64,
    },
    /// The source, held, holds the range through a sequence short of its
    /// last move's close: nothing let go, the source as it was.
    Short { holds: u64 },
    /// The switch did not finish within its bound: the source owns.
    TimedOut,
    /// The source let go at `closing`, its row naming the target, and the
    /// target's row is not opened yet: moved, its open owed to the control
    /// group's sweep (the review's C3), under `epoch` as read before.
    LetGo { closing: u64, epoch: u64 },
}

/// A range's row in one database, as a read of its dataset finds it: the
/// database, its head, whether it is written (not a move's pointer), the
/// group it names, whether a split closed it, and whether a read there
/// answers the range.
///
/// - In a look before the read's rows ([`PostgresStore::standing_of`]),
///   `served` is by the row alone: written here, or a move's pointer to a
///   group whose home this is (its target, not opened yet). No other
///   database is asked.
/// - In the read's own rows ([`super::standing_during`]), it is what the
///   read answered.
/// - Its `token`, the head's (generation, epoch) in the same snapshot: what
///   a read routed by the ownership record holds it to (M2 section 5 rules
///   3 and 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Standing {
    pub database: u32,
    pub partition: String,
    pub head: u64,
    pub written: bool,
    pub group: Option<u32>,
    pub closed: bool,
    pub served: bool,
    pub token: meridian_changes::token::Token,
}

/// How long a read waits for a connection to ask a database a move's
/// pointer sent it to ([`PostgresStore::standing_of`]): a constant,
/// short beside the pool's own 30 s, so a database out of reach holds no
/// read that long (the review of 2026-11-23, finding 4).
const STANDING_CHECKOUT: std::time::Duration = std::time::Duration::from_secs(1);

fn range_tip_of(client: &mut impl GenericClient, partition: &str) -> Result<Option<RangeTip>> {
    let Some(row) = client
        .query_opt(
            "SELECT head, epoch, writer_group, closed_at, state FROM lake_partition WHERE dataset = $1",
            &[&partition],
        )
        .map_err(unavailable)?
    else {
        return Ok(None);
    };
    let (held, held_digest, held_at_ns) = held_of(client, partition)?;
    Ok(Some(RangeTip {
        head: row.get::<_, i64>(0).max(0) as u64,
        epoch: row.get::<_, i64>(1) as u64,
        writer_group: row.get::<_, Option<i32>>(2).map(|group| group as u32),
        closed: row.get::<_, Option<i64>>(3).is_some(),
        let_go: row.get::<_, &str>(4) == meridian_changes::moves::LET_GO,
        held,
        held_digest,
        held_at_ns,
    }))
}

/// The last row of `partition`'s own this database holds: its sequence,
/// digest and recording time; zeros where it holds none. Led by the range,
/// then its dataset and sequence, which each month's `_seq` index answers.
fn held_of(client: &mut impl GenericClient, partition: &str) -> Result<(u64, Vec<u8>, i64)> {
    let held = client
        .query_opt(
            "SELECT sequence, digest, recorded_at_ns FROM lake_row
              WHERE partition = $1 AND dataset = $2
              ORDER BY sequence DESC LIMIT 1",
            &[&partition, &crate::range::dataset_of(partition)],
        )
        .map_err(unavailable)?;
    Ok(held.map_or((0, Vec::new(), 0), |row| {
        (
            row.get::<_, i64>(0).max(0) as u64,
            row.get::<_, Option<Vec<u8>>>(1).unwrap_or_default(),
            row.get(2),
        )
    }))
}

/// A row's anchor in SQL: its own, else -- a row kept before 3d -- the
/// first two bytes of SHA-256 over its first subject, as `range::hash`.
const ANCHOR_SQL: &str =
    "coalesce(anchor, ('x' || left(encode(sha256(convert_to(subject, 'UTF8')), 'hex'), 4))::bit(16)::int)";

/// The epoch writer group `group` commits under in this database: the
/// control partition's for group 0, its `lake_writer_group` row's past it
/// (kept while it owns nothing, so a range moved back carries the epoch its
/// writer holds). A group with no row yet -- its writer has not taken over
/// here -- has none, and a move never makes one: an epoch no takeover
/// recorded (the book's CI 43820357549, reconfigure). Its move waits at
/// the gate until its writer has taken over ([`PostgresStore::group_ready`]).
fn group_epoch(client: &mut impl GenericClient, group: u32) -> Result<u64> {
    own_epoch(client, group)?.ok_or_else(|| {
        StoreError::Unavailable(format!(
            "writer group {group} has no epoch in this database yet: its writer has not taken over, \
             so nothing is moved to it"
        ))
    })
}

/// Writer group `group`'s own token in this database as its row stores it,
/// generation then epoch, both parts from one read of one row (M2 2.3: "a
/// member never combines parts it cached at different times"): what a range
/// opened under the group is made at (R1).
fn group_token(client: &mut impl GenericClient, group: u32) -> Result<(i32, i64)> {
    let found = if group == 0 {
        client.query_opt(
            "SELECT generation, epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
    } else {
        client.query_opt(
            "SELECT generation, epoch FROM lake_writer_group WHERE writer_group = $1",
            &[&(group as i32)],
        )
    }
    .map_err(unavailable)?;
    found.map(|row| (row.get(0), row.get(1))).ok_or_else(|| {
        StoreError::Unavailable(format!(
            "writer group {group} has no epoch in this database yet: its writer has not taken over, \
             so nothing is moved to it"
        ))
    })
}

impl PostgresStore {
    /// The token writer group `group` last raised to in this database, as
    /// its own row here keeps it, where [`look::own_row`] says that row is:
    /// the control head for group 0 in database 0 and at one group, its
    /// `lake_writer_group` row otherwise, since the control head of a
    /// database past the first is raised by the group that leads it. Its
    /// raise writes that row in one transaction with every range it raises,
    /// under their locks. None where the group has no row here.
    pub(crate) fn raised_to(&self, group: u32) -> Result<Option<meridian_changes::token::Token>> {
        let its = meridian_changes::groups::Groups::new(group, self.groups.count())
            .map_err(StoreError::Unavailable)?;
        let (_, own) =
            look::group_row(&mut *self.conn()?, its, self.database).map_err(unavailable)?;
        Ok(own.map(|row| row.token))
    }
}

/// Writer group `group`'s own epoch in this database: the control
/// partition's for group 0, its `lake_writer_group` row's past it; none
/// where it has no row yet.
fn own_epoch(client: &mut impl GenericClient, group: u32) -> Result<Option<u64>> {
    let found = if group == 0 {
        client.query_opt(
            "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
    } else {
        client.query_opt(
            "SELECT epoch FROM lake_writer_group WHERE writer_group = $1",
            &[&(group as i32)],
        )
    }
    .map_err(unavailable)?;
    Ok(found.map(|row| row.get::<_, i64>(0) as u64))
}

impl PostgresStore {
    /// Whether writer group `group` has an epoch of its own in this
    /// database (step 3d): its writer has taken over here, so a range moved
    /// to it is written under an epoch a takeover recorded. Group 0's is
    /// the control partition's, always there.
    pub fn group_ready(&self, group: u32) -> Result<bool> {
        self.listed(|conn| Ok(own_epoch(&mut **conn, group)?.is_some()))
    }

    /// `partition` (a dataset's full range or one split from it) as this
    /// database holds it; none where it has no row.
    pub fn range_tip(&self, partition: &str) -> Result<Option<RangeTip>> {
        self.listed(|conn| range_tip_of(&mut **conn, partition))
    }

    /// The last row of `partition`'s own this database holds: its sequence
    /// and recording time (a move's target, warming).
    pub fn range_tip_held(&self, partition: &str) -> Result<(u64, i64)> {
        let (held, _, at_ns) = held_of(&mut *self.conn()?, partition)?;
        Ok((held, at_ns))
    }

    /// Every range this database holds, open and closed, with the group
    /// its row names: what a move checks a request against, and what a
    /// changed count moves.
    pub fn ranges(&self) -> Result<Vec<(String, bool, Option<u32>)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, closed_at IS NOT NULL, writer_group FROM lake_partition
                  ORDER BY dataset",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                (
                    row.get(0),
                    row.get(1),
                    row.get::<_, Option<i32>>(2).map(|group| group as u32),
                )
            })
            .collect())
    }

    /// Every range's `writer_group` this database names, read into the
    /// member's view (step 3d; ruled 2026-11-14): at start, on the sweep,
    /// and where a write found its view stale. Says how many were named.
    pub fn read_owners(&self) -> Result<usize> {
        if !self.groups.several() {
            return Ok(0);
        }
        let rows = self
            .conn()?
            .query(
                "SELECT dataset, writer_group FROM lake_partition WHERE writer_group IS NOT NULL",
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

    /// `dataset`'s rows here, its own and each range's: its head, and
    /// whether it is written (not let go by a move).
    pub fn rows_of(&self, dataset: &str) -> Result<Vec<(String, u64, bool)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, head, state = 'open' FROM lake_partition
                  WHERE dataset = $1 OR starts_with(dataset, $1 || '/')",
                &[&dataset],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get::<_, i64>(1).max(0) as u64, row.get(2)))
            .collect())
    }

    /// `dataset`'s rows here as a read of it finds them
    /// ([`crate::spread::Spread`]), its own and each range's. On a
    /// connection waited for [`STANDING_CHECKOUT`] at most where `bounded`:
    /// a database only a move's pointer sent the read to holds it no
    /// longer. It commits nothing, so follows no timeline first.
    ///
    /// INTERIM(v32): read before every read of a dataset over several databases where no ownership record is wired, a member's view of the writer groups read on a timer; gone when every member is wired the record (DL 2026-12-20, CTO batch 2026-12-20b, P1)
    pub fn standing_of(&self, dataset: &str, bounded: bool) -> Result<Vec<Standing>> {
        self.standing_among(&[dataset.to_string()], bounded)
    }

    /// [`Self::standing_of`] each of `datasets`, in one look.
    pub(crate) fn standing_among(
        &self,
        datasets: &[String],
        bounded: bool,
    ) -> Result<Vec<Standing>> {
        let mut conn = if bounded {
            self.pool
                .get_timeout(STANDING_CHECKOUT)
                .map_err(unavailable)?
        } else {
            self.pool.get().map_err(unavailable)?
        };
        Ok(conn
            .query(
                "SELECT dataset, head, state = 'open', writer_group, closed_at IS NOT NULL,
                        generation, epoch
                   FROM lake_partition
                  WHERE dataset = ANY($1)
                     OR EXISTS (SELECT 1 FROM unnest($1::text[]) AS asked (name)
                                 WHERE starts_with(dataset, name || '/'))",
                &[&datasets],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| self.standing_from(row))
            .filter(|row| crate::range::is_of_any(&row.partition, datasets))
            .collect())
    }

    /// A row of `lake_partition` read as `dataset, head, state = 'open',
    /// writer_group, closed_at IS NOT NULL, generation, epoch`, with whether
    /// it is answered here by the row alone ([`Standing`]).
    pub(super) fn standing_from(&self, row: &postgres::Row) -> Standing {
        let partition: String = row.get(0);
        let written: bool = row.get(2);
        let group: Option<i32> = row.get(3);
        let home = meridian_changes::databases::of_group(
            self.group_named(&partition, group),
            self.databases,
        );
        Standing {
            database: self.database,
            head: row.get::<_, i64>(1).max(0) as u64,
            written,
            group: group.map(|group| group as u32),
            closed: row.get(4),
            served: written || home == self.database,
            partition,
            token: meridian_changes::token::Token {
                generation: u32::try_from(row.get::<_, i32>(5)).unwrap_or_default(),
                epoch: u64::try_from(row.get::<_, i64>(6)).unwrap_or_default(),
            },
        }
    }

    /// Whether a range's row here is a move's pointer naming writer group
    /// `group`: beside it, a switch between databases may keep, under the
    /// group's key, the place it takes the range's rows from (the review of
    /// item 191's finding 4).
    pub fn points_to(&self, group: u32) -> Result<bool> {
        Ok(self
            .conn()?
            .query_opt(
                "SELECT 1 FROM lake_partition WHERE writer_group = $1 AND state = 'let-go' LIMIT 1",
                &[&(group as i32)],
            )
            .map_err(unavailable)?
            .is_some())
    }

    /// Every range's row here: its group as named, its head, and whether
    /// it is written (not let go by a move).
    #[allow(clippy::type_complexity)]
    pub fn owner_rows(&self) -> Result<Vec<(String, Option<u32>, u64, bool)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT dataset, writer_group, head, state = 'open' FROM lake_partition",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                (
                    row.get(0),
                    row.get::<_, Option<i32>>(1).map(|group| group as u32),
                    row.get::<_, i64>(2).max(0) as u64,
                    row.get(3),
                )
            })
            .collect())
    }

    /// A move's switch of range `partition`, held by this database, to
    /// writer group `target` in `to`'s (step 3d; section 6.8, step 4), its
    /// target warmed up to `warmed`: under the range's row, so the source's
    /// batch in flight finishes first and the next leaves the range's parts
    /// to wait (the hold) while its sibling ranges' commit; the source's
    /// close at its head N; the digests at N taken again on each side and
    /// compared (the review's C9). Within one database, the row named the
    /// target's at its group's epoch. Across two, never two owners (C3): the
    /// target's row first let go naming the target (its state `let-go`,
    /// under which nothing commits), then the source lets go -- its row let
    /// go naming the target -- and is committed; only then is the target's row opened at N under
    /// its group's epoch, its write-ahead position taken back to the
    /// source's in the same transaction (C4). A failure between leaves the
    /// source's pointer, the durable intent the control group's sweep
    /// finishes from ([`Switched::LetGo`]). A move to the same group's own
    /// database opens the target first and makes the source a pointer
    /// after. Within `bound` of its start until the source lets go, else
    /// nothing changes. `differ` makes the digests differ (CI's
    /// MERIDIAN_MOVE_DIGEST_FILE).
    pub fn switch_range(
        &self,
        to: &PostgresStore,
        partition: &str,
        target: u32,
        bound: std::time::Duration,
        differ: bool,
        warmed: u64,
    ) -> Result<Switched> {
        self.switch_range_timed(to, partition, target, bound, differ, warmed, None)
            .map(|(switched, _)| switched)
    }

    /// [`Self::switch_range`], and how long each part of it took.
    /// `switching`, where given, is the ownership record's switch (M2 4.2):
    /// the source lets go at N first, in either database's case, and the
    /// target opens at N under the token the switch answers, once it has.
    #[allow(clippy::too_many_arguments)]
    pub fn switch_range_timed(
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
        let switched = self.switch_range_within(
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
        if let Some((locked, let_go)) = locked {
            times.held = locked.elapsed();
            if let Some(let_go) = let_go {
                times.let_go = let_go.elapsed();
            }
        }
        if !std::ptr::eq(self, to) {
            tracing::info!(
                partition,
                target,
                before_ms = times.before.as_millis() as u64,
                waited_ms = times.waited.as_millis() as u64,
                tail_ms = times.tail.as_millis() as u64,
                digest_ms = times.digest.as_millis() as u64,
                let_go_ms = times.let_go.as_millis() as u64,
                held_ms = times.held.as_millis() as u64,
                "a range's switch between databases: its hold, part by part"
            );
        }
        switched.map(|switched| (switched, times))
    }

    #[allow(clippy::too_many_arguments)]
    fn switch_range_within(
        &self,
        to: &PostgresStore,
        partition: &str,
        target: u32,
        bound: std::time::Duration,
        differ: bool,
        warmed: u64,
        switching: Option<&Switching<'_>>,
        times: &mut SwitchTimes,
        locked: &mut Option<(std::time::Instant, Option<std::time::Instant>)>,
    ) -> Result<Switched> {
        let began = std::time::Instant::now();
        // The groups' places in the write-ahead stream the writer takes
        // from now, never in one made before it under its name (item 191);
        // none in `tolerant`, which has no stream (the review's finding 2).
        let stream = self.stream_key()?;
        let identity = stream.as_ref().map(|(_, identity)| *identity);
        let left = |began: std::time::Instant| bound.saturating_sub(began.elapsed());
        let same = std::ptr::eq(self, to);
        let timed_out = |failed: &postgres::Error| {
            matches!(
                failed.code(),
                Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE)
                    | Some(&postgres::error::SqlState::QUERY_CANCELED)
            )
        };
        // What was warmed compared before the hold: under it, only the rest.
        let verified = if same {
            0
        } else {
            let theirs = range_digest(&mut *self.conn()?, partition, 0, warmed)?;
            let ours = range_digest(&mut *to.conn()?, partition, 0, warmed)?;
            if theirs == ours {
                warmed
            } else {
                0
            }
        };
        times.before = began.elapsed();
        let asked = std::time::Instant::now();
        let mut conn = self.conn()?;
        let mut tx = conn.transaction().map_err(unavailable)?;
        let bounded = left(began).as_millis().max(1).to_string();
        let taken = tx
            .execute(
                "SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $1, true),
                        set_config('idle_in_transaction_session_timeout', $1, true),
                        set_config('synchronous_commit', 'on', true)",
                &[&bounded],
            )
            .and_then(|_| {
                tx.query_opt(
                    "SELECT closed_at FROM lake_partition WHERE dataset = $1 FOR UPDATE",
                    &[&partition],
                )
            });
        let row = match taken {
            Ok(row) => row,
            Err(failed) if timed_out(&failed) => return Ok(Switched::TimedOut),
            Err(failed) => return Err(unavailable(failed)),
        };
        match row {
            None => {
                return Err(StoreError::Unavailable(format!(
                    "the lake has no range {partition}"
                )))
            }
            Some(row) if row.get::<_, Option<i64>>(0).is_some() => {
                return Err(StoreError::Unavailable(format!(
                    "range {partition} was split: its children move each on its own"
                )))
            }
            Some(_) => {}
        }
        times.waited = asked.elapsed();
        *locked = Some((std::time::Instant::now(), None));
        // Named in the record already: the row the open is made over
        // against the named token, before anything is let go. Here, under
        // its lock; in another database, read with no lock of its own held
        // with this one, so a raise between this read and the open is still
        // refused by the open, as fenced, its source let go.
        if let Some(token) = switching.and_then(|switch| switch.named) {
            let d = to.database_number();
            // The source's own row first, under its lock, in either case: a
            // target with no row would be opened below what the source wrote.
            named::guard(&mut tx, partition, self.database, target, token)?;
            if !same {
                named::guard(&mut *to.conn()?, partition, d, target, token)?;
            }
        }
        let source = range_tip_of(&mut tx, partition)?.unwrap_or_default();
        let closing = source.head;
        if let Some(switching) = switching {
            if switching.short(closing) {
                return Ok(Switched::Short { holds: closing });
            }
            switching.still_owed(self, &mut tx, partition, &source)?;
        }
        let from = source.writer_group.unwrap_or_else(|| {
            self.groups
                .owner_by(partition, crate::range::dataset_of(partition))
        });
        // The source group's committed place in the write-ahead stream, as
        // its batches -- which take this row -- left it.
        let theirs_key = stream
            .as_ref()
            .map(|(key, _)| crate::write_ahead::group_key(key, from));
        let ours_key = stream
            .as_ref()
            .map(|(key, _)| crate::write_ahead::group_key(key, target));
        let at = match &theirs_key {
            None => None,
            Some(theirs_key) => match stream_position(&mut tx, theirs_key)? {
                Some(at) => Some(at),
                None if !same => stream_position(&mut *to.conn()?, theirs_key)?,
                None => None,
            },
        };
        if same {
            let mut target_digest = source.held_digest.clone();
            if differ {
                target_digest.push(0xff);
            }
            if target_digest != source.held_digest {
                return Ok(Switched::DigestDiffers {
                    closing,
                    source: source.held_digest,
                    target: target_digest,
                    at_ns: meridian_changes::now_ns(),
                });
            }
            if let Some(switch) = switching {
                // Through the record: let go at N here first (4.2 step 2);
                // the record's switch, then the open under its token.
                let let_go = switch
                    .let_go(self, &mut tx, partition, None)?
                    .and_then(|()| tx.commit());
                match let_go {
                    Ok(()) => {}
                    Err(failed) if timed_out(&failed) => return Ok(Switched::TimedOut),
                    Err(failed) => return Err(unavailable(failed)),
                }
                // Let go: unserved until it opens (M2 4.2 step 5).
                self.hold_moving(partition);
                // A mover stopped here leaves the record `moving` and the
                // range let go, finished from the record (M2 4.2, Crashes):
                // a test stops it here.
                meridian_changes::moves::points::reached("lake.switch.let-go", partition)
                    .map_err(StoreError::Unavailable)?;
                let token = (switch.switch)(closing).map_err(StoreError::Unavailable)?;
                self.groups.assign(partition, Some(target));
                let taken_back = ours_key
                    .as_deref()
                    .zip(identity)
                    .filter(|_| from != target)
                    .map(|(key, identity)| (key, at, identity));
                let epoch = self.open_under(
                    self,
                    partition,
                    closing,
                    target,
                    taken_back,
                    Some(token),
                    Some(&switch.read.switched(token, closing)),
                )?;
                return Ok(Switched::Moved { closing, epoch });
            }
            let epoch = group_epoch(&mut tx, target)?;
            // In `ha`, the target takes the range's rows from the source's
            // committed stream position (spec 6.1; see `take_back`).
            if let Some(ours_key) = ours_key.as_deref().filter(|_| from != target) {
                take_back(&mut tx, ours_key, at)?;
            }
            // Where the source stood, kept with the range (`taken_from`), in
            // the stream it stood in (`taken_in`; item 202): what the target
            // leaves uncounted of the writes it takes again. 0 where the
            // source has no place in the stream: none of them is the
            // source's, and every row is counted. Nothing in `tolerant`.
            let switched = match identity.filter(|_| from != target) {
                Some(taken_in) => tx.execute(
                    "UPDATE lake_partition
                        SET writer_group = $2, epoch = $3, taken_from = $4, taken_in = $5
                      WHERE dataset = $1",
                    &[
                        &partition,
                        &(target as i32),
                        &(epoch as i64),
                        &at.map_or(0, |at| at.sequence as i64),
                        &taken_in,
                    ],
                ),
                None => tx.execute(
                    "UPDATE lake_partition SET writer_group = $2, epoch = $3 WHERE dataset = $1",
                    &[&partition, &(target as i32), &(epoch as i64)],
                ),
            }
            .and_then(|_| tx.commit());
            return match switched {
                Ok(_) => {
                    self.groups.assign(partition, Some(target));
                    Ok(Switched::Moved { closing, epoch })
                }
                Err(failed) if timed_out(&failed) => Ok(Switched::TimedOut),
                Err(failed) => Err(unavailable(failed)),
            };
        }
        // What the target's group is taken back to with the open, or why it is
        // not opened: before anything is copied or let go.
        let source_was = take_back::Source {
            at,
            let_go: source.let_go,
            home: from == target,
            switched: switching
                .is_some_and(|s| s.named.is_none() && s.read.row().moving_to.is_none()),
        };
        let stream = ours_key.as_deref().zip(identity);
        let back = match TakeBack::read(&mut tx, stream, (partition, target), source_was)? {
            Ok(back) => back,
            Err(words) => {
                to.hold_stated(partition, words.clone());
                return Err(StoreError::Unavailable(words));
            }
        };
        // The target at N: the range's rows copied up to N while the source
        // is held, both sides' digests taken again from what was compared.
        let part = std::time::Instant::now();
        to.copy_range_from(self, partition, warmed, switching.map(|s| s.read))?;
        times.tail = part.elapsed();
        let part = std::time::Instant::now();
        let theirs = range_digest(&mut tx, partition, verified, closing)?;
        let mut ours = range_digest(&mut *to.conn()?, partition, verified, closing)?;
        times.digest = part.elapsed();
        if let Some((_, let_go)) = locked.as_mut() {
            *let_go = Some(std::time::Instant::now());
        }
        if differ {
            ours.1.push(0xff);
        }
        if ours != theirs {
            return Ok(Switched::DigestDiffers {
                closing,
                source: theirs.1,
                target: ours.1,
                at_ns: meridian_changes::now_ns(),
            });
        }
        if left(began).is_zero() {
            return Ok(Switched::TimedOut);
        }
        if from == target && switching.is_none() {
            // The same group, home: the target opened first; the source a
            // pointer after, so a write routed there goes home. Through the
            // record, as another group's: let go first (4.2 step 2).
            let epoch = to.open_moved_in(self, partition, closing, target, back.place())?;
            self.let_go_row(&mut tx, partition, Some((target, &back)), None, None)?
                .map_err(unavailable)?;
            if let Err(failed) = tx.commit() {
                tracing::warn!(partition, %failed, "a range moved home: its old row stays its group's, level with home");
            } else {
                back.used(self, partition, None);
            }
            return Ok(Switched::Moved { closing, epoch });
        }
        // Another group's: the target's row a pointer to it first, so a
        // write that finds it there waits, never committed or fenced; then
        // the source lets go.
        let epoch = group_epoch(&mut *to.conn()?, target)?;
        let read = switching.map(|switching| switching.read);
        to.point_moved_in(self, partition, closing, target, read)?;
        // Its commit waits for the standby too: past the bound nothing is
        // let go, the pointer named the source again as below.
        if left(began).is_zero() {
            drop(tx);
            to.point_moved_in(self, partition, closing, from, read)?;
            return Ok(Switched::TimedOut);
        }
        let across = Some((target, &back));
        let let_go = match switching {
            Some(switching) => switching.let_go(self, &mut tx, partition, across),
            None => self.let_go_row(&mut tx, partition, across, None, None),
        };
        if let Err(refused) = let_go.and_then(|made| made.map_err(unavailable)) {
            drop(tx);
            // As a let-go not committed, below.
            if let Err(failed) = to.point_moved_in(self, partition, closing, from, read) {
                tracing::info!(partition, %failed, "a pointer left as the record's next mover finds it");
            }
            return Err(refused);
        }
        let committed = tx
            .commit()
            .map_err(|failed| (timed_out(&failed), unavailable(failed)))
            .and_then(|_| {
                meridian_changes::moves::points::reached("lake.switch.committed", partition)
                    .map_err(|lost| (false, StoreError::Unavailable(lost)))
            });
        if let Err((timed_out, failed)) = committed {
            // Committed, its answer lost, or not: as the source's row says
            // now (the review's A1), never undone on the target's side.
            let let_go = self
                .range_tip(partition)?
                .is_some_and(|tip| tip.writer_group == Some(target) && tip.let_go);
            if !let_go {
                // The target's pointer named the source again, so its
                // database never answers the range.
                to.point_moved_in(self, partition, closing, from, read)?;
                return if timed_out {
                    Ok(Switched::TimedOut)
                } else {
                    Err(failed)
                };
            }
        }
        // Let go through the record: unserved on either side until it opens
        // (M2 4.2 step 5).
        if switching.is_some() {
            self.hold_moving(partition);
            to.hold_moving(partition);
        }
        // Through the record: its switch before the target opens, and the
        // open under the token it answers (4.2 steps 4-5).
        let token = match switching {
            Some(switch) => Some((switch.switch)(closing).map_err(StoreError::Unavailable)?),
            None => None,
        };
        let epoch = token.map_or(epoch, |token| token.epoch);
        self.groups.assign(partition, Some(target));
        if let Err(failed) =
            meridian_changes::moves::points::reached("lake.switch.between", partition)
        {
            tracing::warn!(
                partition,
                failed,
                "a range let go: its target opens on the sweep"
            );
            return Ok(Switched::LetGo { closing, epoch });
        }
        let after = switching
            .zip(token)
            .map(|(switching, token)| switching.read.switched(token, closing));
        let opened = to.open_under(
            self,
            partition,
            closing,
            target,
            back.place(),
            token,
            after.as_ref(),
        );
        match opened {
            Ok(epoch) => {
                self.serve([partition]);
                back.used(self, partition, after.as_ref());
                Ok(Switched::Moved { closing, epoch })
            }
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range let go: its target opens on the sweep");
                self.held_as_found(partition);
                to.held_as_found(partition);
                Ok(Switched::LetGo { closing, epoch })
            }
        }
    }
}

/// Range `partition`'s rows in this database numbered past `after` up to
/// `upto`, taken again from their bodies: how many, and their digests,
/// [`DIGESTED_AT_ONCE`] sequences each, over each row's sequence, key and
/// body's digest in their order (step 3d;
/// section 6.8's digest at N; the review's C9) -- a row missing, added or
/// changed on either side makes two databases' differ.
fn range_digest(
    client: &mut impl GenericClient,
    partition: &str,
    after: u64,
    upto: u64,
) -> Result<(i64, Vec<u8>)> {
    let (mut rows, mut digests) = (0, Vec::new());
    let mut from = after;
    while from < upto {
        let to = upto.min(from + DIGESTED_AT_ONCE);
        let (some, digest) = digest_at_once(client, partition, from, to)?;
        if some > 0 {
            rows += some;
            digests.extend(digest);
        }
        from = to;
    }
    Ok((rows, digests))
}

/// The sequences one statement digests: Postgres gathers their rows in one
/// value, of 1 GB at most.
const DIGESTED_AT_ONCE: u64 = 1_000_000;

fn digest_at_once(
    client: &mut impl GenericClient,
    partition: &str,
    after: u64,
    upto: u64,
) -> Result<(i64, Vec<u8>)> {
    let row = client
        .query_one(
            "SELECT count(*),
                    coalesce(sha256(string_agg(int8send(sequence) || convert_to(row_key, 'UTF8')
                                               || sha256(body), ''::bytea
                                               ORDER BY sequence, data_type, row_key)), ''::bytea)
               FROM lake_row
              WHERE dataset = $1 AND partition = $2 AND sequence > $3 AND sequence <= $4",
            &[
                &crate::range::dataset_of(partition),
                &partition,
                &(after as i64),
                &(upto as i64),
            ],
        )
        .map_err(unavailable)?;
    Ok((row.get(0), row.get(1)))
}

/// Each of `ranges` that last moved to its group from another, with the
/// stream sequence its source had committed through then
/// (`lake_partition.taken_from`), where that is a place in the write-ahead
/// stream `stream`, the one the lake's writer takes from
/// (`lake_partition.taken_in`; item 202): a place in another stream, or
/// with none (`tolerant`), leaves nothing uncounted.
pub(crate) fn taken_from_of(
    client: &mut impl GenericClient,
    ranges: &[String],
    stream: Option<i64>,
) -> Result<BTreeMap<String, u64>> {
    let Some(stream) = stream else {
        return Ok(BTreeMap::new());
    };
    Ok(client
        .query(
            "SELECT dataset, taken_from FROM lake_partition
              WHERE dataset = ANY($1) AND taken_from IS NOT NULL AND taken_in = $2",
            &[&ranges, &stream],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get::<_, i64>(1) as u64))
        .collect())
}

/// Each part of `answered` with rows found unchanged told where its ranges'
/// sources stood ([`taken_from_of`]), in the transaction that found them:
/// refused by `database`'s name where it does not say.
pub(crate) fn say_taken_from(
    client: &mut impl GenericClient,
    answered: &mut [Result<Recorded>],
    (database, stream): (u32, Option<i64>),
) -> Result<()> {
    let unchanged = (answered.iter().flatten()).flat_map(|part| &part.unchanged_in);
    let ranges: std::collections::BTreeSet<String> =
        unchanged.map(|(range, _)| range.clone()).collect();
    if ranges.is_empty() {
        return Ok(());
    }
    let taken = taken_from_of(client, &Vec::from_iter(ranges), stream).map_err(|failed| {
        StoreError::Unavailable(format!(
            "lake database {database} did not say where the sources of this write's ranges \
             stood in the stream ({failed}): ask again"
        ))
    })?;
    for part in answered.iter_mut().flatten() {
        part.taken_from = (part.unchanged_in.iter())
            .filter_map(|(range, _)| Some((range.clone(), *taken.get(range)?)))
            .collect();
    }
    Ok(())
}

impl PostgresStore {
    /// This member seen in the lake's members (step 3d; ruled 2026-11-15):
    /// its row in this database, the lake's database 0, made or brought up
    /// to date.
    pub fn member_seen(
        &self,
        member: &str,
        revision: &str,
        started_at_ns: i64,
        now_ns: i64,
    ) -> Result<()> {
        meridian_changes::members::LAKE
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
        meridian_changes::members::LAKE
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
        meridian_changes::members::LAKE
            .others(&mut *self.conn()?, member)
            .map_err(unavailable)
    }

    /// Commit nothing more through this store (step 3d, stage T's review,
    /// finding 3): every commit from here is refused as a fenced one is.
    /// What the lake's writer does, told to stop, where no lease fences
    /// its group and it serves on beside its replacement
    /// ([`meridian_changes::Fence::stop`]).
    pub fn stop_committing(&self) {
        self.fence.stop();
    }

    /// The members seen within `within_ns` of `now_ns` running another
    /// revision than `revision`: none once the lake's rollout is complete.
    pub fn members_behind(
        &self,
        revision: &str,
        now_ns: i64,
        within_ns: i64,
    ) -> Result<Vec<meridian_changes::members::Behind>> {
        meridian_changes::members::LAKE
            .behind(&mut *self.conn()?, revision, now_ns, within_ns)
            .map_err(unavailable)
    }

    /// Each range's last move logged in this database's control that was by
    /// hand (step 3d; section 6.8): the group the admin moved it to. A range
    /// whose last move was by a changed count is not named.
    /// `partition` and every range it was split from, itself first.
    pub fn lineage_of(&self, partition: &str) -> Result<Vec<String>> {
        self.listed(|conn| lineage(&mut **conn, partition))
    }

    /// [`taken_from_of`], in this database, in the stream its writer takes
    /// from.
    pub fn taken_from(&self, ranges: &[String]) -> Result<BTreeMap<String, u64>> {
        taken_from_of(&mut *self.conn()?, ranges, self.stream_identity())
    }

    pub fn moved_by_hand(&self) -> Result<BTreeMap<String, u32>> {
        let mut out = BTreeMap::new();
        for row in self
            .conn()?
            .query(
                "SELECT body FROM lake_control_change WHERE kind = 'meridian.v1.PartitionMoved'
                  ORDER BY sequence",
                &[],
            )
            .map_err(unavailable)?
        {
            let body: Vec<u8> = row.get(0);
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
}

impl PostgresStore {
    /// A move's records appended to the lake's `control` partition, in one
    /// transaction (step 3d; section 6.8): `PartitionMoved` or
    /// `PartitionMoveAborted`, and a digest mismatch's `IntegrityFinding`
    /// beside it, each its kind and protobuf as the lake's other control
    /// records. The control partition's group's, under its epoch.
    pub fn log_move(&self, records: &[(&str, Vec<u8>)], at_ns: i64) -> Result<()> {
        let mut conn = self.conn()?;
        let entries: Vec<(&str, Vec<u8>, i64)> = records
            .iter()
            .map(|(kind, body)| (*kind, body.clone(), at_ns))
            .collect();
        transaction::write(&mut conn, unavailable, |tx| self.log_control(tx, &entries))
    }
}

impl PostgresStore {
    /// Range `partition` copied from `from`'s database into this one (step
    /// 3d; section 6.4, "a move between databases copies the data"): from
    /// 0, the snapshot -- its rows, its lineage's ranges and the rows of
    /// theirs its anchors place in it, so each subject's previous sequence
    /// is found here, and its keys' latest versions; after, the change log
    /// -- its own rows past `after`, and the latest versions they made.
    /// Each row by its keys, so a copy made again adds nothing. `read` is what
    /// the move goes by, asked of the record again before the copy commits;
    /// none only where no record is wired. Answers the last sequence of the
    /// range's own copied.
    pub fn copy_range_from(
        &self,
        from: &PostgresStore,
        partition: &str,
        after: u64,
        read: Option<&AsRead>,
    ) -> Result<u64> {
        use std::io::{Read, Write};
        let dataset = crate::range::dataset_of(partition);
        let (_, lo, hi) = crate::range::parse(partition);
        let quote = |text: &str| text.replace('\'', "''");
        // One snapshot of the source, the range's last sequence read first
        // and nothing past it copied: the copy whole up to what it answers,
        // never a later row ahead of an earlier one missed (the review's C2).
        let mut source_conn = from.conn()?;
        let mut source = source_conn
            .build_transaction()
            .isolation_level(postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(unavailable)?;
        let copied: i64 = source
            .query_one(
                "SELECT coalesce(max(sequence), $3) FROM lake_row
                  WHERE dataset = $1 AND partition = $2",
                &[&dataset, &partition, &(after as i64)],
            )
            .map_err(unavailable)?
            .get(0);
        meridian_changes::moves::points::reached("lake.copy.read", partition)
            .map_err(StoreError::Unavailable)?;
        let lineage = lineage(&mut source, partition)?;
        let ancestors: Vec<String> = lineage.iter().skip(1).cloned().collect();
        let list = |names: &[String]| {
            names
                .iter()
                .map(|name| format!("'{}'", quote(name)))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut rows_sql = format!(
            "SELECT * FROM lake_row WHERE dataset = '{d}' AND partition = '{p}' AND sequence > {after}
                AND sequence <= {copied}",
            d = quote(dataset),
            p = quote(partition)
        );
        if after == 0 && !ancestors.is_empty() {
            // The lineage's rows this range's anchors hold: a row kept
            // before 3d is its dataset's full range's.
            let root = ancestors.contains(&dataset.to_string());
            rows_sql.push_str(&format!(
                " UNION ALL SELECT * FROM lake_row WHERE dataset = '{d}'
                    AND (partition IN ({a}){null})
                    AND {ANCHOR_SQL} BETWEEN {lo} AND {hi}",
                d = quote(dataset),
                a = list(&ancestors),
                null = if root { " OR partition IS NULL" } else { "" },
            ));
        }
        let mut copy = |sql: &str| -> Result<Vec<u8>> {
            let mut out = Vec::new();
            source
                .copy_out(&format!("COPY ({sql}) TO STDOUT (FORMAT binary)"))
                .map_err(unavailable)?
                .read_to_end(&mut out)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            Ok(out)
        };
        let rows = copy(&rows_sql)?;
        // The lineage's ranges, closed, each named the group it was; and the
        // keys' latest versions the copied rows are.
        let partitions = if after == 0 && !ancestors.is_empty() {
            copy(&format!(
                "SELECT * FROM lake_partition WHERE dataset IN ({})",
                list(&ancestors)
            ))?
        } else {
            Vec::new()
        };
        let latest = copy(&format!(
            "SELECT * FROM lake_latest WHERE dataset = '{d}' AND anchor BETWEEN {lo} AND {hi}{since}",
            d = quote(dataset),
            since = if after == 0 {
                format!(" AND (partition <> '{}' OR sequence <= {copied})", quote(partition))
            } else {
                format!(
                    " AND partition = '{}' AND sequence > {after} AND sequence <= {copied}",
                    quote(partition)
                )
            }
        ))?;
        source.commit().map_err(unavailable)?;
        drop(source_conn);
        let mut conn = self.conn()?;
        let load = |conn: &mut Connection, table: &str, like: &str, bytes: &[u8]| -> Result<()> {
            conn.batch_execute(&format!(
                "CREATE TEMP TABLE IF NOT EXISTS {table} (LIKE {like}); TRUNCATE {table}"
            ))
            .map_err(unavailable)?;
            if bytes.is_empty() {
                return Ok(());
            }
            let mut writer = conn
                .copy_in(&format!("COPY {table} FROM STDIN (FORMAT binary)"))
                .map_err(unavailable)?;
            writer
                .write_all(bytes)
                .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
            writer.finish().map_err(unavailable)?;
            Ok(())
        };
        load(&mut conn, "moving_rows", "lake_row", &rows)?;
        load(&mut conn, "moving_ranges", "lake_partition", &partitions)?;
        load(&mut conn, "moving_latest", "lake_latest", &latest)?;
        conn.execute(
            "UPDATE moving_rows SET partition = dataset WHERE partition IS NULL",
            &[],
        )
        .map_err(unavailable)?;
        // Each range's and month's table made first, in transactions of
        // their own (`leaves::ensure_ranges` holds no lock on lake_row).
        let mut needed: std::collections::BTreeSet<(String, crate::leaves::Month)> =
            std::collections::BTreeSet::new();
        for row in conn
            .query(
                "SELECT DISTINCT partition, valid_from_ns FROM moving_rows",
                &[],
            )
            .map_err(unavailable)?
        {
            needed.insert((row.get(0), crate::leaves::Month::of(row.get(1))));
        }
        let mut ranges: std::collections::BTreeSet<String> =
            needed.iter().map(|(p, _)| p.clone()).collect();
        ranges.insert(partition.to_string());
        transaction::write(&mut conn, unavailable, |tx| {
            crate::leaves::ensure_ranges(&mut **tx, &ranges).map_err(unavailable)
        })?;
        // A few months a transaction, never the range's whole history in
        // the copy's (v31a.17).
        crate::leaves::make_months(&mut conn, &needed, false).map_err(unavailable)?;
        transaction::write(&mut conn, unavailable, |tx| {
            super::at_look("lake.look.copy", partition).map_err(StoreError::Unavailable)?;
            tx.batch_execute(
                "INSERT INTO lake_partition SELECT * FROM moving_ranges
                 ON CONFLICT (dataset) DO NOTHING;
                 INSERT INTO lake_row SELECT * FROM moving_rows ON CONFLICT DO NOTHING;",
            )
            .map_err(unavailable)?;
            // The lock a let-go of the range's latest versions here takes,
            // before this places any; after the rows, which no let-go
            // takes, as a takeover waits for every range's row.
            let held = latest::hold_row(tx, partition)?;
            // Under it, a mover overtaken since places nothing: the next one
            // does not look again where it let them go.
            if let Some(read) = read {
                let refused = |why| format!("{partition} is not copied: {why}");
                read.still()
                    .map_err(|why| StoreError::Unavailable(refused(why)))?;
            }
            tx.batch_execute(
                "INSERT INTO lake_latest SELECT * FROM moving_latest
             ON CONFLICT (dataset, data_type, row_key) DO UPDATE SET
                partition = EXCLUDED.partition, sequence = EXCLUDED.sequence,
                version = EXCLUDED.version, valid_from_ns = EXCLUDED.valid_from_ns,
                anchor = EXCLUDED.anchor, force_partition = EXCLUDED.force_partition,
                force_sequence = EXCLUDED.force_sequence, force_version = EXCLUDED.force_version,
                force_published = EXCLUDED.force_published,
                force_valid_from = EXCLUDED.force_valid_from, subject = EXCLUDED.subject,
                kind = EXCLUDED.kind, venue_id = EXCLUDED.venue_id,
                interval_ns = EXCLUDED.interval_ns, latest_key = EXCLUDED.latest_key,
                quality = EXCLUDED.quality
              WHERE lake_latest.version <= EXCLUDED.version;",
            )
            .map_err(unavailable)?;
            latest::release_row(tx, partition, &held)
        })?;
        conn.batch_execute("DROP TABLE IF EXISTS moving_rows, moving_ranges, moving_latest")
            .map_err(unavailable)?;
        self.forget_made();
        Ok(copied.max(0) as u64)
    }

    /// Range `partition`'s row opened in this database, the target's, at
    /// the source's close `closing` (step 3d; section 6.8): as `from`'s
    /// database holds it, whole (the review's M4), named writer group
    /// `target`'s at its epoch here; in the same transaction, where given,
    /// the target's write-ahead position taken back to the source's (C4),
    /// both places in the stream whose identity is given (item 202).
    /// Answers the epoch.
    pub fn open_moved_in(
        &self,
        from: &PostgresStore,
        partition: &str,
        closing: u64,
        target: u32,
        taken_back: Option<(&str, Option<WriteAheadPosition>, i64)>,
    ) -> Result<u64> {
        self.open_under(from, partition, closing, target, taken_back, None, None)
    }

    /// [`Self::open_moved_in`], under `token` where given -- the ownership
    /// record's for the range after its switch (M2 4.2 step 5) -- else the
    /// target group's own here. `read` is what the open goes by, asked of
    /// the record again under the row's lock.
    #[allow(clippy::too_many_arguments)]
    pub fn open_under(
        &self,
        from: &PostgresStore,
        partition: &str,
        closing: u64,
        target: u32,
        taken_back: Option<(&str, Option<WriteAheadPosition>, i64)>,
        token: Option<meridian_changes::token::Token>,
        read: Option<&AsRead>,
    ) -> Result<u64> {
        self.moved_in(
            from, partition, closing, target, false, taken_back, token, read,
        )
    }

    /// Range `partition`'s row here let go, naming writer group `group`, at
    /// `closing`, as `from`'s database holds it otherwise: nothing commits
    /// under it, and a write that finds it waits (the review's C3). For a move
    /// through the ownership record, on what it `read` there: never over a
    /// row open here under that row's token or a later one.
    pub fn point_moved_in(
        &self,
        from: &PostgresStore,
        partition: &str,
        closing: u64,
        group: u32,
        read: Option<&AsRead>,
    ) -> Result<()> {
        self.moved_in(from, partition, closing, group, true, None, None, read)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn moved_in(
        &self,
        from: &PostgresStore,
        partition: &str,
        closing: u64,
        group: u32,
        let_go: bool,
        taken_back: Option<(&str, Option<WriteAheadPosition>, i64)>,
        token: Option<meridian_changes::token::Token>,
        read: Option<&AsRead>,
    ) -> Result<u64> {
        use std::io::{Read, Write};
        let mut row = Vec::new();
        from.conn()?
            .copy_out(&format!(
                "COPY (SELECT * FROM lake_partition WHERE dataset = '{}') TO STDOUT (FORMAT binary)",
                partition.replace('\'', "''")
            ))
            .map_err(unavailable)?
            .read_to_end(&mut row)
            .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
        let mut conn = self.conn()?;
        let mut tx = conn.transaction().map_err(unavailable)?;
        tx.batch_execute(
            "CREATE TEMP TABLE IF NOT EXISTS moving_range (LIKE lake_partition) ON COMMIT DROP",
        )
        .map_err(unavailable)?;
        let mut writer = tx
            .copy_in("COPY moving_range FROM STDIN (FORMAT binary)")
            .map_err(unavailable)?;
        writer
            .write_all(&row)
            .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
        writer.finish().map_err(unavailable)?;
        // A row let go keeps the token its source row holds, and admits
        // nothing under it; a range opened here takes the target group's
        // token whole, never the source row's generation with the target's
        // epoch (R1).
        let (generation, epoch) = match (let_go, token) {
            (true, _) => (None, None),
            (false, Some(token)) => (Some(token.generation as i32), Some(token.epoch as i64)),
            (false, None) => {
                let (generation, epoch) = group_token(&mut tx, group)?;
                (Some(generation), Some(epoch))
            }
        };
        let state = if let_go {
            meridian_changes::moves::LET_GO
        } else {
            "open"
        };
        // Never brought down (3.3, lower): opened under a token below the
        // row held here -- fenced by a later generation's finish or undo --
        // refused as fenced, nothing changed; a pointer keeps the greater
        // whole token, the copied row's or the one held here. Under the
        // record's token only a row let go is opened; one opened already
        // under it is answered as it is, nothing written.
        let act = if let_go {
            "lake.look.point"
        } else {
            "lake.look.open"
        };
        let row = self
            .lock_as_read(act, &mut tx, partition, read, token)?
            .held;
        let held = row.as_ref().map(|row| row.token);
        if let_go {
            self.not_past(row.as_ref(), partition, closing)?;
            self.not_open_under(row.as_ref(), partition, read.map(|read| read.row().token))?;
        }
        if let (Some(mine), false) = (token, let_go) {
            match opened::stands(row.as_ref(), partition, closing, group, mine)? {
                opened::Stands::Opens => {}
                opened::Stands::Opened => {
                    drop(tx);
                    self.opened_here(partition, group, token);
                    return Ok(mine.epoch);
                }
                opened::Stands::Short(holds) => {
                    return Err(self.not_at_the_close(partition, closing, holds));
                }
            }
        }
        tx.batch_execute(
            "DELETE FROM lake_partition WHERE dataset IN (SELECT dataset FROM moving_range);
             INSERT INTO lake_partition SELECT * FROM moving_range;",
        )
        .map_err(unavailable)?;
        tx.execute(
            "UPDATE lake_partition SET head = $2, epoch = coalesce($3, epoch), writer_group = $4,
                    closed_at = NULL, generation = coalesce($5, generation), state = $6
              WHERE dataset = $1",
            &[
                &partition,
                &(closing as i64),
                &epoch,
                &(group as i32),
                &generation,
                &state,
            ],
        )
        .map_err(unavailable)?;
        if let (Some(head), true) = (held, let_go) {
            tx.execute(
                "UPDATE lake_partition SET generation = $2, epoch = $3
                  WHERE dataset = $1 AND (generation, epoch) < ($2, $3)",
                &[
                    &partition,
                    &i32::try_from(head.generation).unwrap_or(i32::MAX),
                    &(head.epoch as i64),
                ],
            )
            .map_err(unavailable)?;
        }
        if let Some((key, at, identity)) = taken_back {
            take_back(&mut tx, key, at)?;
            // Where the source stood, kept with the range (`taken_from`), in
            // the stream it stood in (`taken_in`; item 202): 0 where it has
            // no place in it.
            tx.execute(
                "UPDATE lake_partition SET taken_from = $2, taken_in = $3 WHERE dataset = $1",
                &[
                    &partition,
                    &at.map_or(0, |at| at.sequence as i64),
                    &identity,
                ],
            )
            .map_err(unavailable)?;
        }
        tx.commit().map_err(unavailable)?;
        if !let_go {
            self.opened_here(partition, group, token);
        }
        Ok(epoch.unwrap_or_default().max(0) as u64)
    }
}
