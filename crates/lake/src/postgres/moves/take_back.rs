//! Where a range's move takes its target's group back to in the write-ahead
//! stream (spec 6.1), and the point a move between databases keeps of it in
//! its source's until the target is open. The let-go and the open are two
//! commits in two databases, and the second can be lost: an open made with
//! no point known would leave writes already answered in neither database.

use meridian_clock::Deadline;

use super::*;
use crate::store::LeastPoint;

/// A range's source as a switch between databases finds it, under its lock.
pub(super) struct Source {
    /// Its group's committed place in the stream.
    pub at: Option<WriteAheadPosition>,
    /// Its row was let go before this switch.
    pub let_go: bool,
    /// Its row names the target's own group.
    pub home: bool,
    /// The record names the target already, by its move's switch: the source
    /// was let go, whatever its row says since.
    pub switched: bool,
}

/// What the open of a range by a switch between databases takes its
/// target's group back to, read before the let-go.
pub(super) struct TakeBack<'a> {
    /// The target group's key in the stream, and the stream's identity; none
    /// in `tolerant`, where nothing is kept or taken back.
    stream: Option<(&'a str, i64)>,
    /// The key the point is kept under, naming the range ([`point_key`]).
    kept: String,
    point: Point,
}

/// The key `partition`'s take-back point is kept under in its source's
/// database, for the group whose place is kept under `key`: a row of the
/// range's own, never the group's place, nor another range's point.
fn point_key(key: &str, partition: &str) -> String {
    format!("{key}{TAKES_BACK}{partition}")
}

/// What parts a point's key from the group's: no group's key holds a space.
const TAKES_BACK: &str = " takes back ";

/// The least place a point kept here holds in the stream kept as `stream`,
/// whichever range and writer group it is for; one that says nothing is
/// taken back ([`NOTHING`]) holds none. And the ranges' rows it is read
/// beside, in one statement. The place too of each group past the count of
/// `groups` that a range's row let go here names: its writer passes nothing
/// more, and the range's writes wait there. One open is written on by the
/// group the count places it in, from that group's place. Where it has none, a
/// range let go in the database `homed` says is that group's waits from the
/// stream's first write.
pub(in crate::postgres) fn least_point(
    client: &mut impl GenericClient,
    stream: &str,
    (groups, homed): (u32, &dyn Fn(u32) -> bool),
) -> Result<LeastPoint> {
    let of_a_group = format!("{stream}.group-");
    let read = client
        .query_one(
            "SELECT (SELECT min(sequence) FROM lake_write_ahead
                      WHERE sequence > $1 AND strpos(stream, $2) > 0
                        AND (starts_with(stream, $3) OR starts_with(stream, $4))),
                    (SELECT md5(coalesce(string_agg(
                               format('%s %s %s %s %s', dataset, state, writer_group, generation,
                                      epoch), ',' ORDER BY dataset), ''))
                       FROM lake_partition)",
            &[&NOTHING, &TAKES_BACK, &point_key(stream, ""), &of_a_group],
        )
        .map_err(unavailable)?;
    let mut at = read.get::<_, Option<i64>>(0).map(|at| at as u64);
    let past = client
        .query(
            "SELECT DISTINCT writer_group FROM lake_partition
              WHERE writer_group >= $1 AND closed_at IS NULL AND state = 'let-go'",
            &[&(groups as i32)],
        )
        .map_err(unavailable)?;
    for row in past {
        let group = row.get::<_, i32>(0) as u32;
        let place = stream_position(client, &crate::write_ahead::group_key(stream, group))?;
        let place = place.map(|at| at.sequence).or(homed(group).then_some(0));
        at = at.into_iter().chain(place).min();
    }
    Ok(LeastPoint {
        at,
        ranges: vec![read.get(1)],
    })
}

/// The place a point holds where its range moves home within its group:
/// nothing is taken back, and the row says that much is known.
const NOTHING: i64 = -1;

enum Point {
    /// Moved home within its group. Its place at home passes no write of the
    /// range it did not commit: nothing is taken back.
    Home,
    /// Another group's, let go by this switch: that group's place.
    Fresh(Option<WriteAheadPosition>),
    /// Let go before: the point kept beside its row then.
    Kept(WriteAheadPosition),
}

impl<'a> TakeBack<'a> {
    /// What the switch of `partition` to writer group `target` takes back,
    /// or, inside, why it is not opened: its source let go before, and no
    /// point known. A missing point never reads as nothing to take back.
    // INTERIM(v32): in ha, a range whose open was lost after its take-back point was used, or whose let-go was lost with its point where its move changed its writer group, is refused by name and held unserved, its writer group's stream stopped behind it, and it does not recover by itself; ended by v32 taking the stream off the write path
    pub(super) fn read(
        client: &mut impl GenericClient,
        stream: Option<(&'a str, i64)>,
        (partition, target): (&str, u32),
        source: Source,
    ) -> Result<std::result::Result<Self, String>> {
        let Some((key, _)) = stream else {
            return Ok(Ok(Self {
                stream,
                kept: String::new(),
                point: Point::Home,
            }));
        };
        let kept = point_key(key, partition);
        let point = match source {
            Source {
                let_go: true,
                home: true,
                ..
            } => point_kept(client, &kept)?,
            Source {
                let_go: false,
                home: true,
                ..
            } => Some(Point::Home),
            Source {
                let_go: false,
                switched: false,
                at,
                ..
            } => Some(Point::Fresh(at)),
            _ => None,
        };
        let back = point.map(|point| Self {
            stream,
            kept,
            point,
        });
        Ok(back.ok_or_else(|| {
            meridian_changes::not_served(
                partition,
                &format!(
                    "its move let it go before, and the place in the write-ahead stream writer \
                     group {target} takes its writes from is not known: not opened, since writes \
                     already answered could be missing from it"
                ),
            )
        }))
    }

    /// What the open takes back: the target group's key, the place, and the
    /// stream's identity.
    pub(super) fn place(&self) -> Option<(&'a str, Option<WriteAheadPosition>, i64)> {
        let (key, identity) = self.stream?;
        match self.point {
            Point::Home => None,
            Point::Fresh(at) => Some((key, at, identity)),
            Point::Kept(at) => Some((key, Some(at), identity)),
        }
    }

    /// The point kept, in the source's let-go transaction, for an open this
    /// switch may not make: the range's own, in place of one an earlier
    /// move of it left, and never deleted here.
    pub(super) fn keep(
        &self,
        tx: &mut postgres::Transaction<'_>,
    ) -> std::result::Result<(), postgres::Error> {
        if self.stream.is_none() {
            return Ok(());
        }
        let now = meridian_changes::now_ns();
        let (sequence, at_ns) = match &self.point {
            Point::Kept(_) => return Ok(()),
            Point::Home => (NOTHING, now),
            // No place in the stream: from before its first write.
            Point::Fresh(at) => at.map_or((0, now), |at| (at.sequence as i64, at.at_ns)),
        };
        tx.execute(
            "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (stream) DO UPDATE SET sequence = EXCLUDED.sequence,
                at_ns = EXCLUDED.at_ns, committed_at_ns = EXCLUDED.committed_at_ns",
            &[&self.kept, &sequence, &at_ns, &now],
        )?;
        Ok(())
    }

    /// `partition`'s target open, its take-back committed with it: its point
    /// kept in `source`, its source's database, deleted, under the source's
    /// row's lock and on the record's word, as every act on what is kept
    /// beside it. Refused, the point stays: its next let-go here replaces it.
    pub(super) fn used(&self, source: &PostgresStore, partition: &str, read: Option<&AsRead>) {
        if self.stream.is_none() {
            return;
        }
        if let Err(failed) = source.end_point(partition, &self.kept, read, &|_| Ok(true)) {
            tracing::warn!(partition, %failed, "a moved range's take-back point stays beside its pointer");
        }
    }
}

impl PostgresStore {
    /// Every point kept here in the stream the lake takes from: its key, and
    /// the range it is for.
    pub(crate) fn points_kept(&self) -> Result<Vec<(String, String)>> {
        let Some((stream, _)) = self.stream_key()? else {
            return Ok(Vec::new());
        };
        let of_a_group = format!("{stream}.group-");
        let kept = self.listed(|conn| {
            conn.query(
                "SELECT stream, split_part(stream, $1, 2) FROM lake_write_ahead
                  WHERE strpos(stream, $1) > 0
                    AND (starts_with(stream, $2) OR starts_with(stream, $3))",
                &[&TAKES_BACK, &point_key(&stream, ""), &of_a_group],
            )
            .map_err(unavailable)
        })?;
        Ok(kept.iter().map(|row| (row.get(0), row.get(1))).collect())
    }

    /// `partition`'s point kept here under `kept` deleted, under its row's
    /// lock here and on the record's word, where `opened`, asked after both
    /// and answered by the time given it, says the open that used it stands.
    pub(crate) fn end_point(
        &self,
        partition: &str,
        kept: &str,
        read: Option<&AsRead>,
        opened: &dyn Fn(Deadline) -> Result<bool>,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let by = self
                .lock_as_read("lake.look.take-back-point", tx, partition, read, None)?
                .by;
            if opened(by)? {
                tx.execute("DELETE FROM lake_write_ahead WHERE stream = $1", &[&kept])
                    .map_err(unavailable)?;
            } else {
                tx.undo();
            }
            Ok(())
        })
    }
}

/// The point kept under `kept`, none where none is.
fn point_kept(client: &mut impl GenericClient, kept: &str) -> Result<Option<Point>> {
    Ok(client
        .query_opt(
            "SELECT sequence, at_ns FROM lake_write_ahead WHERE stream = $1",
            &[&kept],
        )
        .map_err(unavailable)?
        .map(|row| match row.get::<_, i64>(0) {
            NOTHING => Point::Home,
            sequence => Point::Kept(WriteAheadPosition {
                sequence: sequence as u64,
                at_ns: row.get(1),
            }),
        }))
}

/// A writer group's committed place in the write-ahead stream, under `key`.
pub(super) fn stream_position(
    client: &mut impl GenericClient,
    key: &str,
) -> Result<Option<WriteAheadPosition>> {
    Ok(client
        .query_opt(
            "SELECT sequence, at_ns FROM lake_write_ahead WHERE stream = $1",
            &[&key],
        )
        .map_err(unavailable)?
        .map(|row| WriteAheadPosition {
            sequence: row.get::<_, i64>(0) as u64,
            at_ns: row.get(1),
        }))
}

/// A move's target's place in the write-ahead stream, under `key`, taken
/// back to the source's `source` where that is earlier, else back by one
/// write (spec 6.1). Where the source has no place in the stream, to before
/// the stream's first write (the review of item 191's finding 3): none of
/// the range's writes in it were committed by the source, and the target
/// takes them all again. A target with no place is given one there too: it
/// takes from the stream's first write all the same, with no run counted
/// before it, and a batch it took on its view from before the switch --
/// its `after` none -- is refused.
///
/// The step back by one where the two are equal (or the target's is
/// earlier) is deliberate, not an off-by-one: it is a compare-and-set
/// invalidation. The target's writer holds the position it last committed,
/// and a batch whose `after` is not the stored position is refused
/// `StoreError::PositionMoved` (record_write_ahead_batch). Moving the stored
/// position, always, is what forces that refusal, so the target reads its
/// place and the ranges' owners again before its next batch and never takes
/// the range's rows on a view that still names the source. Left equal, a
/// stale target would go on skipping them. The write it steps back over is
/// taken again: an idempotent repeat. A place before the stream's first
/// write is sequence 0 at the switch's time, so a target there already is
/// moved all the same; the writer reads no time from it.
pub(super) fn take_back(
    client: &mut impl GenericClient,
    key: &str,
    source: Option<WriteAheadPosition>,
) -> Result<()> {
    let held = client
        .query_opt(
            "SELECT sequence, at_ns FROM lake_write_ahead WHERE stream = $1 FOR UPDATE",
            &[&key],
        )
        .map_err(unavailable)?
        .map(|row| (row.get::<_, i64>(0), row.get::<_, i64>(1)));
    let now = meridian_changes::now_ns();
    let (back, back_at) = match (held, source) {
        (Some((sequence, _)), Some(at)) if (at.sequence as i64) < sequence => {
            (at.sequence as i64, at.at_ns)
        }
        (Some((sequence, at_ns)), Some(_)) if sequence > 1 => (sequence - 1, at_ns),
        // Before the stream's first write: the source has no place in it,
        // the target none, or one back at the first.
        _ => (0, now),
    };
    client
        .execute(
            "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (stream) DO UPDATE SET sequence = EXCLUDED.sequence,
                at_ns = EXCLUDED.at_ns, committed_at_ns = EXCLUDED.committed_at_ns",
            &[&key, &back, &back_at, &now],
        )
        .map_err(unavailable)?;
    Ok(())
}
