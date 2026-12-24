//! Where a range's move takes its target's group back to in the write-ahead
//! stream (spec 6.1), and the point a move between databases keeps of it in
//! its source's until the target is open. The let-go and the open are two
//! commits in two databases, and the second can be lost: an open made with
//! no point known would leave writes already answered in neither database.

use super::*;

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
    point: Point,
}

enum Point {
    /// Moved home within its group by this switch. The row under the group's
    /// key in the source's database, where there is one, is then the
    /// group's own place from before the database count was raised, not a
    /// point a move kept. Its place at home passes no write of the range it
    /// did not commit: nothing is taken back, and the row is left as it is.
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
    // INTERIM(v32): in ha, a range whose open was lost after its take-back point was used is refused by name and held unserved, its writer group's stream stopped behind it, and it does not recover by itself; so is one moving to another database of its own group's, stopped after its let-go, where the group keeps no place in the stream there; ended by v32 taking the stream off the write path
    pub(super) fn read(
        client: &mut impl GenericClient,
        stream: Option<(&'a str, i64)>,
        (partition, target): (&str, u32),
        source: Source,
    ) -> Result<std::result::Result<Self, String>> {
        let Some((key, _)) = stream else {
            let point = Point::Home;
            return Ok(Ok(Self { stream, point }));
        };
        let point = match source {
            Source {
                let_go: true,
                home: true,
                ..
            // INTERIM(v32): the point is kept for the writer group, not for the range: in ha, where a range's open was lost after its own point was used, and another range moving from the same database to the same group is then stopped after its let-go, the first is opened at the other's place in the stream, and writes to it already answered between the two are taken by neither database; ended by a point each range keeps for itself
            } => stream_position(client, key)?.map(Point::Kept),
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
        Ok(point.map(|point| Self { stream, point }).ok_or_else(|| {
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
    /// switch may not make: never raised over one kept already, which
    /// another range's open may still owe, and never deleted here.
    pub(super) fn keep(&self, tx: &mut postgres::Transaction<'_>) -> Result<()> {
        let (Some((key, _)), Point::Fresh(at)) = (self.stream, &self.point) else {
            return Ok(());
        };
        let now = meridian_changes::now_ns();
        // No place in the stream: from before its first write.
        let (sequence, at_ns) = at.map_or((0, now), |at| (at.sequence as i64, at.at_ns));
        tx.execute(
            "INSERT INTO lake_write_ahead AS kept (stream, sequence, at_ns, committed_at_ns)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (stream) DO UPDATE SET sequence = EXCLUDED.sequence,
                at_ns = EXCLUDED.at_ns, committed_at_ns = EXCLUDED.committed_at_ns
              WHERE EXCLUDED.sequence < kept.sequence",
            &[&key, &sequence, &at_ns, &now],
        )
        .map_err(unavailable)?;
        Ok(())
    }

    /// `partition`'s target open, its take-back committed with it: the point
    /// kept in `source`, its source's database, deleted. Another range's
    /// open still owed then has none, and is refused by name.
    /// Under the source's row's lock and on the record's word, as every act
    /// on what is kept beside it; refused, the point stays, which takes a
    /// later open back further than it needs, never less.
    pub(super) fn used(&self, source: &PostgresStore, partition: &str, read: Option<&AsRead>) {
        let (Some((key, _)), Point::Fresh(_) | Point::Kept(_)) = (self.stream, &self.point) else {
            return;
        };
        let deleted = source.conn().and_then(|mut conn| {
            transaction::write(&mut conn, unavailable, |tx| {
                source.lock_as_read(tx, partition, read, None)?;
                tx.execute("DELETE FROM lake_write_ahead WHERE stream = $1", &[&key])
                    .map_err(unavailable)
            })
        });
        if let Err(failed) = deleted {
            tracing::warn!(partition, %failed, "a moved range's take-back point stays beside its pointer");
        }
    }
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
