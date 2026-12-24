//! A range's open under the ownership record's token, as the book's open
//! is (M2 4.2 step 5; 3.3, lower: no head brought down; DL 2026-12-20,
//! ruling A): only a row let go at or below the token is opened; one opened
//! already under it is answered as it is, and nothing is written.

use super::*;

/// How a range's row here, read under its lock, stands to an open under
/// the record's token.
pub(super) enum Stands {
    /// None here, or let go at or below the token: opened by this open.
    Opens,
    /// Opened already under this token, naming the group, at or past the
    /// close: by the mover of its group, a mover deposed meanwhile, or the
    /// next one's sweep. Answered as done, nothing written.
    Opened,
    /// Not at the close: the sequence it is held at (0 where no row is).
    Short(u64),
}

/// `partition`'s row here, as `held` read it under its lock (generation,
/// epoch, state, writer group, head), against an open for writer group
/// `group` at `closing` under the record's token `mine`. Held above the
/// token: refused as fenced, nothing changed (3.3, lower). Open under
/// another token or group, or short of the close: refused, nothing
/// changed -- never taken back to the close over rows written under it.
pub(super) fn stands(
    held: Option<&postgres::Row>,
    partition: &str,
    closing: u64,
    group: u32,
    mine: meridian_changes::token::Token,
) -> Result<Stands> {
    let Some(row) = held else {
        return Ok(Stands::Short(0));
    };
    let head = meridian_changes::captured::stored(row.get(0), row.get(1));
    if head > mine {
        return Err(meridian_changes::Fenced { mine, head }.into());
    }
    // Let go at the close, by the copy's last commit here: the database
    // keeps its commits in order, so with that one every row before it.
    // Anywhere else, a failover lost the end of the copy (4.2 step 5; 4.6).
    // Open below the token at the close: the let-go alone was lost.
    let at = row.get::<_, i64>(4).max(0) as u64;
    if row.get::<_, &str>(2) == meridian_changes::moves::LET_GO || (head < mine && at < closing) {
        return Ok(if at == closing {
            Stands::Opens
        } else {
            Stands::Short(at)
        });
    }
    if head < mine && at == closing {
        return Ok(Stands::Opens);
    }
    if head == mine
        && row.get::<_, Option<i32>>(3) == Some(group as i32)
        && row.get::<_, i64>(4) >= closing as i64
    {
        return Ok(Stands::Opened);
    }
    Err(StoreError::Unavailable(format!(
        "range {partition} is open here at {head}, not let go by a move: not opened again under \
         {mine} for writer group {group}"
    )))
}

impl PostgresStore {
    /// This database, as this store's messages name it.
    pub(crate) fn named_here(&self) -> String {
        format!("lake database {}", self.database)
    }

    /// Range `partition` held here at `holds`, not at the sequence `closed`
    /// its move's source closed at: held unserved, naming both, until the
    /// record is asked again before a write and the range is found at its
    /// close (M2 4.2 step 5; [`PostgresStore::ask_held`]).
    pub(in crate::postgres) fn not_at_the_close(
        &self,
        partition: &str,
        closed: u64,
        holds: u64,
    ) -> StoreError {
        let words = meridian_changes::assignment::not_the_close(
            partition,
            &self.named_here(),
            closed,
            holds,
        );
        self.fence
            .hold_as_recorded(partition, self.with_its_stream(words.clone()), true);
        StoreError::Unserved(words)
    }

    /// Each item of the take `by` whose open row here is behind the
    /// sequence its last move closed at, which this writer's raise passed
    /// by, or that has no row here, held unserved and named with both (M2
    /// 4.2 step 5).
    pub(in crate::postgres) fn hold_short(
        &self,
        client: &mut impl GenericClient,
        by: &meridian_changes::TookOver,
    ) -> Result<()> {
        let moved: Vec<&str> = by
            .items
            .iter()
            .filter(|held| held.assigned.closed_sequence.is_some())
            .map(|held| held.item.as_str())
            .filter(|item| !by.lives_elsewhere(item, self.database))
            .collect();
        if moved.is_empty() {
            return Ok(());
        }
        let held: BTreeMap<String, (i64, bool)> = client
            .query(
                "SELECT dataset, head, state = 'open' FROM lake_partition
                  WHERE dataset = ANY($1)",
                &[&moved],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), (row.get(1), row.get(2))))
            .collect();
        for partition in moved {
            let words = match held.get(partition) {
                Some((_, false)) => None,
                Some((head, true)) => {
                    by.short_of_close(partition, &self.named_here(), (*head).max(0) as u64)
                }
                // Its row lost, whatever it closed at: copied again, never
                // begun again here ([`Self::not_at_the_close`]).
                None => by.closed_at(partition).map(|closed| {
                    let here = self.named_here();
                    meridian_changes::assignment::not_the_close(partition, &here, closed, 0)
                }),
            };
            if let Some(words) = words {
                tracing::warn!(partition, %words, "a range is behind its last move's close");
                self.fence
                    .hold_as_recorded(partition, self.with_its_stream(words), true);
            }
        }
        Ok(())
    }

    /// `partition` opened here for writer group `group`: served by this
    /// writer (M2 4.2 step 5), which holds the range's token where it is
    /// its own group's (2.3: a token per item; DL 2026-12-20, ruling A),
    /// as the book's does.
    pub(super) fn opened_here(
        &self,
        partition: &str,
        group: u32,
        token: Option<meridian_changes::token::Token>,
    ) {
        if let Some(token) = token.filter(|_| group == self.groups.mine()) {
            self.fence.learn(partition, token, Some(self.database));
        }
        self.serve([partition]);
    }
}
