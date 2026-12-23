//! What a writer's look at its database's timeline compares with (M2 4.6).
//! Group 0 keeps the database's identity on the control head, always the
//! same one. A group past the first keeps it on the first open head it owns
//! there, which a move or a raised partition count changes: a head that
//! comes first may keep none. That is a first sight of the database only
//! where nothing else says what this group knew it by.

use super::*;

impl PostgresStore {
    /// The epoch this writer holds `anchor`'s head at, for its look: the
    /// record's token for that item where it holds one above its seat's --
    /// a partition moved into its group, opened under the token its move's
    /// switch gave it (M2 2.3, 4.2 step 5) -- as its commits compare it
    /// (3.3), else its seat's. A head at that token is this writer's own,
    /// never another's (PR CI 50963125803: group 1's writer stepped down on
    /// "the store's epoch is 34, another writer's" at the look after it
    /// opened P0, the first head it owned).
    pub(super) fn looks_at(&self, anchor: &str) -> u64 {
        self.fence.token_of(anchor).epoch
    }

    /// The identity this group last knew its database by, where that is not
    /// the one it has now: the one `anchor` keeps; where it keeps none, one
    /// another open head the group owns here keeps; and where none does, the
    /// one this process last settled on. A stale one costs a raise more,
    /// which is safe; one passed over would lose the raise that tells
    /// followers what the new timeline does not hold. None where `anchor`
    /// is not held at this writer's token, or on a server in recovery.
    pub(super) fn timeline_left(
        &self,
        client: &mut impl GenericClient,
        anchor: &str,
    ) -> Result<Option<String>> {
        let now = meridian_changes::timeline::database_identity(client).map_err(unavailable)?;
        if now.is_empty() {
            return Ok(None);
        }
        let heads = client
            .query(
                "SELECT partition, writer_group, epoch, database_identity
                   FROM book_partition_head WHERE state = 'open' ORDER BY partition",
                &[],
            )
            .map_err(unavailable)?;
        let Some(held) = heads.iter().find(|head| {
            head.get::<_, &str>(0) == anchor
                && head.get::<_, i64>(2) as u64 == self.looks_at(anchor)
        }) else {
            return Ok(None);
        };
        let kept: String = held.get(3);
        if !kept.is_empty() {
            return Ok(Some(kept).filter(|kept| *kept != now));
        }
        Ok(heads
            .iter()
            .filter(|head| owned_in_row(self.groups, head))
            .map(|head| head.get::<_, String>(3))
            .chain(self.watch.held_to())
            .find(|kept| !kept.is_empty() && *kept != now))
    }

    /// `anchor`'s head, held at this writer's token, made to keep `left`
    /// ([`Self::timeline_left`]), for the look in `tx` to follow the
    /// timeline from: it raises, and keeps the identity now, or neither.
    pub(super) fn follow_from_left(
        &self,
        tx: &mut Transaction<'_>,
        anchor: &str,
        left: &str,
    ) -> Result<()> {
        tx.execute(
            "UPDATE book_partition_head SET database_identity = $2
              WHERE partition = $1 AND epoch = $3",
            &[&anchor, &left, &(self.looks_at(anchor) as i64)],
        )
        .map_err(unavailable)?;
        Ok(())
    }
}
