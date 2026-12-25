//! An open row of a range in a database the record does not name, let go
//! there once the range is open where it does (M2 4.2, Crashes; I8).

use meridian_clock::Deadline;

use meridian_changes::as_read::AsRead;
use meridian_changes::back_open::{Held, Stray};

use super::*;

impl PostgresStore {
    /// What `decide` makes of `partition`'s row here, open where the record
    /// `read` names another database: under its lock, once the record is
    /// asked again, what it reads of the others answered by the time given
    /// it. An earlier source is let go as a move toward another database
    /// leaves it: naming the group the record does, its latest versions the
    /// named database's to keep. A mismatch changes nothing here, and is
    /// given to `hold` while the lock is held.
    pub(crate) fn settle_stray(
        &self,
        partition: &str,
        read: &AsRead,
        decide: impl FnOnce(&Held, Deadline) -> Result<Option<Stray>>,
        hold: impl FnOnce(&str),
    ) -> Result<Option<Stray>> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let locked = self.lock_as_read("lake.look.stray", tx, partition, Some(read), None)?;
            let tip = range_tip_of(&mut **tx, partition)?;
            let Some((held, tip)) = locked.held.zip(tip).filter(|(held, _)| !held.let_go) else {
                // Let go by another act since it was listed.
                tx.undo();
                return Ok(None);
            };
            let decided = decide(&tip.held_in(&self.named_here(), held.token), locked.by)?;
            if let Some(Stray::LetGo) = decided {
                let dataset = crate::range::dataset_of(partition);
                tx.execute(
                    "DELETE FROM lake_latest WHERE dataset = $1 AND partition = $2",
                    &[&dataset, &partition],
                )
                .and_then(|_| {
                    tx.execute(
                        "UPDATE lake_partition SET writer_group = $2, state = 'let-go'
                          WHERE dataset = $1",
                        &[&partition, &(read.row().writer_group as i32)],
                    )
                })
                .map_err(unavailable)?;
                return Ok(decided);
            }
            if let Some(Stray::Mismatch(words)) = &decided {
                // Read for longer than the lock is held, it is not held now.
                tx.batch_execute("").map_err(unavailable)?;
                hold(words);
            }
            tx.undo();
            Ok(decided)
        })
    }

    /// The first sequence of `partition`'s own rows here, none where it
    /// keeps none: past 1 once retention removed what came before.
    pub(crate) fn first_kept(&self, partition: &str) -> Result<Option<u64>> {
        let first: Option<i64> = self
            .conn()?
            .query_one(
                "SELECT min(sequence) FROM lake_row WHERE partition = $1 AND dataset = $2",
                &[&partition, &crate::range::dataset_of(partition)],
            )
            .map_err(unavailable)?
            .get(0);
        Ok(first.map(|first| first.max(0) as u64))
    }

    /// The digest of `partition`'s rows here past `after` up to `upto`, as
    /// a move compares two databases' ([`range_digest`]), however many.
    pub(crate) fn digest_between(
        &self,
        partition: &str,
        after: u64,
        upto: u64,
    ) -> Result<(i64, Vec<u8>)> {
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            range_digest(&mut **tx, partition, after, upto)
        })
    }
}
