//! What did not answer in one sweep, asked nothing more in it: a sweep holds
//! the lock every move takes, and each ask of a silent database waits out
//! its bound, so one asked of each range would hold every move for as many
//! bounds as there are ranges (M2 6.2; DL 2026-12-25 02:12, 4, and 03:56, 1).

use super::*;

/// The lake's databases, by number, and the ownership record, that did not
/// answer in one sweep. The next asks them again.
#[derive(Default)]
pub(super) struct Silent {
    pub(super) databases: BTreeSet<usize>,
    pub(super) record: bool,
}

impl Silent {
    /// Whether database `d` did not answer.
    pub(super) fn holds(&self, d: usize) -> bool {
        self.databases.contains(&d)
    }

    /// What `ask` reads in `store`, database `d`: refused with nothing asked
    /// where it did not answer before, and it is not asked again after this.
    pub(super) fn ask<T>(
        &mut self,
        d: usize,
        store: &PostgresStore,
        ask: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if self.holds(d) {
            return Err(StoreError::Unavailable(format!(
                "{} did not answer this sweep: the next asks it",
                store.named_here()
            )));
        }
        let answered = ask();
        if answered.is_err() {
            self.databases.insert(d);
        }
        answered
    }

    /// What `ask` reads or does by the record: [`Self::ask`]'s, only where
    /// its refusal is the record's own silence. One range's refusal by it is
    /// an answer: a row locked there ([`ROW_LOCKED`]), and a change whose
    /// read-back it answered ([`read_back`]), among them.
    ///
    /// [`ROW_LOCKED`]: meridian_changes::as_read::ROW_LOCKED
    /// [`read_back`]: assignment::read_back
    pub(super) fn ask_record<T>(&mut self, ask: impl FnOnce() -> Result<T>) -> Result<T> {
        use meridian_changes::seat::{silent, CONTROL_SILENT};
        if self.record {
            return Err(StoreError::Unavailable(silent(
                "it did not answer this sweep, and the next asks it",
            )));
        }
        let answered = ask();
        if let Err(StoreError::Unavailable(words) | StoreError::RecordUnread(words)) = &answered {
            self.record = words.contains(CONTROL_SILENT) && !assignment::read_back(words);
            if self.record {
                tracing::warn!(%words, "the ownership record did not answer: this sweep asks it no more, and the next asks it");
            }
        }
        answered
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A change's ask that ran out of its time, its read-back refused for a
    /// right its login lacks, is answered: the next range is asked of.
    /// Refused unread, the record is silent for the sweep.
    #[test]
    fn a_read_back_refused_for_a_right_ends_no_sweep() {
        let ran_out = meridian_changes::seat::silent("not answered within 750 ms");
        let unread = "not known whether it landed: the read-back failed";
        for (why, falls) in [
            (
                "permission denied for function ownership_item_now [sqlstate 42501]",
                false,
            ),
            ("no route to host [sqlstate 08001]", true),
        ] {
            let mut sweep = Silent::default();
            let words = format!("{ran_out}; {unread}: {why}");
            let _ = sweep.ask_record(|| Err::<(), _>(StoreError::Unavailable(words)));
            assert_eq!(sweep.record, falls, "{why}");
        }
    }
}
