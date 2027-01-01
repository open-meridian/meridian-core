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
    /// How the record is asked whether it answers at all.
    open: Option<Arc<OpenRecord>>,
}

impl Silent {
    /// One sweep's, of the record `open` opens.
    pub(super) fn of(open: Option<&Arc<OpenRecord>>) -> Self {
        Self {
            open: open.cloned(),
            ..Self::default()
        }
    }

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
    /// an answer; and so is that of an ask that waited for a row, where the
    /// record then answers one that waits for none.
    pub(super) fn ask_record<T>(
        &mut self,
        waits: WaitsFor,
        ask: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        use meridian_changes::seat::{silent, CONTROL_SILENT};
        if self.record {
            return Err(StoreError::Unavailable(silent(
                "it did not answer this sweep, and the next asks it",
            )));
        }
        let answered = ask();
        if let Err(StoreError::Unavailable(words) | StoreError::RecordUnread(words)) = &answered {
            let answers = || self.open.as_ref().is_some_and(as_read::answers);
            self.record =
                words.contains(CONTROL_SILENT) && (waits == WaitsFor::Nothing || !answers());
            if self.record {
                tracing::warn!(%words, "the ownership record did not answer: this sweep asks it no more, and the next asks it");
            }
        }
        answered
    }
}
