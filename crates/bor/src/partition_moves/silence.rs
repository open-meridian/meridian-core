//! The ownership record silent in one sweep, asked nothing more in it: each
//! ask of it waits out its bound, most under the lock every move takes, so
//! one asked for each partition would hold every move for as many bounds as
//! there are partitions, and outlast the time the loop looks again soon in
//! (M2 6.2). The lake's is its `silence`.

use meridian_changes::seat::{silent, CONTROL_SILENT};
use meridian_changes::serving::is_silence;

use super::*;

/// Whether the record did not answer one sweep. The next asks it again.
#[derive(Default)]
pub(super) struct Silent {
    pub(super) record: bool,
}

impl Silent {
    /// What `ask` reads of the record alone: refused with nothing asked
    /// where it did not answer before, and it is not asked again after this
    /// where this is a silence ([`is_silence`]). A refusal that is an answer
    /// stands for itself.
    pub(super) fn ask_record<T>(&mut self, ask: impl FnOnce() -> Result<T>) -> Result<T> {
        self.asked(is_silence, ask)
    }

    /// [`Self::ask_record`] of what asks the book's databases too: silent by
    /// the record's own words alone, as one of theirs says nothing of it.
    pub(super) fn ask_by_record<T>(&mut self, ask: impl FnOnce() -> Result<T>) -> Result<T> {
        self.asked(|words| words.contains(CONTROL_SILENT), ask)
    }

    fn asked<T>(
        &mut self,
        is_silent: impl FnOnce(&str) -> bool,
        ask: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if self.record {
            return Err(StoreError::Unavailable(silent(
                "it did not answer this sweep, and the next asks it",
            )));
        }
        let answered = ask();
        if let Err(StoreError::Unavailable(words) | StoreError::RecordUnread(words)) = &answered {
            self.record = is_silent(words);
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

    fn refused(words: &str) -> Result<()> {
        Err(StoreError::Unavailable(words.into()))
    }

    /// Silent, the record is asked nothing more; an answer that refuses, or
    /// a row that does not read, ends no ask after it.
    #[test]
    fn a_silent_record_is_asked_once_and_one_that_refuses_again() {
        for state in ["08006", "57P01", "57P02", "57P03"] {
            let mut sweep = Silent::default();
            let _ = sweep.ask_record(|| refused(&format!("db error [sqlstate {state}]")));
            assert!(sweep.record, "{state}");
            let after = sweep.ask_record(|| -> Result<()> { panic!("asked again") });
            assert!(format!("{after:?}").contains(CONTROL_SILENT), "{after:?}");
        }
        let mut sweep = Silent::default();
        for words in ["db error [sqlstate 42501]", "a row of P3 did not read"] {
            let _ = sweep.ask_record(|| refused(words));
            assert!(!sweep.record, "{words}");
        }
        assert!(sweep.ask_record(|| Ok(())).is_ok());
    }

    /// One of the book's databases silent is not the record's silence: the
    /// partitions of the others are still swept.
    #[test]
    fn a_silent_database_is_not_a_silent_record() {
        let mut sweep = Silent::default();
        let _ = sweep.ask_by_record(|| refused("the book's database 1 [sqlstate 08006]"));
        assert!(sweep.ask_by_record(|| Ok(())).is_ok());
        let _ = sweep.ask_by_record(|| refused(&silent("no route to host")));
        assert!(sweep.ask_by_record(|| Ok(())).is_err());
    }
}
