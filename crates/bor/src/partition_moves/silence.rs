//! The ownership record silent in one sweep, asked nothing more in it: each
//! ask of it waits out its bound, most under the lock every move takes, so
//! one asked for each partition would hold every move for as many bounds as
//! there are partitions, and outlast the time the loop looks again soon in
//! (M2 6.2). The lake's is its `silence`.

use meridian_changes::as_read::{self, WaitsFor};
use meridian_changes::seat::{silent, CONTROL_SILENT};
use meridian_changes::serving::is_silence;

use super::*;

/// Whether the record did not answer one sweep. The next asks it again.
#[derive(Default)]
pub(crate) struct Silent {
    pub(crate) record: bool,
    /// How it is asked whether it answers at all.
    open: Option<Arc<OpenRecord>>,
}

impl Silent {
    /// One sweep's, of the record `open` opens.
    pub(super) fn of(open: Option<&Arc<OpenRecord>>) -> Self {
        Self {
            record: false,
            open: open.cloned(),
        }
    }

    /// What `ask` reads of the record alone: refused with nothing asked
    /// where it did not answer before, and it is not asked again after this
    /// where this is a silence ([`is_silence`]). A refusal that is an answer
    /// stands for itself; and so does one of an ask that waited for a row,
    /// where the record then answers one that waits for none.
    pub(super) fn ask_record<T>(
        &mut self,
        waits: WaitsFor,
        ask: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.asked(is_silence, waits, ask)
    }

    /// [`Self::ask_record`] of what asks the book's databases too: silent by
    /// the record's own words alone, as one of theirs says nothing of it.
    pub(crate) fn ask_by_record<T>(
        &mut self,
        waits: WaitsFor,
        ask: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.asked(|words| words.contains(CONTROL_SILENT), waits, ask)
    }

    fn asked<T>(
        &mut self,
        is_silent: impl FnOnce(&str) -> bool,
        waits: WaitsFor,
        ask: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if self.record {
            return Err(StoreError::Unavailable(silent(
                "it did not answer this sweep, and the next asks it",
            )));
        }
        let answered = ask();
        if let Err(StoreError::Unavailable(words) | StoreError::RecordUnread(words)) = &answered {
            self.record =
                is_silent(words) && !as_read::held_there(self.open.as_ref(), waits, words);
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
            let _ = sweep.ask_record(WaitsFor::Nothing, || {
                refused(&format!("db error [sqlstate {state}]"))
            });
            assert!(sweep.record, "{state}");
            let after = sweep.ask_record(WaitsFor::Nothing, || -> Result<()> {
                panic!("asked again")
            });
            assert!(format!("{after:?}").contains(CONTROL_SILENT), "{after:?}");
        }
        let mut sweep = Silent::default();
        for words in ["db error [sqlstate 42501]", "a row of P3 did not read"] {
            let _ = sweep.ask_record(WaitsFor::Nothing, || refused(words));
            assert!(!sweep.record, "{words}");
        }
        assert!(sweep.ask_record(WaitsFor::Nothing, || Ok(())).is_ok());
    }

    /// An ask that waits for a row and ran out of its time is told from the
    /// record's silence by one more; one refused its session waited for none.
    #[test]
    fn only_an_ask_that_ran_out_of_its_time_is_followed_by_another() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (words, more) in [
            ("no session within its bound", 0),
            ("not answered within 750 ms", 1),
        ] {
            let opened = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&opened);
            let open: Arc<OpenRecord> = Arc::new(move || {
                counted.fetch_add(1, Ordering::SeqCst);
                Err("none".into())
            });
            let mut sweep = Silent::of(Some(&open));
            let _ = sweep.ask_by_record(WaitsFor::ARow, || refused(&silent(words)));
            assert!(sweep.record, "{words}");
            assert_eq!(opened.load(Ordering::SeqCst), more, "{words}");
        }
    }

    /// One of the book's databases silent is not the record's silence: the
    /// partitions of the others are still swept.
    #[test]
    fn a_silent_database_is_not_a_silent_record() {
        let mut sweep = Silent::default();
        let _ = sweep.ask_by_record(WaitsFor::Nothing, || {
            refused("the book's database 1 [sqlstate 08006]")
        });
        assert!(sweep.ask_by_record(WaitsFor::Nothing, || Ok(())).is_ok());
        let _ = sweep.ask_by_record(WaitsFor::Nothing, || refused(&silent("no route to host")));
        assert!(sweep.ask_by_record(WaitsFor::Nothing, || Ok(())).is_err());
    }
}
