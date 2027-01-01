//! S7's conformance clause: the shared store suite
//! (`meridian_changes::conformance`), on this store's database, with the
//! store's own writes through its hook.

use super::*;
use meridian_changes::conformance::{self, Writes};

/// The lake's write: a batch recorded to a dataset it holds.
#[derive(Default)]
struct Hook {
    url: Option<Scratch>,
    writer: Option<PostgresStore>,
    dataset: String,
    subject: String,
    seen: u64,
    n: i64,
    /// The time the last write was recorded at: what each change it
    /// committed carries (re-review R3).
    dated: i64,
}

impl Writes for Hook {
    fn names(&self) -> Vec<&'static str> {
        vec!["record"]
    }

    fn open(&mut self, application_name: &str) -> u64 {
        // A database of its own each time: its changes read from the start.
        self.seen = 0;
        let (url, _store) = isolated("lake-suite");
        let writer =
            PostgresStore::connect(&conformance::named(&url, application_name), 1).unwrap();
        let epoch = writer.adopt().unwrap();
        self.dataset = unique("coinbase-1:daily");
        self.subject = unique("LCL-BTC");
        (self.url, self.writer) = (Some(url), Some(writer));
        epoch
    }

    fn write(&mut self, name: &str) -> Result<(), String> {
        assert_eq!(name, "record", "no write {name}");
        self.n += 1;
        self.dated = 10 * self.n;
        let writer = self.writer.as_ref().expect("the writer is opened first");
        writer
            .record(
                &self.dataset,
                vec![close(
                    &self.dataset,
                    &format!("row-{}", self.n),
                    &self.subject,
                    &format!("2026-10-{:02}", self.n),
                    self.n,
                )],
                self.dated,
            )
            .map(|_| ())
            .map_err(|refused| refused.to_string())
    }

    fn take_over(&mut self) -> u64 {
        let url = self.url.as_ref().expect("the writer is opened first");
        PostgresStore::connect(url, 1)
            .unwrap()
            .take_over(&meridian_changes::TookOver::unnamed("the shared suite"))
            .unwrap()
    }

    fn writer_takes(&mut self, token: meridian_changes::token::Token) -> Result<u64, String> {
        self.writer
            .as_ref()
            .expect("the writer is opened first")
            .take_over(&conformance::seated(token))
            .map_err(|refused| refused.to_string())
    }

    fn another_takes(&mut self, token: meridian_changes::token::Token) -> Result<u64, String> {
        let url = self.url.as_ref().expect("the writer is opened first");
        PostgresStore::connect(url, 1)
            .unwrap()
            .take_over(&conformance::seated(token))
            .map_err(|refused| refused.to_string())
    }

    fn heads_to(&mut self, token: meridian_changes::token::Token) {
        let url = self.url.as_ref().expect("the writer is opened first");
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .batch_execute(&format!(
                "UPDATE lake_change_head SET generation = {g}, epoch = {e};
                 UPDATE lake_partition SET generation = {g}, epoch = {e} WHERE state = 'open';
                 UPDATE lake_writer_group SET generation = {g}, epoch = {e}",
                g = token.generation,
                e = token.epoch
            ))
            .unwrap();
    }

    fn changes(&mut self) -> Vec<(u64, i64)> {
        let url = self.url.as_ref().expect("the writer is opened first");
        let reader = PostgresStore::connect(url, 1).unwrap();
        let mut made = Vec::new();
        let mut last = self.seen;
        let read = meridian_changes::catch_up(
            |after| reader.read_changes(&self.dataset, after, meridian_changes::PAGE_MOST),
            self.seen,
            |change| {
                last = change.sequence;
                made.push((change.epoch, change.committed_at_ns));
            },
        );
        // A dataset nothing was recorded to yet has no partition to read.
        if let Err(failed) = read {
            assert_eq!(self.seen, 0, "the log reads: {failed}");
        }
        self.seen = last;
        // The time the hook recorded at, not merely a time: the suite's own
        // check, never 0, holds whatever the store carries (re-review R3).
        for &(_, at_ns) in &made {
            assert_eq!(
                at_ns, self.dated,
                "the lake's change carries a time other than its write's: {made:?}"
            );
        }
        made
    }
}

#[test]
fn the_store_passes_the_shared_suite() {
    // Migrated first: the suite runs on the store's own database as it serves.
    drop(store());
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    conformance::suite(&url, None, &mut Hook::default());
}

/// A read of its changes the database cancels, or stops answering, is told
/// when to ask again, and its head meanwhile is answered.
#[test]
fn a_read_of_its_changes_not_answered_says_when_to_ask_again() {
    let mut hook = Hook::default();
    hook.open("refused-reads");
    hook.write("record").expect("a change to read");
    let url = hook.url.as_ref().expect("opened").to_string();
    let log = PostgresStore::connect(&url, 2).unwrap();
    let partition = hook.dataset.clone();
    conformance::a_read_not_answered_says_when_to_ask_again(
        meridian_clock::SystemClock,
        &url,
        ("lake_row", &partition),
        move |partition, after, most| Store::read_changes(&log, partition, after, most),
    );
}
