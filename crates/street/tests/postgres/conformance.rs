//! S7's conformance clause: the shared store suite
//! (`meridian_changes::conformance`), on this store's database, with the
//! store's own writes through its hook.

use super::*;
use meridian_changes::conformance::{self, Writes};

/// The street store's writes: a statement opened, and a holding recorded
/// on one opened before.
#[derive(Default)]
struct Hook {
    url: Option<Scratch>,
    writer: Option<PostgresStore>,
    statement: Option<Statement>,
    seen: i64,
}

impl Writes for Hook {
    fn names(&self) -> Vec<&'static str> {
        vec!["open", "record"]
    }

    fn open(&mut self, application_name: &str) -> u64 {
        // A database of its own each time: its changes read from the start.
        self.seen = 0;
        let (url, store) = isolated();
        let writer =
            PostgresStore::connect(&conformance::named(&url, application_name), 1).unwrap();
        let epoch = writer.adopt().unwrap();
        // Of an account of its own, so each record names it and is refused
        // only by the fence (an accountless statement takes its first row's).
        self.statement = Some(store.open(statement(&unique("ACC")), &at(NOW)).unwrap().0);
        (self.url, self.writer) = (Some(url), Some(writer));
        epoch
    }

    fn write(&mut self, name: &str) -> Result<(), String> {
        let writer = self.writer.as_ref().expect("the writer is opened first");
        let held = self.statement.as_ref().expect("the writer is opened first");
        let written = match name {
            "open" => writer.open(statement(""), &at(NOW)).map(|_| ()),
            "record" => writer
                .record(resolved(held, &unique("INS")), &at(NOW))
                .map(|_| ()),
            other => panic!("no write {other}"),
        };
        written.map_err(|refused| refused.to_string())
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
        conformance::captured_heads_to(url, &meridian_street::postgres::CHANGES, token);
    }

    fn changes(&mut self) -> Vec<(u64, i64)> {
        let url = self.url.as_ref().expect("the writer is opened first");
        conformance::captured_changes(url, &meridian_street::postgres::CHANGES, &mut self.seen)
    }
}

#[test]
fn the_store_passes_the_shared_suite() {
    // Migrated first: the suite runs on the store's own database as it serves.
    drop(store());
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    conformance::suite(
        &url,
        Some(&meridian_street::postgres::CHANGES),
        &mut Hook::default(),
    );
}

/// A store is not connected to a database that does not answer: its pool
/// keeps no session open for nothing, so it would be built all the same,
/// and the one session a store's connecting proves is what refuses it.
/// Nothing listens on port 1: the street's store is refused once the pool's own
/// wait for a session is over, no sooner, by the pool's words and the
/// attempt's.
#[test]
fn a_store_is_not_connected_to_a_database_that_refuses() {
    let asked = std::time::Instant::now();
    let refused = meridian_street::PostgresStore::connect("postgres://nobody@127.0.0.1:1/none", 8)
        .err()
        .expect("no session: no store");
    let waited = asked.elapsed().as_secs();
    assert!((25..=45).contains(&waited), "the pool's wait: {waited} s");
    let refused = refused.to_string();
    assert!(
        refused.contains("timed out waiting for connection"),
        "{refused}"
    );
    assert!(refused.contains("error connecting to server"), "{refused}");
}

/// A read of its changes the database cancels, or stops answering, is told
/// when to ask again, and its head meanwhile is answered.
#[test]
fn a_read_of_its_changes_not_answered_says_when_to_ask_again() {
    let mut hook = Hook::default();
    hook.open("refused-reads");
    hook.write("open").expect("a change to read");
    let url = hook.url.as_ref().expect("opened").to_string();
    let log = PostgresStore::connect(&url, 2).unwrap();
    conformance::a_read_not_answered_says_when_to_ask_again(
        meridian_clock::SystemClock,
        &url,
        ("street_change", "street"),
        move |partition, after, most| {
            meridian_changes::ChangeLog::read_changes(&log, partition, after, most)
        },
    );
}
