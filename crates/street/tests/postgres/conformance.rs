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
