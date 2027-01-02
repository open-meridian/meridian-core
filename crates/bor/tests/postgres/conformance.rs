//! S7's conformance clause: the shared store suite
//! (`meridian_changes::conformance`), on this store's database, with the
//! store's own writes through its hook.

use super::*;
use meridian_bor::decide::{set_attribute, Context};
use meridian_bor::store::Decided;
use meridian_changes::conformance::{self, Writes};

/// The book's write: a command acted on, an account's attribute set.
#[derive(Default)]
struct Hook {
    url: Option<Scratch>,
    writer: Option<Arc<PostgresStore>>,
    seen: u64,
    /// The time the last write's command was dated: what each change it
    /// committed carries (re-review R3).
    dated: i64,
}

impl Writes for Hook {
    fn names(&self) -> Vec<&'static str> {
        vec!["act"]
    }

    fn open(&mut self, application_name: &str) -> u64 {
        // A database of its own each time: its changes read from the start.
        self.seen = 0;
        let (url, _store) = isolated();
        let writer =
            PostgresStore::connect(&conformance::named(&url, application_name), 1).unwrap();
        let epoch = writer.adopt().unwrap();
        (self.url, self.writer) = (Some(url), Some(Arc::new(writer)));
        epoch
    }

    fn write(&mut self, name: &str) -> Result<(), String> {
        assert_eq!(name, "act", "no write {name}");
        let writer = self.writer.as_ref().expect("the writer is opened first");
        let account = unique("ACC-suite");
        let request = SetAccountAttributeRequest {
            account_id: account.clone(),
            attribute: Some(set_account_attribute_request::Attribute::WaitsForCompliance(false)),
            reason: "the shared suite".into(),
            idempotency_key: String::new(),
        };
        // Dated as the service dates a command it receives: the book's
        // change carries its command's time.
        let now = meridian_changes::now_ns();
        self.dated = now;
        let ctx = Context {
            acting_for: PERSON.into(),
            received_at_ns: now,
            committed_at_ns: now,
            ..Default::default()
        };
        Store::act(
            writer.as_ref(),
            &account,
            "",
            &format!("{account}-key"),
            &request.encode_to_vec(),
            &mut |book, head| {
                let made = set_attribute(book, head, &ctx, &request)?;
                Ok(Decided {
                    entry: made.entry,
                    book: made.book,
                    changes: made.changes,
                    reply: Vec::new(),
                })
            },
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
            .as_ref()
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
            .execute(
                "UPDATE book_partition_head SET generation = $1, epoch = $2
                  WHERE state = 'open' AND partition <> 'control'",
                &[&(token.generation as i32), &(token.epoch as i64)],
            )
            .unwrap();
    }

    fn changes(&mut self) -> Vec<(u64, i64)> {
        let url = self.url.as_ref().expect("the writer is opened first");
        let reader = PostgresStore::connect(url, 1).unwrap();
        let mut made = Vec::new();
        let mut last = self.seen;
        meridian_changes::catch_up(
            |after| reader.read_changes("P0", after, meridian_changes::PAGE_MOST),
            self.seen,
            |change| {
                last = change.sequence;
                made.push((change.epoch, change.committed_at_ns));
            },
        )
        .expect("the log reads");
        self.seen = last;
        // The time the hook dated the command, not merely a time: the
        // suite's own check, never 0, holds whatever the store carries
        // (re-review R3).
        for &(_, at_ns) in &made {
            assert_eq!(
                at_ns, self.dated,
                "the book's change carries a time other than its command's: {made:?}"
            );
        }
        made
    }
}

#[test]
fn the_store_passes_the_shared_suite() {
    // Migrated first: the suite runs on the store's own database as it serves.
    drop(store());
    conformance::suite(&url(), None, &mut Hook::default());
}

/// A store is not connected to a database that does not answer: its pool
/// keeps no session open for nothing, so it would be built all the same,
/// and the one session a store's connecting proves is what refuses it.
/// Nothing listens on port 1: the book's store is refused once the pool's own
/// wait for a session is over, no sooner, by the pool's words and the
/// attempt's.
#[test]
fn a_store_is_not_connected_to_a_database_that_refuses() {
    let asked = std::time::Instant::now();
    let refused = meridian_bor::PostgresStore::connect("postgres://nobody@127.0.0.1:1/none", 8)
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
    hook.write("act").expect("a change to read");
    let url = hook.url.as_ref().expect("opened").to_string();
    let log = PostgresStore::connect(&url, 2).unwrap();
    let partition: String = postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT partition FROM book_entry WHERE partition <> 'control' LIMIT 1",
            &[],
        )
        .unwrap()
        .get(0);
    conformance::a_read_not_answered_says_when_to_ask_again(
        meridian_clock::SystemClock,
        &url,
        ("book_entry", &partition),
        move |partition, after, most| Store::read_changes(&log, partition, after, most),
    );
}
