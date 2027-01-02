//! S7's conformance clause: the shared store suite
//! (`meridian_changes::conformance`), on this store's database, with the
//! store's own writes through its hook.

use super::*;
use meridian_changes::conformance::{self, Writes};
use meridian_domain::v1::{
    CalendarRecord, DateRuleVersion, LicenceList, SecurityTemplate, VenueRecord,
};

/// The instrument store's writes: a record minted, and each reference
/// record it keeps (review A1 F1).
#[derive(Default)]
struct Hook {
    url: Option<Scratch>,
    writer: Option<PostgresStore>,
    seen: i64,
    n: i64,
}

impl Hook {
    fn writer(&self) -> &PostgresStore {
        self.writer.as_ref().expect("the writer is opened first")
    }
}

impl Writes for Hook {
    fn names(&self) -> Vec<&'static str> {
        vec![
            "mint",
            "keep_template",
            "keep_licence_list",
            "keep_venue",
            "keep_calendar",
            "keep_date_rule",
        ]
    }

    fn open(&mut self, application_name: &str) -> u64 {
        // A database of its own each time: its changes read from the start.
        self.seen = 0;
        let base = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
        let url = Scratch::schema(&base, &unique("ins_suite").replace('-', "_").to_lowercase());
        PostgresStore::connect(&url, 1)
            .unwrap()
            .migrate(&meridian_clock::SystemClock)
            .expect("could not create the schema");
        let writer =
            PostgresStore::connect(&conformance::named(&url, application_name), 1).unwrap();
        let epoch = writer.adopt().unwrap();
        (self.url, self.writer) = (Some(url), Some(writer));
        epoch
    }

    fn write(&mut self, name: &str) -> Result<(), String> {
        self.n += 1;
        let (n, tag) = (self.n, unique("suite"));
        let writer = self.writer();
        let kept = match name {
            "mint" => {
                let id = unique("LCL");
                let key = IdentifierSet::new([asked("symbol", &tag, "snaptrade")]).key();
                writer
                    .mint(
                        record(&id, vec![identifier("symbol", &tag, "snaptrade", 0)]),
                        &key,
                        entry(&id, 1, "mint"),
                    )
                    .map(|_| true)
            }
            "keep_template" => writer.keep_template(
                &SecurityTemplate {
                    template_id: format!("TPL-{tag}"),
                    template_version: "1".into(),
                    name: "a template".into(),
                    ..Default::default()
                },
                n,
            ),
            "keep_licence_list" => writer.keep_licence_list(
                &LicenceList {
                    version: n,
                    schemes: vec!["figi".into()],
                    ..Default::default()
                },
                n,
            ),
            "keep_venue" => writer.keep_venue(
                &VenueRecord {
                    venue_id: format!("VEN-{tag}"),
                    name: "a venue".into(),
                    version: 1,
                    ..Default::default()
                },
                n,
            ),
            "keep_calendar" => writer.keep_calendar(
                &CalendarRecord {
                    calendar_id: format!("CAL-{tag}"),
                    name: "a calendar".into(),
                    version: 1,
                    ..Default::default()
                },
                n,
            ),
            "keep_date_rule" => writer.keep_date_rule(
                &DateRuleVersion {
                    kind: meridian_pb::v1::DateRuleKind::Settlement as i32,
                    subject: tag,
                    version: 1,
                    ..Default::default()
                },
                n,
            ),
            other => panic!("no write {other}"),
        };
        match kept {
            Ok(true) => Ok(()),
            Ok(false) => Err(format!("{name} kept nothing")),
            Err(refused) => Err(refused.to_string()),
        }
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
        conformance::captured_heads_to(url, &meridian_instrument::postgres::CHANGES, token);
    }

    fn changes(&mut self) -> Vec<(u64, i64)> {
        let url = self.url.as_ref().expect("the writer is opened first");
        conformance::captured_changes(url, &meridian_instrument::postgres::CHANGES, &mut self.seen)
    }
}

#[test]
fn the_store_passes_the_shared_suite() {
    // Migrated first: the suite runs on the store's own database as it serves.
    drop(store());
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    conformance::suite(
        &url,
        Some(&meridian_instrument::postgres::CHANGES),
        &mut Hook::default(),
    );
}

/// A read of its changes the database cancels, or stops answering, is told
/// when to ask again, and its head meanwhile is answered.
#[test]
fn a_read_of_its_changes_not_answered_says_when_to_ask_again() {
    let mut hook = Hook::default();
    hook.open("refused-reads");
    hook.write("mint").expect("a change to read");
    let url = hook.url.as_ref().expect("opened").to_string();
    let log = PostgresStore::connect(&url, 2).unwrap();
    conformance::a_read_not_answered_says_when_to_ask_again(
        meridian_clock::SystemClock,
        &url,
        ("instrument_change", "instrument"),
        move |partition, after, most| {
            meridian_changes::ChangeLog::read_changes(&log, partition, after, most)
        },
    );
}
