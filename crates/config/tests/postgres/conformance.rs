//! S7's conformance clause: the shared store suite
//! (`meridian_changes::conformance`), on this store's database, with the
//! store's own writes through its hook.

use super::*;
use meridian_changes::conformance::{self, Writes};
use meridian_domain::v1::{PluginPull, PullAcknowledgement};
use meridian_pb::v1::{Catalogue, DatasetDeclaration};

/// Launches begun and versions recorded when the writer opens, for the
/// writes that change one: each call ends or retires its own (the suite
/// runs each write at most four times on one database: by the writer, and
/// once it is deposed; and T17's equal, higher, after a refused take, and
/// under an old generation).
const HELD: usize = 4;

/// The configuration store's writes: an account kept, and the launch and
/// catalogue writes review A1 F1 found outside `write_named`.
#[derive(Default)]
struct Hook {
    url: Option<Scratch>,
    writer: Option<PostgresStore>,
    seen: i64,
    n: std::collections::HashMap<String, usize>,
}

impl Hook {
    fn writer(&self) -> &PostgresStore {
        self.writer.as_ref().expect("the writer is opened first")
    }
}

fn author() -> Author {
    Author {
        by: "local|ada".into(),
        delegation: String::new(),
        client: String::new(),
        note: "the shared suite".into(),
        prepared_call_id: String::new(),
    }
}

impl Writes for Hook {
    fn names(&self) -> Vec<&'static str> {
        vec![
            "put_account",
            "begin_launch",
            "end_live",
            "acknowledge_pull",
            "retire_plugin_version",
            "record_catalogue",
        ]
    }

    fn open(&mut self, application_name: &str) -> u64 {
        // A database of its own each time: its changes read from the start,
        // its launches and versions held anew.
        self.seen = 0;
        self.n.clear();
        let (url, store) = store_at("suite");
        assert!(store
            .record_plugin_version(&version("snaptrade", "0.1.0"))
            .unwrap());
        assert!(store.begin_launch(&launch("kept-live"), "").unwrap());
        for n in 0..HELD {
            assert!(store
                .record_plugin_version(&version("snaptrade", &format!("0.2.{n}")))
                .unwrap());
            assert!(store
                .begin_launch(&launch(&format!("held-{n}")), "")
                .unwrap());
        }
        let writer =
            PostgresStore::connect(&conformance::named(&url, application_name), 1).unwrap();
        let epoch = writer.adopt().unwrap();
        (self.url, self.writer) = (Some(url), Some(writer));
        epoch
    }

    fn write(&mut self, name: &str) -> Result<(), String> {
        let held = self.n.entry(name.to_string()).or_default();
        let n = *held;
        *held += 1;
        let tag = format!("{}-{n}", unique());
        let writer = self.writer();
        let kept = match name {
            "put_account" => writer
                .put_account(&AccountRecord {
                    account_id: format!("ACC-{tag}"),
                    name: tag.clone(),
                    state: AccountState::Open as i32,
                    created_at_ns: 7,
                    ..AccountRecord::default()
                })
                .map(|_| true),
            "begin_launch" => writer.begin_launch(&launch(&format!("suite-{tag}")), ""),
            "end_live" => writer
                .end_launch(
                    &format!("held-{n}"),
                    &Ending {
                        prepared_call_id: Default::default(),
                        state: PluginLaunchState::Stopped,
                        by: "local|ada".into(),
                        delegation: String::new(),
                        client: String::new(),
                        note: "the shared suite".into(),
                        at_ns: 3,
                        failure: String::new(),
                    },
                )
                .map(|ended| ended.is_some()),
            "acknowledge_pull" => writer
                .acknowledge_pull(
                    "kept-live",
                    &PullAcknowledgement {
                        pull: Some(PluginPull {
                            listing: "open-meridian/snaptrade".into(),
                            version: format!("1.{n}.0"),
                            pulled_at_ns: 9,
                            ..Default::default()
                        }),
                        acknowledged_by: "local|ada".into(),
                        acknowledged_at_ns: 10,
                        note: tag.clone(),
                        ..Default::default()
                    },
                )
                .map(|kept| kept.is_some()),
            "retire_plugin_version" => writer
                .retire_plugin_version("snaptrade", &format!("0.2.{n}"), &author(), 4)
                .map(|retired| retired.is_some()),
            "record_catalogue" => writer.record_catalogue(
                &format!("catalogue-{tag}"),
                &Catalogue {
                    datasets: vec![DatasetDeclaration {
                        key: "daily".into(),
                        vendor: "Coinbase".into(),
                        data_types: vec!["meridian.v1.Price".into()],
                        modes: vec![1],
                        ..Default::default()
                    }],
                },
                5,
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
        self.writer()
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
        conformance::captured_heads_to(url, &meridian_config::postgres::CHANGES, token);
    }

    fn changes(&mut self) -> Vec<(u64, i64)> {
        let url = self.url.as_ref().expect("the writer is opened first");
        conformance::captured_changes(url, &meridian_config::postgres::CHANGES, &mut self.seen)
    }
}

#[test]
fn the_store_passes_the_shared_suite() {
    // Migrated first, in a schema of its own: the store's database as it serves.
    let (url, _store) = store_at("conformance");
    conformance::suite(
        &url,
        Some(&meridian_config::postgres::CHANGES),
        &mut Hook::default(),
    );
}

/// A read of its changes the database cancels, or stops answering, is told
/// when to ask again, and its head meanwhile is answered.
#[test]
fn a_read_of_its_changes_not_answered_says_when_to_ask_again() {
    let mut hook = Hook::default();
    hook.open("refused-reads");
    hook.write("put_account").expect("a change to read");
    let url = hook.url.as_ref().expect("opened").to_string();
    let log = PostgresStore::connect(&url, 2).unwrap();
    conformance::a_read_not_answered_says_when_to_ask_again(
        meridian_clock::SystemClock,
        &url,
        ("config_change", "config"),
        move |partition, after, most| {
            meridian_changes::ChangeLog::read_changes(&log, partition, after, most)
        },
    );
}
