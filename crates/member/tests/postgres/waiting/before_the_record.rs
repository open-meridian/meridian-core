//! A database whose schema is of a release before the ownership record is
//! refused by its migrate, by name, with nothing written; one with no
//! schema, and one of any release since the record, is migrated: the real
//! binaries, each store's.

use std::time::Duration;

use super::{scratch_schema, url_for, Running};

/// `meridian_bor::migrations::HISTORY`: the store is no dependency of this
/// crate, its migrations are.
const BOOK_HISTORY: &str = "CREATE TABLE book_schema_migration (
    version bigint PRIMARY KEY, name text NOT NULL, applied_at_ns bigint NOT NULL)";

const REFUSED: &str = "this release takes no upgrade from before the ownership record; \
                       install it fresh";

/// A store: its binary, the variable that names its database, and its
/// history's table, none for the instrument store.
struct Store {
    binary: &'static str,
    url: &'static str,
    history: Option<&'static str>,
}

const CONFIG: Store = Store {
    binary: "meridian-conductor",
    url: "MERIDIAN_CONFIG_DATABASE_URL",
    history: Some("config_schema_migration"),
};
const BOOK: Store = Store {
    binary: "meridian-bor",
    url: "MERIDIAN_BOR_DATABASE_URL",
    history: Some("book_schema_migration"),
};
const LAKE: Store = Store {
    binary: "meridian-lake",
    url: "MERIDIAN_LAKE_DATABASE_URL",
    history: Some("lake_schema_migration"),
};
const STREET: Store = Store {
    binary: "meridian-street",
    url: "MERIDIAN_STREET_DATABASE_URL",
    history: Some("schema_migration"),
};
const INSTRUMENT: Store = Store {
    binary: "meridian-instrument",
    url: "MERIDIAN_DATABASE_URL",
    history: None,
};

impl Store {
    /// Its schema as the release that ended at version `last` left it.
    fn at(&self, last: i64) -> String {
        fn files<'a>(all: impl Iterator<Item = (i64, &'a str)>) -> Vec<(i64, &'a str)> {
            all.collect()
        }
        let (history, all) = match self.binary {
            "meridian-conductor" => (
                meridian_config::migrations::HISTORY,
                files(
                    meridian_config::migrations::MIGRATIONS
                        .iter()
                        .map(|m| (m.version, m.sql)),
                ),
            ),
            "meridian-bor" => (
                BOOK_HISTORY,
                files(
                    meridian_bor_migrations::MIGRATIONS
                        .iter()
                        .map(|m| (m.version, m.sql)),
                ),
            ),
            "meridian-lake" => (
                meridian_lake::migrations::HISTORY,
                files(
                    meridian_lake::migrations::MIGRATIONS
                        .iter()
                        .map(|m| (m.version, m.sql)),
                ),
            ),
            _ => (
                meridian_street::migrations::HISTORY,
                files(
                    meridian_street::migrations::MIGRATIONS
                        .iter()
                        .map(|m| (m.version, m.sql)),
                ),
            ),
        };
        let mut sql = format!("{history};\n");
        for (version, file) in all.into_iter().filter(|(version, _)| *version <= last) {
            sql.push_str(&format!(
                "{file};\nINSERT INTO {} (version, name, applied_at_ns) VALUES ({version}, 'v', 1);\n",
                self.history.unwrap()
            ));
        }
        sql
    }

    /// Its migrate, run on `url`: whether it succeeded, and what it said.
    fn migrates(&self, url: &str) -> (bool, String) {
        let mut migration = Running::start_with(
            &crate::binary(self.binary),
            &["migrate"],
            &[(self.url, url.to_string())],
        );
        let exited = migration.exited(Duration::from_secs(120));
        (exited.success(), migration.said())
    }

    /// Its migrate refuses a database `before` was applied to, says `words`
    /// and leaves it as it was.
    fn refuses(&self, before: &str, words: &[&str]) {
        let schema = scratch_schema("before");
        self.refuses_at(&url_for(schema.name(), None), before, words);
    }

    fn refuses_at(&self, url: &str, before: &str, words: &[&str]) {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        client.batch_execute(before).expect("the older schema");
        let was = whole(&mut client);

        let (migrated, said) = self.migrates(url);
        assert!(!migrated, "an older database was migrated:\n{said}");
        for words in words.iter().chain(&[REFUSED]) {
            assert!(said.contains(words), "{words:?} is not said:\n{said}");
        }
        assert!(!said.contains("waiting for"), "it waited:\n{said}");
        assert_eq!(whole(&mut client), was, "something was written:\n{said}");
    }

    /// Its migrate takes a database with no schema, one at this release's,
    /// and one at `since`, its first version since the record.
    fn migrates_no_schema_and_any_since(&self, since: Option<i64>) {
        let schema = scratch_schema("none");
        let url = url_for(schema.name(), None);
        for what in ["no schema", "this release's schema"] {
            let (migrated, said) = self.migrates(&url);
            assert!(migrated, "{what} was not migrated:\n{said}");
        }
        let Some(since) = since else { return };
        let schema = scratch_schema("since");
        let url = url_for(schema.name(), None);
        let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        client.batch_execute(&self.at(since)).unwrap();
        let (migrated, said) = self.migrates(&url);
        assert!(migrated, "version {since} was not migrated:\n{said}");
        let at: i64 = client
            .query_one(
                &format!("SELECT max(version) FROM {}", self.history.unwrap()),
                &[],
            )
            .unwrap()
            .get(0);
        assert!(at > since, "nothing was applied past {since}:\n{said}");
    }
}

impl Store {
    /// Its migrate, stopped part-way on a database with no schema, is
    /// finished by the next: a type of the name of `table`, which a file
    /// from before the record makes, stands in for whatever stopped it.
    fn finishes_one_cut_before(&self, table: &str) {
        let schema = scratch_schema("cut");
        let url = url_for(schema.name(), None);
        let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        client
            .batch_execute(&format!("CREATE TYPE {table} AS ENUM ()"))
            .unwrap();
        let (migrated, said) = self.migrates(&url);
        assert!(!migrated && said.contains(table), "not cut:\n{said}");
        client.batch_execute(&format!("DROP TYPE {table}")).unwrap();
        let (migrated, said) = self.migrates(&url);
        assert!(migrated, "one cut at {table} was not finished:\n{said}");
    }
}

/// Everything `client`'s schema holds: each relation's and function's
/// catalog row, by the transaction that wrote it, and every row kept.
fn whole(client: &mut postgres::Client) -> (String, String, String) {
    let row = client
        .query_one(
            "SELECT (SELECT coalesce(string_agg(oid || ':' || xmin, ',' ORDER BY oid), '')
                       FROM pg_class WHERE relnamespace = current_schema()::regnamespace),
                    (SELECT coalesce(string_agg(oid || ':' || xmin, ',' ORDER BY oid), '')
                       FROM pg_proc WHERE pronamespace = current_schema()::regnamespace),
                    (SELECT coalesce(md5(string_agg(query_to_xml(format('SELECT * FROM %I',
                                relname), true, false, '')::text, '' ORDER BY relname)), '')
                       FROM pg_class
                      WHERE relnamespace = current_schema()::regnamespace AND relkind = 'r')",
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2))
}

#[test]
fn a_configuration_database_from_before_the_record_is_refused_with_nothing_written() {
    CONFIG.refuses(
        &CONFIG.at(35),
        &["the configuration store's database", "schema version 35"],
    );
}

#[test]
fn a_book_database_from_before_the_record_is_refused_with_nothing_written() {
    BOOK.refuses(&BOOK.at(17), &["the book's database", "schema version 17"]);
}

#[test]
fn a_lake_database_from_before_the_record_is_refused_with_nothing_written() {
    LAKE.refuses(&LAKE.at(32), &["the lake's database", "schema version 32"]);
}

#[test]
fn a_street_database_from_before_the_record_is_refused_with_nothing_written() {
    STREET.refuses(
        &STREET.at(14),
        &["the street store's database", "schema version 14"],
    );
}

/// The instrument store kept no history of its schema then: it is told by
/// the column its first file since the record adds, taken out here with the
/// version it did not keep.
#[test]
fn an_instrument_database_from_before_the_record_is_refused_with_nothing_written() {
    let schema = scratch_schema("before");
    let url = url_for(schema.name(), None);
    let (migrated, said) = INSTRUMENT.migrates(&url);
    assert!(migrated, "{said}");
    INSTRUMENT.refuses_at(
        &url,
        "DROP TABLE instrument_schema_version;
         ALTER TABLE instrument_writer_took_over DROP COLUMN generation,
             ADD CONSTRAINT instrument_writer_took_over_pkey PRIMARY KEY (epoch)",
        &[
            "the instrument store's database",
            "no schema version",
            "this release's is 19",
        ],
    );
}

#[test]
fn a_configuration_database_with_no_schema_or_one_since_the_record_is_migrated() {
    CONFIG.migrates_no_schema_and_any_since(Some(36));
}

#[test]
fn a_book_database_with_no_schema_or_one_since_the_record_is_migrated() {
    BOOK.migrates_no_schema_and_any_since(Some(18));
}

#[test]
fn a_lake_database_with_no_schema_or_one_since_the_record_is_migrated() {
    LAKE.migrates_no_schema_and_any_since(Some(33));
}

#[test]
fn a_street_database_with_no_schema_or_one_since_the_record_is_migrated() {
    STREET.migrates_no_schema_and_any_since(None);
}

#[test]
fn an_instrument_database_with_no_schema_or_this_releases_is_migrated() {
    INSTRUMENT.migrates_no_schema_and_any_since(None);
}

#[test]
fn a_configuration_migrate_cut_part_way_on_a_new_database_is_finished_by_the_next() {
    CONFIG.finishes_one_cut_before("config_plugin_setting");
}

#[test]
fn a_book_migrate_cut_part_way_on_a_new_database_is_finished_by_the_next() {
    BOOK.finishes_one_cut_before("book_scrub");
}

#[test]
fn a_lake_migrate_cut_part_way_on_a_new_database_is_finished_by_the_next() {
    LAKE.finishes_one_cut_before("lake_writer_took_over");
}

#[test]
fn a_street_migrate_cut_part_way_on_a_new_database_is_finished_by_the_next() {
    STREET.finishes_one_cut_before("holding_pending");
}

#[test]
fn an_instrument_migrate_cut_part_way_on_a_new_database_is_finished_by_the_next() {
    INSTRUMENT.finishes_one_cut_before("instrument_writer_took_over");
}
