//! The instrument store in Postgres, behind the same trait the in-memory store answers.
//!
//! # Why the driver is synchronous
//!
//! [`Store`](crate::Store) is a synchronous trait and should stay one. The bus
//! runs request handlers on a blocking pool already, precisely so a handler may
//! block on something.
//!
//! # The version gate is one statement
//!
//! A record's next version is written by an `UPDATE ... WHERE version = $expected`,
//! so two writers against one version cannot both pass: Postgres decides under
//! the row lock it takes anyway, and the loser's row count is zero. Its
//! identifiers, sources and offers are written whole in the same transaction,
//! with the version's entry in the history.
//!
//! # One record per minted set
//!
//! The unique index on `mint_key` decides, as the one on a placeholder's set
//! did: two resolves of one set racing both reach the insert, and the second
//! reads back what the first stored.

use meridian_changes::transaction;
use meridian_domain::asset_class;
use meridian_domain::v1::AssetClass;
use postgres::types::ToSql;
use postgres::GenericClient;
use r2d2_postgres::PostgresConnectionManager;

use crate::store::{
    Asked, Change, Conflict, Field, Identifier, Instrument, MergeWrite, Offer, Replaced, Result,
    Source, Stood, Store, StoreError, Version, Written,
};

thread_local! {
    /// Whether a read on this thread is to answer from one snapshot and say
    /// its head rows (contract v30, stage C2; the resilience spec's section
    /// 5): a record read on a read replica.
    static STAMPING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The heads its snapshots read, the lowest of each where it took more
    /// than one.
    static SNAPSHOT_HEADS: std::cell::RefCell<Option<std::collections::HashMap<String, u64>>> =
        const { std::cell::RefCell::new(None) };
}

/// The next reads on this thread each answer from one repeatable-read
/// snapshot and say its change log's head rows ([`snapshot_heads`]): a read
/// replica's record read (contract v30, stage C2; the resilience spec's
/// section 5), held to its `read_after` by the snapshot it answered from,
/// with no write position mapped: the head rows replicate with the records.
pub fn stamp_from_snapshot() {
    STAMPING.with(|stamping| stamping.set(true));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take());
}

/// The heads the reads since [`stamp_from_snapshot`] answered from, each the
/// lowest any of them read; none where none read any. Stops the stamping.
pub fn snapshot_heads() -> Option<std::collections::HashMap<String, u64>> {
    STAMPING.with(|stamping| stamping.set(false));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take())
}

fn stamping() -> bool {
    STAMPING.with(std::cell::Cell::get)
}

type Pool = r2d2::Pool<PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;
type Connection =
    r2d2::PooledConnection<PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;

/// Applied by `migrate`, in order.
const SCHEMA: &[&str] = &[
    include_str!("../migrations/0001_instrument.sql"),
    include_str!("../migrations/0002_placeholder.sql"),
    include_str!("../migrations/0003_records.sql"),
    include_str!("../migrations/0004_instrument_type.sql"),
    include_str!("../migrations/0005_delegation.sql"),
    include_str!("../migrations/0006_the_venue_master.sql"),
    include_str!("../migrations/0007_identity_never_reused.sql"),
    include_str!("../migrations/0008_prepared_call.sql"),
    include_str!("../migrations/0009_settlement_calendars.sql"),
    include_str!("../migrations/0010_an_offer_keeps_its_provenance.sql"),
    include_str!("../migrations/0011_one_id.sql"),
    include_str!("../migrations/0012_a_listing_trades_in_its_currency.sql"),
    include_str!("../migrations/0013_event_groups.sql"),
    include_str!("../migrations/0014_listed_terms.sql"),
    include_str!("../migrations/0015_companies.sql"),
    include_str!("../migrations/0016_change_log.sql"),
    include_str!("../migrations/0017_writer_took_over.sql"),
    include_str!("../migrations/0018_takeover_token.sql"),
];

/// Each of `files` in order. A table one makes is captured before anything
/// after it writes rows (review-core-3b E, as the configuration store's),
/// where the log is installed. Not rows the same file writes into a table it
/// also makes: those escape the log, so a file that makes a captured table
/// and fills it is two files. Public for a test that runs files of its own
/// this way.
pub fn apply_schema(client: &mut impl postgres::GenericClient, files: &[&str]) -> Result<()> {
    files.iter().try_for_each(|file| {
        client.batch_execute(file).map_err(unavailable)?;
        CHANGES.capture_new_tables(client).map_err(unavailable)
    })
}

/// The schema's files, in the order `migrate` applies them: for a test
/// that stands a store where the release before left it.
pub fn schema_files() -> &'static [&'static str] {
    SCHEMA
}

/// A table the newest file makes. A database that has it has them all, so a
/// start can check for this one and refuse a database an older release
/// migrated, rather than failing later on the first record.
const NEWEST_TABLE: &str = "instrument_writer_took_over";

/// And the column the newest file adding one adds (0018: each takeover a
/// token's, M2 3.1), with its table, which a table check cannot see.
const NEWEST_COLUMN: (&str, &str) = ("instrument_writer_took_over", "generation");

/// Names the schema lock. An arbitrary constant, and it only has to be the same
/// one in every process that creates this schema.
const SCHEMA_LOCK: i64 = 0x6d65_7269_6469_616e_u64 as i64;

/// What a value applied from the platform before v10 is sourced as (Q8).
fn from_the_platform(version: i64) -> String {
    format!("{}{version}", crate::resolve::FROM_THE_PLATFORM_BEFORE_V10)
}

/// What an identifier a placeholder carried before v10 is sourced as (Q8).
const REPORTED_BEFORE_V10: &str = "reported before contract v10";

/// The instrument store, in a database.
/// How many records [`Store::each`] loads at once.
const EACH_CHUNK: i64 = 500;

pub struct PostgresStore {
    pool: Pool,
    /// The epoch this writer's commits are fenced by (step 3a); none until
    /// it adopts one, as the migration Job never does.
    fence: meridian_changes::Fence,
    /// Its database's identity as its connections found it (contract v30,
    /// stage C): a new timeline raises the epoch before a commit there.
    watch: std::sync::Arc<meridian_changes::timeline::Watch>,
}

/// The instrument store's change log (step 3a): every table its writes
/// touch, captured in their own transaction under one store-wide sequence.
pub const CHANGES: meridian_changes::captured::Spec = meridian_changes::captured::Spec {
    component: "instrument",
    prefix: "instrument",
    head: "instrument_change_head",
    partition: "instrument",
    tables: &[
        "instrument",
        "instrument_identifier",
        "instrument_value_source",
        "instrument_offer",
        "instrument_version",
        "instrument_conflict",
        "instrument_placeholder",
        "instrument_placeholder_identifier",
        "instrument_replacement",
        "instrument_venue",
        "instrument_calendar_version",
        "instrument_date_rule_version",
        "instrument_template",
        "instrument_licence_list",
        "instrument_event_group",
        "instrument_company",
        "instrument_company_identifier",
    ],
    not_captured: &[
        (
            "instrument_state",
            "the store's own runs: the replacement feed's sequence read to and the migration's",
        ),
        (
            "instrument_writer_took_over",
            "the store's takeovers, written as the epoch is raised, beside its control partition",
        ),
    ],
    announce: None,
};

impl PostgresStore {
    /// Open a pool. Does not create the schema; call [`PostgresStore::migrate`].
    pub fn connect(url: &str, pool_size: u32) -> Result<Self> {
        let config = meridian_changes::database_config(url).map_err(unavailable)?;
        let manager = PostgresConnectionManager::new(
            config,
            meridian_changes::tls::database_tls().map_err(unavailable)?,
        );
        let watch = std::sync::Arc::new(meridian_changes::timeline::Watch::default());
        let pool = meridian_changes::pool(pool_size)
            .connection_customizer(Box::new(meridian_changes::timeline::Watching(
                std::sync::Arc::clone(&watch),
            )))
            .build(manager)
            .map_err(unavailable)?;

        Ok(Self {
            pool,
            fence: meridian_changes::Fence::new(),
            watch,
        })
    }

    /// Whether the migrate has stamped the record's generation on this
    /// store's heads ([`meridian_changes::captured::Spec::stamped`]): what
    /// its writer waits for before it adopts, where a record is named. Read
    /// on a connection as the pool gives it: a look that raises nothing.
    pub fn stamped(&self) -> Result<bool> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        CHANGES.stamped(&mut *conn).map_err(unavailable)
    }

    /// The store's epoch, adopted: what a starting instrument store does
    /// before it serves (step 3a; ruling 1060).
    pub fn adopt(&self) -> Result<u64> {
        let mut conn = self.conn()?;
        let token = CHANGES.adopt(&mut *conn).map_err(unavailable)?;
        Ok(self.fence.adopt_once_token(token).epoch)
    }

    /// Take the store over: raise its epoch, record who took it over and
    /// why, and adopt it (step 3b). Every commit under the old one is
    /// refused in its own transaction.
    pub fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        let mut conn = self.conn()?;
        let token = CHANGES.take_over(&mut conn, by).map_err(unavailable)?;
        self.fence.adopt_token(token);
        Ok(token.epoch)
    }

    /// The epoch this writer commits under; 0 before it adopts one.
    pub fn epoch(&self) -> u64 {
        self.fence.epoch()
    }

    /// The token this writer commits under, both parts (M2 3.1); absent
    /// before it adopts one.
    pub fn token(&self) -> meridian_changes::token::Token {
        self.fence.token()
    }

    /// The store's head row now compared with `held`, the whole token, in
    /// the statement that reads it: what M2 section 5 rule 5's bound reads
    /// past the bound to confirm the token held
    /// ([`meridian_changes::held::Bound`]; review-b2-part1 F8).
    pub fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        let mut conn = self.conn()?;
        CHANGES.head_shows(&mut *conn, held).map_err(unavailable)
    }
    /// The store's watch on its database's identity: what a test marks
    /// moved, as a connection reaching a new timeline does.
    #[doc(hidden)]
    pub fn timeline_watch(&self) -> &meridian_changes::timeline::Watch {
        &self.watch
    }

    /// Follow the database's timeline (contract v30, stage C; the
    /// resilience spec's section 3): on a new one the epoch is raised, as a
    /// takeover raises it, and adopted, the takeover recorded with that
    /// cause. Nothing where this store writes under no epoch.
    pub fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        self.follow_on(&mut conn)
    }

    fn follow_on(&self, conn: &mut Connection) -> Result<meridian_changes::timeline::Timeline> {
        use meridian_changes::timeline::Timeline;
        let _alone = self.watch.alone();
        let mine = self.fence.epoch();
        if mine == 0 {
            return Ok(Timeline::Same);
        }
        let (found, identity) = CHANGES
            .follow_timeline(conn, &self.fence, meridian_changes::member())
            .map_err(unavailable)?;
        if let Timeline::Moved(epoch) = found {
            tracing::warn!(
                epoch,
                identity,
                "the database is on a new timeline: the epoch is raised, and followers past it reload"
            );
        }
        if let Timeline::NotRetaken(why) = &found {
            // Unsettled: every connection taken looks again, and refuses
            // until the seat is taken again (M2 4.6).
            tracing::warn!(%why, "{}", meridian_changes::timeline::NOT_RETAKEN);
            self.watch.unsettled();
            return Ok(found);
        }
        self.watch.settled(&identity);
        Ok(found)
    }

    /// The store's epoch now, as its head row says (step 3b): a writer
    /// steps down once it moves past its own.
    pub fn head_epoch(&self) -> Result<u64> {
        let mut conn = self.conn()?;
        CHANGES.head_epoch(&mut *conn).map_err(unavailable)
    }

    /// Re-read the captured log (step 3b, integrity at rest).
    pub fn scrub(&self) -> Result<meridian_changes::integrity::Scrubbed> {
        let mut conn = self.conn()?;
        CHANGES.scrub(&mut *conn).map_err(unavailable)
    }

    /// Keep a scrub's findings and its run (`IntegrityFinding`).
    pub fn record_scrub(
        &self,
        scrubbed: &meridian_changes::integrity::Scrubbed,
        member: &str,
        started_at_ns: i64,
        finished_at_ns: i64,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        meridian_changes::integrity::record(
            &mut conn,
            CHANGES.prefix,
            scrubbed,
            member,
            started_at_ns,
            finished_at_ns,
            meridian_changes::integrity::logged_in(&CHANGES),
        )
        .map_err(unavailable)
    }

    /// What a start does instead of migrating: check the schema is there.
    ///
    /// A deployment gives the runtime no right to create a table, so a start
    /// that tried would fail with `permission denied for schema public` and
    /// nothing saying which command fixes it. One read, no lock, and a
    /// sentence naming the fix.
    pub fn verify(&self) -> Result<()> {
        let mut conn = self.conn()?;
        let present = conn
            .query_opt(
                "SELECT 1 FROM information_schema.tables
                  WHERE table_schema = current_schema() AND table_name = $1",
                &[&NEWEST_TABLE],
            )
            .map_err(unavailable)?
            .is_some()
            && conn
                .query_opt(
                    "SELECT 1 FROM information_schema.columns
                      WHERE table_schema = current_schema() AND table_name = $1
                        AND column_name = $2",
                    &[&NEWEST_COLUMN.0, &NEWEST_COLUMN.1],
                )
                .map_err(unavailable)?
                .is_some();

        if present {
            return Ok(());
        }
        Err(StoreError::Unavailable(
            "the instrument store's database has no schema, or only what an older release \
             made. Run `meridian-instrument migrate` before starting."
                .into(),
        ))
    }

    /// Create the schema if it is not there, and source what an older release
    /// held (Q8).
    ///
    /// Idempotent, and safe to run from every instance on every start: every
    /// file is additions under `IF NOT EXISTS`, and what is sourced is sourced
    /// once, for a record with no history yet. Under an advisory lock, because
    /// `IF NOT EXISTS` is not the concurrency answer it reads as.
    pub fn migrate(&self, clock: &dyn meridian_clock::Clock) -> Result<()> {
        self.migrate_within(clock, meridian_changes::SCHEMA_LOCK_WAITS_AT_MOST)
    }

    /// [`Self::migrate`], its schema lock waited for at most `lock_waits`:
    /// what is left of the migration's bound when it is applied again
    /// (meridian_member::migrate_once_it_answers; review c5s L3).
    pub fn migrate_within(
        &self,
        clock: &dyn meridian_clock::Clock,
        lock_waits: std::time::Duration,
    ) -> Result<()> {
        let mut conn = self.conn()?;

        meridian_changes::take_schema_lock(&mut *conn, SCHEMA_LOCK, lock_waits)
            .map_err(unavailable)?;

        // What the migration rewrites is dated by the deployment's clock,
        // read in each of its transactions, and names no writer
        // (decisions/031 rule 3; re-review R2; review A1c N6).
        let created = apply_schema(&mut *conn, SCHEMA)
            .and_then(|()| CHANGES.install(&mut *conn).map_err(unavailable))
            .and_then(|()| Self::classes_to_the_enum(&mut conn, clock))
            .and_then(|()| Self::sources_from_before_v10(&mut conn, clock));

        // Released whether or not the schema went in, so a failure does not
        // leave every other instance waiting on a lock nobody holds usefully.
        let _ = conn.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK]);
        drop(conn);
        created?;

        // Windows kept from before v10 at the date the platform learnt each
        // identifier, opened from the start (crate::resolve::open_the_starts).
        // Outside the lock, through the store's own versioned writes: an
        // instance racing another finds its write stale and leaves it.
        let now_ns = clock.now_ns();
        let corrected = crate::resolve::open_the_starts(self, now_ns)?;
        if corrected > 0 {
            tracing::info!(
                corrected,
                "records whose identifiers were kept from the platform's date now name the \
                 security from the start; each says so in its history"
            );
        }
        Ok(())
    }

    /// The asset class was free text until the enum
    /// (sdk-contract/asset-class-is-an-enum). Rewrites each class the columns
    /// hold that is not already the enum's name: to the class it plainly
    /// meant, or to none when it meant nothing plainly, reported rather than
    /// guessed. A re-run finds nothing. Each class in a transaction of its
    /// own, so no one change grows with the table and the log's head is held
    /// for one statement (review A1c N4), its changes dated by `clock` as it
    /// runs and naming no writer: they are the migration's, at the time it
    /// ran (decisions/031 rule 3).
    fn classes_to_the_enum(conn: &mut Connection, clock: &dyn meridian_clock::Clock) -> Result<()> {
        for table in ["instrument", "instrument_placeholder"] {
            let held = conn
                .query(
                    &format!(
                        "SELECT DISTINCT asset_class FROM {table} \
                          WHERE asset_class <> '' AND asset_class NOT LIKE 'ASSET\\_CLASS\\_%'"
                    ),
                    &[],
                )
                .map_err(unavailable)?;
            for row in held {
                let was: String = row.get(0);
                let class = asset_class::legacy(&was);
                let now = asset_class::name(class.unwrap_or(AssetClass::Unspecified));
                let changed = transaction::write(&mut *conn, unavailable, |tx| {
                    CHANGES
                        .prepare(
                            &mut **tx,
                            meridian_changes::token::Token::default(),
                            clock.now_ns(),
                        )
                        .map_err(unavailable)?;
                    tx.execute(
                        &format!("UPDATE {table} SET asset_class = $1 WHERE asset_class = $2"),
                        &[&now, &was],
                    )
                    .map_err(unavailable)
                })?;
                match class {
                    Some(_) => {
                        tracing::info!(table, was, now, changed, "asset class mapped to the enum")
                    }
                    None => tracing::warn!(
                        table,
                        was,
                        changed,
                        "asset class is not one the enum defines and was cleared; \
                         complete it at the dashboard's Instruments page"
                    ),
                }
            }
        }
        Ok(())
    }

    /// Q8 of spec/a-deployment-completes-its-instrument-records, once per
    /// record with no history: a record applied from the platform keeps its
    /// values, each sourced "the platform, record version N" with no person,
    /// in force; a placeholder became a record with no values (0003), its
    /// identifiers sourced as reported before v10 and the asset class it
    /// kept, where it kept one, an offer. Each starts its history with a
    /// `migrate` version saying what it held, its changes dated by `clock`
    /// in its own transaction and naming no writer (decisions/031 rule 3).
    fn sources_from_before_v10(
        conn: &mut Connection,
        clock: &dyn meridian_clock::Clock,
    ) -> Result<()> {
        let ids: Vec<String> = conn
            .query(
                "SELECT instrument_id FROM instrument record
                  WHERE NOT EXISTS (SELECT 1 FROM instrument_version version
                                     WHERE version.instrument_id = record.instrument_id)
                  ORDER BY instrument_id",
                &[],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let placeholder_classes: std::collections::HashMap<String, String> = conn
            .query(
                "SELECT placeholder_id, asset_class FROM instrument_placeholder
                  WHERE asset_class <> '' AND placeholder_id = ANY($1)",
                &[&ids],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let minted: std::collections::HashSet<String> = conn
            .query(
                "SELECT instrument_id FROM instrument
                  WHERE mint_key IS NOT NULL AND instrument_id = ANY($1)",
                &[&ids],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect();

        let mut sourced = 0usize;
        for mut record in Self::load(&mut **conn, &ids)? {
            let was_placeholder = minted.contains(&record.instrument_id);
            let words = if was_placeholder {
                REPORTED_BEFORE_V10.to_string()
            } else {
                from_the_platform(record.version)
            };
            let mut changes = Vec::new();
            for field in [Field::AssetClass, Field::Currency, Field::Description] {
                let value = record.value(field).to_string();
                if value.is_empty() {
                    continue;
                }
                record.set_source(Source {
                    acting_through_delegation: String::new(),
                    client_name: String::new(),
                    prepared_call_id: String::new(),
                    field,
                    identifier: None,
                    source: words.clone(),
                    person: String::new(),
                    instance_id: String::new(),
                    recorded_at_ns: record.record_time_ns,
                    note: String::new(),
                });
                changes.push(Change {
                    field: field.name().into(),
                    scheme: String::new(),
                    namespace: String::new(),
                    before: String::new(),
                    after: if field == Field::AssetClass {
                        crate::record::class_words(&value)
                    } else {
                        value
                    },
                    source: words.clone(),
                });
            }
            for identifier in record.identifiers.clone() {
                let asked = identifier.asked();
                record.set_source(Source {
                    acting_through_delegation: String::new(),
                    client_name: String::new(),
                    prepared_call_id: String::new(),
                    field: Field::Identifier,
                    identifier: Some(asked.clone()),
                    source: words.clone(),
                    person: String::new(),
                    instance_id: String::new(),
                    recorded_at_ns: record.record_time_ns,
                    note: String::new(),
                });
                changes.push(crate::resolve::identifier_change(&asked, &words));
            }
            if let Some(class) = placeholder_classes.get(&record.instrument_id) {
                record.offers.push(Offer {
                    field: Field::AssetClass,
                    value: class.clone(),
                    identifier: None,
                    source: REPORTED_BEFORE_V10.into(),
                    instance_id: String::new(),
                    offered_at_ns: record.record_time_ns,
                    valid_until_ns: 0,
                    provenance: Vec::new(),
                    path: String::new(),
                });
            }
            let entry = Version {
                acting_through_delegation: String::new(),
                client_name: String::new(),
                prepared_call_id: String::new(),
                instrument_id: record.instrument_id.clone(),
                version: record.version,
                operation: "migrate".into(),
                changes,
                person: String::new(),
                instance_id: String::new(),
                note: String::new(),
                merged_instrument_id: String::new(),
                record_time_ns: record.record_time_ns,
            };
            transaction::write(&mut *conn, unavailable, |tx| {
                CHANGES
                    .prepare(
                        &mut **tx,
                        meridian_changes::token::Token::default(),
                        clock.now_ns(),
                    )
                    .map_err(unavailable)?;
                Self::write_parts(tx, &record)?;
                Self::write_version(tx, &entry)
            })?;
            sourced += 1;
        }
        tracing::info!(
            sourced,
            "records held before contract v10 sourced; the dashboard's Instruments page lists \
             what the book cannot use"
        );
        Ok(())
    }

    /// A connection from the pool, on the database's current timeline. It
    /// names nothing: a write names its epoch in its own transaction
    /// ([`Self::write_named`]).
    fn conn(&self) -> Result<Connection> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        // A connection opened on a new database timeline: the epoch raised
        // before this one commits anything there (contract v30, stage C).
        if self.watch.moved() {
            match self.follow_on(&mut conn) {
                Err(failed) => {
                    self.watch.unsettled();
                    return Err(failed);
                }
                // Not taken again through the record: nothing committed on
                // the new timeline (M2 4.6), and the next connection looks
                // again.
                Ok(meridian_changes::timeline::Timeline::NotRetaken(why)) => {
                    return Err(StoreError::Unavailable(format!(
                        "{}: {why}",
                        meridian_changes::timeline::NOT_RETAKEN
                    )));
                }
                Ok(_) => {}
            }
        }
        Ok(conn)
    }

    /// One write transaction through the helper, its first statement naming
    /// the writer's epoch and the deployment's time for the change log its
    /// writes are captured in: named in the transaction, never on the
    /// session, so a pooler in front of the store changes nothing (the
    /// record-store interface, 3.7).
    fn write_named<T>(
        &self,
        conn: &mut postgres::Client,
        run: impl FnOnce(&mut transaction::Tx<'_>) -> Result<T>,
    ) -> Result<T> {
        let token = self.fence.token();
        transaction::write(conn, unavailable, |tx| {
            CHANGES
                .prepare(&mut **tx, token, meridian_changes::now_ns())
                .map_err(unavailable)?;
            run(tx)
        })
    }

    /// The records with these IDs, whole, ordered by ID.
    /// `read` in one repeatable-read, read-only snapshot, its change log's
    /// head rows read in the same and kept for [`snapshot_heads`] (contract
    /// v30, stage C2): a read replica's record read, stamped from the
    /// snapshot it answered from. The snapshot ended either way, so the
    /// connection goes back to the pool in none.
    fn in_snapshot<T>(
        &self,
        read: impl FnOnce(&mut postgres::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            let rows = tx
                .query(
                    &format!("SELECT partition, sequence FROM {}", CHANGES.head),
                    &[],
                )
                .map_err(unavailable)?;
            SNAPSHOT_HEADS.with(|noted| {
                let mut noted = noted.borrow_mut();
                let noted = noted.get_or_insert_with(Default::default);
                for row in rows {
                    let head = row.get::<_, i64>(1).max(0) as u64;
                    let at = noted.entry(row.get::<_, String>(0)).or_insert(head);
                    *at = (*at).min(head);
                }
            });
            read(tx)
        })
    }

    fn load(conn: &mut impl GenericClient, ids: &[String]) -> Result<Vec<Instrument>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let rows = conn
            .query(
                "SELECT instrument_id, asset_class, currency, exchange_mic, description,
                        lifecycle_state, version, valid_from_ns, record_time_ns,
                        instrument_type, money_market_fund, listing_venue_id,
                        binary_event_contract, one_id, listed_terms
                   FROM instrument
                  WHERE instrument_id = ANY($1)
                  ORDER BY instrument_id",
                &[&ids],
            )
            .map_err(unavailable)?;

        let mut instruments: Vec<Instrument> = rows
            .into_iter()
            .map(|row| Instrument {
                instrument_id: row.get(0),
                identifiers: Vec::new(),
                asset_class: row.get(1),
                currency: row.get(2),
                exchange_mic: row.get(3),
                description: row.get(4),
                lifecycle_state: row.get(5),
                version: row.get(6),
                valid_from_ns: row.get(7),
                record_time_ns: row.get(8),
                instrument_type: row.get(9),
                money_market_fund: row.get(10),
                listing_venue_id: row.get(11),
                binary_event_contract: row.get(12),
                sources: Vec::new(),
                offers: Vec::new(),
                local: crate::store::Local::from_text(row.get::<_, &str>(13)),
                listed_terms: row.get(14),
            })
            .collect();
        let index: std::collections::HashMap<String, usize> = instruments
            .iter()
            .enumerate()
            .map(|(at, record)| (record.instrument_id.clone(), at))
            .collect();

        for row in conn
            .query(
                "SELECT instrument_id, scheme, value, source, valid_from_ns, valid_to_ns,
                        trading_currency
                   FROM instrument_identifier
                  WHERE instrument_id = ANY($1)
                  ORDER BY instrument_id, scheme, source, value, valid_from_ns",
                &[&ids],
            )
            .map_err(unavailable)?
        {
            let owner: String = row.get(0);
            if let Some(&at) = index.get(&owner) {
                instruments[at].identifiers.push(Identifier {
                    scheme: row.get(1),
                    value: row.get(2),
                    source: row.get(3),
                    valid_from_ns: row.get(4),
                    valid_to_ns: row.get(5),
                    trading_currency: row.get(6),
                });
            }
        }

        for row in conn
            .query(
                "SELECT instrument_id, field, scheme, namespace, value, source, person,
                        instance_id, recorded_at_ns, note, acting_through_delegation, client_name,
                        prepared_call_id
                   FROM instrument_value_source
                  WHERE instrument_id = ANY($1)
                  ORDER BY instrument_id, field, scheme, namespace, value",
                &[&ids],
            )
            .map_err(unavailable)?
        {
            let owner: String = row.get(0);
            let Some(field) = Field::parse(row.get::<_, &str>(1)) else {
                continue;
            };
            if let Some(&at) = index.get(&owner) {
                instruments[at].sources.push(Source {
                    acting_through_delegation: row.get(10),
                    client_name: row.get(11),
                    prepared_call_id: row.get(12),
                    field,
                    identifier: identifier_of(field, row.get(2), row.get(3), row.get(4)),
                    source: row.get(5),
                    person: row.get(6),
                    instance_id: row.get(7),
                    recorded_at_ns: row.get(8),
                    note: row.get(9),
                });
            }
        }

        for row in conn
            .query(
                "SELECT instrument_id, field, scheme, namespace, value, source, instance_id,
                        offered_at_ns, valid_until_ns, provenance
                   FROM instrument_offer
                  WHERE instrument_id = ANY($1)
                  ORDER BY instrument_id, offered_at_ns, field, value, scheme, namespace",
                &[&ids],
            )
            .map_err(unavailable)?
        {
            let owner: String = row.get(0);
            let Some(field) = Field::parse(row.get::<_, &str>(1)) else {
                continue;
            };
            if let Some(&at) = index.get(&owner) {
                let value: String = row.get(4);
                // A term's path is kept in the scheme column (W3.23).
                let path: String = if field == Field::Term {
                    row.get(2)
                } else {
                    String::new()
                };
                instruments[at].offers.push(Offer {
                    field,
                    identifier: identifier_of(field, row.get(2), row.get(3), &value),
                    value,
                    source: row.get(5),
                    instance_id: row.get(6),
                    offered_at_ns: row.get(7),
                    valid_until_ns: row.get(8),
                    provenance: row.get(9),
                    path,
                });
            }
        }

        Ok(instruments)
    }

    /// A record's identifiers, sources and offers, written whole in place of
    /// what was there.
    fn write_parts(tx: &mut postgres::Transaction<'_>, record: &Instrument) -> Result<()> {
        let id = &record.instrument_id;
        for table in [
            "instrument_identifier",
            "instrument_value_source",
            "instrument_offer",
        ] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE instrument_id = $1"),
                &[id],
            )
            .map_err(unavailable)?;
        }
        for identifier in &record.identifiers {
            let parameters: [&(dyn ToSql + Sync); 7] = [
                id,
                &identifier.scheme,
                &identifier.value,
                &identifier.source,
                &identifier.valid_from_ns,
                &identifier.valid_to_ns,
                &identifier.trading_currency,
            ];
            tx.execute(
                "INSERT INTO instrument_identifier
                        (instrument_id, scheme, value, source, valid_from_ns, valid_to_ns,
                         trading_currency)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &parameters,
            )
            .map_err(unavailable)?;
        }
        for source in &record.sources {
            let (scheme, namespace, value) = parts_of(source.identifier.as_ref());
            tx.execute(
                "INSERT INTO instrument_value_source
                        (instrument_id, field, scheme, namespace, value, source, person,
                         instance_id, recorded_at_ns, note, acting_through_delegation,
                         client_name, prepared_call_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                 ON CONFLICT DO NOTHING",
                &[
                    id,
                    &source.field.name(),
                    &scheme,
                    &namespace,
                    &value,
                    &source.source,
                    &source.person,
                    &source.instance_id,
                    &source.recorded_at_ns,
                    &source.note,
                    &source.acting_through_delegation,
                    &source.client_name,
                    &source.prepared_call_id,
                ],
            )
            .map_err(unavailable)?;
        }
        for offer in &record.offers {
            let (mut scheme, namespace, _) = parts_of(offer.identifier.as_ref());
            // A term offered (W3.23) keeps its template path where an
            // identifier keeps its scheme: no column added, and the key
            // tells two paths' offers apart.
            if offer.field == Field::Term {
                scheme = offer.path.clone();
            }
            tx.execute(
                "INSERT INTO instrument_offer
                        (instrument_id, field, scheme, namespace, value, source, instance_id,
                         offered_at_ns, valid_until_ns, provenance)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT DO NOTHING",
                &[
                    id,
                    &offer.field.name(),
                    &scheme,
                    &namespace,
                    &offer.value,
                    &offer.source,
                    &offer.instance_id,
                    &offer.offered_at_ns,
                    &offer.valid_until_ns,
                    &offer.provenance,
                ],
            )
            .map_err(unavailable)?;
        }
        Ok(())
    }

    /// The record's row at its next version, unless it has moved past
    /// `expected`: the rows updated, none where it had or is not held.
    fn update_row(
        tx: &mut postgres::Transaction<'_>,
        record: &Instrument,
        expected: i64,
    ) -> Result<u64> {
        tx.execute(
            "UPDATE instrument
                SET asset_class = $2, currency = $3, exchange_mic = $4, description = $5,
                    lifecycle_state = $6, version = $7, valid_from_ns = $8,
                    record_time_ns = $9, instrument_type = $11, money_market_fund = $12,
                    listing_venue_id = $13, binary_event_contract = $14, one_id = $15,
                    listed_terms = $16
              WHERE instrument_id = $1 AND version = $10",
            &[
                &record.instrument_id,
                &record.asset_class,
                &record.currency,
                &record.exchange_mic,
                &record.description,
                &record.lifecycle_state,
                &record.version,
                &record.valid_from_ns,
                &record.record_time_ns,
                &expected,
                &record.instrument_type,
                &record.money_market_fund,
                &record.listing_venue_id,
                &record.binary_event_contract,
                &record.local.to_text(),
                &record.listed_terms,
            ],
        )
        .map_err(unavailable)
    }

    fn write_version(tx: &mut postgres::Transaction<'_>, entry: &Version) -> Result<()> {
        let changes = serde_json::to_string(&entry.changes)
            .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
        tx.execute(
            "INSERT INTO instrument_version
                    (instrument_id, version, operation, changes, person, instance_id, note,
                     merged_instrument_id, record_time_ns, acting_through_delegation,
                     client_name, prepared_call_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
             ON CONFLICT DO NOTHING",
            &[
                &entry.instrument_id,
                &entry.version,
                &entry.operation,
                &changes,
                &entry.person,
                &entry.instance_id,
                &entry.note,
                &entry.merged_instrument_id,
                &entry.record_time_ns,
                &entry.acting_through_delegation,
                &entry.client_name,
                &entry.prepared_call_id,
            ],
        )
        .map_err(unavailable)?;
        Ok(())
    }

    fn by_mint_key(conn: &mut impl GenericClient, key: &str) -> Result<Option<Instrument>> {
        let id: Option<String> = conn
            .query_opt(
                "SELECT instrument_id FROM instrument WHERE mint_key = $1",
                &[&key],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0));
        match id {
            Some(id) => Ok(Self::load(conn, &[id])?.into_iter().next()),
            None => Ok(None),
        }
    }
}

fn identifier_of(field: Field, scheme: String, namespace: String, value: &str) -> Option<Asked> {
    (field == Field::Identifier).then(|| Asked {
        scheme,
        value: value.to_string(),
        source: namespace,
    })
}

fn parts_of(identifier: Option<&Asked>) -> (String, String, String) {
    identifier
        .map(|asked| {
            (
                asked.scheme.clone(),
                asked.source.clone(),
                asked.value.clone(),
            )
        })
        .unwrap_or_default()
}

impl Store for PostgresStore {
    fn by_id(&self, instrument_id: &str) -> Result<Option<Instrument>> {
        let mut conn = self.conn()?;
        Ok(Self::load(&mut *conn, &[instrument_id.to_string()])?
            .into_iter()
            .next())
    }

    fn matching(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
        as_of_ns: i64,
    ) -> Result<Vec<Instrument>> {
        fn read(
            conn: &mut impl GenericClient,
            (scheme, value, source, as_of_ns): (&str, &str, &str, i64),
        ) -> Result<Vec<Instrument>> {
            let ids: Vec<String> = conn
                .query(
                    "SELECT DISTINCT instrument_id
                       FROM instrument_identifier
                      WHERE scheme = $1 AND value = $2 AND source = $3
                        AND valid_from_ns <= $4
                        AND (valid_to_ns IS NULL OR valid_to_ns > $4)",
                    &[&scheme, &value, &source, &as_of_ns],
                )
                .map_err(unavailable)?
                .into_iter()
                .map(|row| row.get(0))
                .collect();
            // `load` orders by ID, which is what makes an ambiguous resolution
            // name the same candidates every time.
            PostgresStore::load(conn, &ids)
        }
        let asked = (scheme, value, source, as_of_ns);
        if stamping() {
            return self.in_snapshot(|tx| read(tx, asked));
        }
        read(&mut *self.conn()?, asked)
    }

    fn windows(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
    ) -> Result<Vec<(String, Identifier)>> {
        Ok(self
            .conn()?
            .query(
                "SELECT instrument_id, valid_from_ns, valid_to_ns, trading_currency
                   FROM instrument_identifier
                  WHERE scheme = $1 AND value = $2 AND source = $3
                  ORDER BY instrument_id, valid_from_ns",
                &[&scheme, &value, &source],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| {
                (
                    row.get(0),
                    Identifier {
                        scheme: scheme.to_string(),
                        value: value.to_string(),
                        source: source.to_string(),
                        valid_from_ns: row.get(1),
                        valid_to_ns: row.get(2),
                        trading_currency: row.get(3),
                    },
                )
            })
            .collect())
    }

    fn all(&self) -> Result<Vec<Instrument>> {
        let mut conn = self.conn()?;
        let ids: Vec<String> = conn
            .query(
                "SELECT instrument_id FROM instrument ORDER BY instrument_id",
                &[],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        Self::load(&mut *conn, &ids)
    }

    fn each(&self, every: &mut dyn FnMut(Instrument) -> Result<bool>) -> Result<()> {
        // Keyset pages of IDs, each page's records loaded whole, so what is
        // held is a chunk of records, never every one (stage M). The
        // connection is given back before the chunk is handed on, so a
        // reader that reads the store for each record takes its own.
        let mut after = String::new();
        loop {
            let mut conn = self.conn()?;
            let ids: Vec<String> = conn
                .query(
                    "SELECT instrument_id FROM instrument WHERE instrument_id > $1
                      ORDER BY instrument_id LIMIT $2",
                    &[&after, &EACH_CHUNK],
                )
                .map_err(unavailable)?
                .into_iter()
                .map(|row| row.get(0))
                .collect();
            let Some(last) = ids.last().cloned() else {
                return Ok(());
            };
            let chunk = Self::load(&mut *conn, &ids)?;
            drop(conn);
            for record in chunk {
                if !every(record)? {
                    return Ok(());
                }
            }
            after = last;
        }
    }

    fn count(&self) -> Result<usize> {
        let row = self
            .conn()?
            .query_one("SELECT count(*) FROM instrument", &[])
            .map_err(unavailable)?;
        let counted: i64 = row.get(0);
        Ok(counted.max(0) as usize)
    }

    fn mint(
        &self,
        candidate: Instrument,
        set_key: &str,
        first: Version,
    ) -> Result<(Instrument, Stood)> {
        let mut conn = self.conn()?;
        if let Some(held) = Self::by_mint_key(&mut *conn, set_key)? {
            return Ok((held, Stood::AlreadyHeld));
        }

        let inserted = self.write_named(&mut conn, |tx| {
            let inserted = tx
                .execute(
                    "INSERT INTO instrument (instrument_id, asset_class, currency, exchange_mic,
                                             description, lifecycle_state, version, valid_from_ns,
                                             record_time_ns, mint_key, instrument_type,
                                             money_market_fund, listing_venue_id,
                                             binary_event_contract, one_id, listed_terms)
                          VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                                  $16)
                     ON CONFLICT (mint_key) WHERE mint_key IS NOT NULL DO NOTHING",
                    &[
                        &candidate.instrument_id,
                        &candidate.asset_class,
                        &candidate.currency,
                        &candidate.exchange_mic,
                        &candidate.description,
                        &candidate.lifecycle_state,
                        &candidate.version,
                        &candidate.valid_from_ns,
                        &candidate.record_time_ns,
                        &set_key,
                        &candidate.instrument_type,
                        &candidate.money_market_fund,
                        &candidate.listing_venue_id,
                        &candidate.binary_event_contract,
                        &candidate.local.to_text(),
                        &candidate.listed_terms,
                    ],
                )
                .map_err(unavailable)?
                == 1;
            if inserted {
                // In the same transaction, so nobody reads a record without the
                // identifiers it was minted for.
                Self::write_parts(tx, &candidate)?;
                Self::write_version(tx, &first)?;
            }
            Ok(inserted)
        })?;
        if inserted {
            return Ok((candidate, Stood::Minted));
        }

        let held = Self::by_mint_key(&mut *conn, set_key)?.ok_or_else(|| {
            StoreError::Unavailable(
                "a record conflicted on its identifier set and then could not be read".into(),
            )
        })?;
        Ok((held, Stood::AlreadyHeld))
    }

    fn write(&self, record: Instrument, expected: i64, entry: Version) -> Result<Written> {
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            let updated = Self::update_row(tx, &record, expected)?;
            if updated == 0 {
                let held: Option<i64> = tx
                    .query_opt(
                        "SELECT version FROM instrument WHERE instrument_id = $1",
                        &[&record.instrument_id],
                    )
                    .map_err(unavailable)?
                    .map(|row| row.get(0));
                tx.undo();
                return Ok(match held {
                    Some(held) => Written::Stale { held },
                    None => Written::Missing,
                });
            }
            Self::write_parts(tx, &record)?;
            Self::write_version(tx, &entry)?;
            Ok(Written::Stored)
        })
    }

    fn history(&self, instrument_id: &str) -> Result<Vec<Version>> {
        let rows = if stamping() {
            self.in_snapshot(|tx| history_rows(tx, instrument_id))?
        } else {
            history_rows(&mut *self.conn()?, instrument_id)?
        };
        Ok(rows
            .into_iter()
            .map(|row| Version {
                acting_through_delegation: row.get(8),
                client_name: row.get(9),
                prepared_call_id: row.get(10),
                instrument_id: instrument_id.to_string(),
                version: row.get(0),
                operation: row.get(1),
                changes: serde_json::from_str(row.get::<_, &str>(2)).unwrap_or_default(),
                person: row.get(3),
                instance_id: row.get(4),
                note: row.get(5),
                merged_instrument_id: row.get(6),
                record_time_ns: row.get(7),
            })
            .collect())
    }

    fn note_conflict(&self, conflict: Conflict) -> Result<()> {
        let identifiers = serde_json::to_string(
            &conflict
                .identifiers
                .iter()
                .map(|asked| {
                    [
                        asked.scheme.as_str(),
                        asked.source.as_str(),
                        asked.value.as_str(),
                    ]
                })
                .collect::<Vec<_>>(),
        )
        .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
        let ids = serde_json::to_string(&conflict.instrument_ids)
            .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
        self.write_named(&mut *self.conn()?, |tx| {
            tx.execute(
                "INSERT INTO instrument_conflict
                        (conflict_key, identifiers, instrument_ids, reported_by, first_seen_ns,
                         last_seen_ns, reason)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (conflict_key) DO UPDATE
                        SET instrument_ids = EXCLUDED.instrument_ids,
                            last_seen_ns = EXCLUDED.last_seen_ns,
                            reported_by = CASE WHEN instrument_conflict.reported_by = ''
                                               THEN EXCLUDED.reported_by
                                               ELSE instrument_conflict.reported_by END,
                            reason = CASE WHEN instrument_conflict.reason = 0
                                          THEN EXCLUDED.reason
                                          ELSE instrument_conflict.reason END",
                &[
                    &conflict.key(),
                    &identifiers,
                    &ids,
                    &conflict.reported_by,
                    &conflict.first_seen_ns,
                    &conflict.last_seen_ns,
                    &conflict.reason,
                ],
            )
            .map_err(unavailable)
        })?;
        Ok(())
    }

    fn conflicts(&self) -> Result<Vec<Conflict>> {
        let rows = self
            .conn()?
            .query(
                "SELECT identifiers, instrument_ids, reported_by, first_seen_ns, last_seen_ns,
                        reason
                   FROM instrument_conflict
                  ORDER BY first_seen_ns, conflict_key",
                &[],
            )
            .map_err(unavailable)?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let identifiers: Vec<[String; 3]> =
                    serde_json::from_str(row.get::<_, &str>(0)).unwrap_or_default();
                Conflict {
                    identifiers: identifiers
                        .into_iter()
                        .map(|[scheme, source, value]| Asked {
                            scheme,
                            value,
                            source,
                        })
                        .collect(),
                    instrument_ids: serde_json::from_str(row.get::<_, &str>(1)).unwrap_or_default(),
                    reported_by: row.get(2),
                    first_seen_ns: row.get(3),
                    last_seen_ns: row.get(4),
                    reason: row.get(5),
                }
            })
            .collect())
    }

    fn replace_because(
        &self,
        replaced_id: &str,
        replaced_by: &str,
        cause: i32,
        now_ns: i64,
    ) -> Result<Replaced> {
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            // One writer numbers at a time, so the sequence has no holes a
            // reader would take for a loss (W3.22).
            tx.execute(
                "LOCK TABLE instrument_replacement IN SHARE ROW EXCLUSIVE MODE",
                &[],
            )
            .map_err(unavailable)?;
            // Conditional, so a redelivery and a race both land on the first
            // pairing: one statement, decided under the primary key.
            let recorded = tx
                .execute(
                    "INSERT INTO instrument_replacement
                            (replaced_id, replaced_by, replaced_at_ns, cause, sequence)
                     VALUES ($1, $2, $3, $4,
                             (SELECT COALESCE(max(sequence), 0) + 1 FROM instrument_replacement))
                     ON CONFLICT (replaced_id) DO NOTHING",
                    &[&replaced_id, &replaced_by, &now_ns, &cause],
                )
                .map_err(unavailable)?
                == 1;
            if recorded {
                return Ok(Replaced::Recorded);
            }
            let held: String = tx
                .query_one(
                    "SELECT replaced_by FROM instrument_replacement WHERE replaced_id = $1",
                    &[&replaced_id],
                )
                .map_err(unavailable)?
                .get(0);
            Ok(Replaced::AlreadyRecorded { replaced_by: held })
        })
    }

    fn write_merge(&self, merge: MergeWrite) -> Result<bool> {
        let (stays_id, merged_id) = (&merge.stays.instrument_id, &merge.merged.instrument_id);
        if stays_id == merged_id {
            return Ok(false);
        }
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            // The replacement's lock first, as replace_because takes it, so the
            // sequence has no holes and neither record is replaced meanwhile.
            tx.execute(
                "LOCK TABLE instrument_replacement IN SHARE ROW EXCLUSIVE MODE",
                &[],
            )
            .map_err(unavailable)?;
            let replaced: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM instrument_replacement
                                     WHERE replaced_id = $1 OR replaced_id = $2)",
                    &[stays_id, merged_id],
                )
                .map_err(unavailable)?
                .get(0);
            if replaced
                || Self::update_row(tx, &merge.stays, merge.stays_expected)? == 0
                || Self::update_row(tx, &merge.merged, merge.merged_expected)? == 0
            {
                tx.undo();
                return Ok(false);
            }
            Self::write_parts(tx, &merge.stays)?;
            Self::write_version(tx, &merge.stays_entry)?;
            Self::write_parts(tx, &merge.merged)?;
            Self::write_version(tx, &merge.merged_entry)?;
            tx.execute(
                "INSERT INTO instrument_replacement
                        (replaced_id, replaced_by, replaced_at_ns, cause, sequence)
                 VALUES ($1, $2, $3, $4,
                         (SELECT COALESCE(max(sequence), 0) + 1 FROM instrument_replacement))",
                &[
                    merged_id,
                    stays_id,
                    &merge.replaced_at_ns,
                    &(meridian_domain::v1::ReplacementCause::Merged as i32),
                ],
            )
            .map_err(unavailable)?;
            Ok(true)
        })
    }

    fn replacement_record(
        &self,
        replaced_id: &str,
    ) -> Result<Option<crate::store::ReplacementKept>> {
        Ok(self
            .conn()?
            .query_opt(
                "SELECT replaced_id, replaced_by, replaced_at_ns, cause, COALESCE(sequence, 0),
                        backfilled
                   FROM instrument_replacement WHERE replaced_id = $1",
                &[&replaced_id],
            )
            .map_err(unavailable)?
            .map(|row| crate::store::ReplacementKept {
                replaced_id: row.get(0),
                replaced_by: row.get(1),
                replaced_at_ns: row.get(2),
                cause: row.get(3),
                sequence: row.get(4),
                backfilled: row.get(5),
            }))
    }

    fn replacements_after(
        &self,
        sequence: i64,
        limit: usize,
    ) -> Result<Vec<crate::store::ReplacementKept>> {
        Ok(self
            .conn()?
            .query(
                "SELECT replaced_id, replaced_by, replaced_at_ns, cause, sequence, backfilled
                   FROM instrument_replacement
                  WHERE sequence > $1
                  ORDER BY sequence
                  LIMIT $2",
                &[&sequence, &(limit as i64)],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| crate::store::ReplacementKept {
                replaced_id: row.get(0),
                replaced_by: row.get(1),
                replaced_at_ns: row.get(2),
                cause: row.get(3),
                sequence: row.get(4),
                backfilled: row.get(5),
            })
            .collect())
    }

    fn keep_template(
        &self,
        template: &meridian_domain::v1::SecurityTemplate,
        now_ns: i64,
    ) -> Result<bool> {
        use prost::Message;
        // A published version never changes, so a held copy whose bytes
        // differ was decoded by an older build that dropped fields it did
        // not know (found on dev 2026-10-26: a v27 pod kept v28's templates
        // without their model bindings during a rolling upgrade). This
        // build's whole copy replaces it; an equal one changes nothing.
        let kept = self.write_named(&mut *self.conn()?, |tx| {
            tx.query(
                "INSERT INTO instrument_template (template_id, template_version, record, kept_at_ns)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (template_id, template_version) DO UPDATE
                    SET record = EXCLUDED.record, kept_at_ns = EXCLUDED.kept_at_ns
                  WHERE instrument_template.record IS DISTINCT FROM EXCLUDED.record
                 RETURNING (xmax = 0) AS inserted",
                &[
                    &template.template_id,
                    &template.template_version,
                    &template.encode_to_vec(),
                    &now_ns,
                ],
            )
            .map_err(unavailable)
        })?;
        if kept.first().is_some_and(|row| !row.get::<_, bool>(0)) {
            tracing::warn!(
                template_id = %template.template_id,
                template_version = %template.template_version,
                "a template version held from an older decode was replaced by the whole copy"
            );
        }
        Ok(!kept.is_empty())
    }

    fn templates(&self) -> Result<Vec<meridian_domain::v1::SecurityTemplate>> {
        use prost::Message;
        self.conn()?
            .query(
                "SELECT record FROM instrument_template ORDER BY template_id, template_version",
                &[],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                meridian_domain::v1::SecurityTemplate::decode(bytes.as_slice())
                    .map_err(|failed| StoreError::Unavailable(failed.to_string()))
            })
            .collect()
    }

    fn keep_licence_list(
        &self,
        list: &meridian_domain::v1::LicenceList,
        now_ns: i64,
    ) -> Result<bool> {
        use prost::Message;
        Ok(self.write_named(&mut *self.conn()?, |tx| {
            tx.execute(
                "INSERT INTO instrument_licence_list (version, record, kept_at_ns)
                 VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                &[&list.version, &list.encode_to_vec(), &now_ns],
            )
            .map_err(unavailable)
        })? == 1)
    }

    fn licence_list(&self) -> Result<Option<meridian_domain::v1::LicenceList>> {
        use prost::Message;
        self.conn()?
            .query_opt(
                "SELECT record FROM instrument_licence_list ORDER BY version DESC LIMIT 1",
                &[],
            )
            .map_err(unavailable)?
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                meridian_domain::v1::LicenceList::decode(bytes.as_slice())
                    .map_err(|failed| StoreError::Unavailable(failed.to_string()))
            })
            .transpose()
    }

    fn state(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn()?
            .query_opt("SELECT value FROM instrument_state WHERE key = $1", &[&key])
            .map_err(unavailable)?
            .map(|row| row.get(0)))
    }

    fn set_state(&self, key: &str, value: &str) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO instrument_state (key, value) VALUES ($1, $2)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                &[&key, &value],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    fn replacement_of(&self, instrument_id: &str) -> Result<Option<String>> {
        let row = self
            .conn()?
            .query_opt(
                "SELECT replaced_by FROM instrument_replacement WHERE replaced_id = $1",
                &[&instrument_id],
            )
            .map_err(unavailable)?;

        Ok(row.map(|row| row.get(0)))
    }

    fn keep_venue(&self, venue: &meridian_domain::v1::VenueRecord, now_ns: i64) -> Result<bool> {
        use prost::Message;
        let kept = self.write_named(&mut *self.conn()?, |tx| {
            tx.execute(
                "INSERT INTO instrument_venue (venue_id, version, record, kept_at_ns)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (venue_id) DO UPDATE
                    SET version = excluded.version, record = excluded.record,
                        kept_at_ns = excluded.kept_at_ns
                  WHERE instrument_venue.version < excluded.version",
                &[
                    &venue.venue_id,
                    &venue.version,
                    &venue.encode_to_vec(),
                    &now_ns,
                ],
            )
            .map_err(unavailable)
        })?;
        Ok(kept > 0)
    }

    fn keep_calendar(
        &self,
        record: &meridian_domain::v1::CalendarRecord,
        now_ns: i64,
    ) -> Result<bool> {
        use prost::Message;
        let kept = self.write_named(&mut *self.conn()?, |tx| {
            tx.execute(
                "INSERT INTO instrument_calendar_version (calendar_id, version, record, kept_at_ns)
                 VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                &[
                    &record.calendar_id,
                    &record.version,
                    &record.encode_to_vec(),
                    &now_ns,
                ],
            )
            .map_err(unavailable)
        })?;
        Ok(kept > 0)
    }

    fn keep_date_rule(
        &self,
        rule: &meridian_domain::v1::DateRuleVersion,
        now_ns: i64,
    ) -> Result<bool> {
        use prost::Message;
        let kept = self.write_named(&mut *self.conn()?, |tx| {
            tx.execute(
                "INSERT INTO instrument_date_rule_version (kind, subject, version, rule, kept_at_ns)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                &[
                    &rule.kind,
                    &rule.subject,
                    &rule.version,
                    &rule.encode_to_vec(),
                    &now_ns,
                ],
            )
            .map_err(unavailable)
        })?;
        Ok(kept > 0)
    }

    fn calendar_versions(&self) -> Result<Vec<crate::store::KeptCalendar>> {
        use prost::Message;
        self.conn()?
            .query(
                "SELECT record, kept_at_ns FROM instrument_calendar_version
                  ORDER BY calendar_id, version",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                Ok(crate::store::KeptCalendar {
                    record: meridian_domain::v1::CalendarRecord::decode(&bytes[..]).map_err(
                        |failed| {
                            StoreError::Unavailable(format!(
                                "a kept calendar did not read: {failed}"
                            ))
                        },
                    )?,
                    kept_at_ns: row.get(1),
                })
            })
            .collect()
    }

    fn date_rule_versions(&self) -> Result<Vec<crate::store::KeptDateRule>> {
        use prost::Message;
        self.conn()?
            .query(
                "SELECT rule, kept_at_ns FROM instrument_date_rule_version
                  ORDER BY kind, subject, version",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                Ok(crate::store::KeptDateRule {
                    rule: meridian_domain::v1::DateRuleVersion::decode(&bytes[..]).map_err(
                        |failed| {
                            StoreError::Unavailable(format!("a kept rule did not read: {failed}"))
                        },
                    )?,
                    kept_at_ns: row.get(1),
                })
            })
            .collect()
    }

    fn keep_event_group(
        &self,
        group: &meridian_domain::v1::EventGroup,
        now_ns: i64,
    ) -> Result<Option<meridian_domain::v1::EventGroup>> {
        use prost::Message;
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            let sequence: Option<i64> = tx
                .query_opt(
                    "INSERT INTO instrument_event_group
                            (event_group_id, version, venue_id, venue_event_ref, record, kept_at_ns)
                     VALUES ($1, $2, $3, $4, ''::bytea, $5)
                     ON CONFLICT (event_group_id, version) DO NOTHING
                     RETURNING sequence",
                    &[
                        &group.event_group_id,
                        &group.version,
                        &group.venue_id,
                        &group.venue_event_ref,
                        &now_ns,
                    ],
                )
                .map_err(unavailable)?
                .map(|row| row.get(0));
            let Some(sequence) = sequence else {
                tx.undo();
                return Ok(None);
            };
            let kept = meridian_domain::v1::EventGroup {
                recorded_at_ns: now_ns,
                sequence,
                ..group.clone()
            };
            tx.execute(
                "UPDATE instrument_event_group SET record = $3
                  WHERE event_group_id = $1 AND version = $2",
                &[&kept.event_group_id, &kept.version, &kept.encode_to_vec()],
            )
            .map_err(unavailable)?;
            Ok(Some(kept))
        })
    }

    fn event_groups(&self) -> Result<Vec<meridian_domain::v1::EventGroup>> {
        use prost::Message;
        self.conn()?
            .query(
                "SELECT record FROM instrument_event_group ORDER BY sequence",
                &[],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                meridian_domain::v1::EventGroup::decode(bytes.as_slice()).map_err(|failed| {
                    StoreError::Unavailable(format!("an event group did not read: {failed}"))
                })
            })
            .collect()
    }

    fn keep_company(
        &self,
        company: &meridian_domain::v1::CompanyRecord,
        now_ns: i64,
    ) -> Result<bool> {
        use prost::Message;
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            let kept = tx
                .execute(
                    "INSERT INTO instrument_company (company_id, version, record, kept_at_ns)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (company_id, version) DO NOTHING",
                    &[
                        &company.company_id,
                        &company.version,
                        &company.encode_to_vec(),
                        &now_ns,
                    ],
                )
                .map_err(unavailable)?
                == 1;
            for identifier in &company.identifiers {
                tx.execute(
                    "INSERT INTO instrument_company_identifier (scheme, value, company_id)
                     VALUES ($1, $2, $3)
                     ON CONFLICT DO NOTHING",
                    &[&identifier.scheme, &identifier.value, &company.company_id],
                )
                .map_err(unavailable)?;
            }
            Ok(kept)
        })
    }

    fn company(&self, company_id: &str) -> Result<Option<meridian_domain::v1::CompanyRecord>> {
        use prost::Message;
        self.conn()?
            .query_opt(
                "SELECT record FROM instrument_company
                  WHERE company_id = $1 ORDER BY version DESC LIMIT 1",
                &[&company_id],
            )
            .map_err(unavailable)?
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                meridian_domain::v1::CompanyRecord::decode(bytes.as_slice()).map_err(|failed| {
                    StoreError::Unavailable(format!("a company record did not read: {failed}"))
                })
            })
            .transpose()
    }

    fn companies_with(
        &self,
        scheme: &str,
        value: &str,
    ) -> Result<Vec<meridian_domain::v1::CompanyRecord>> {
        use prost::Message;
        self.conn()?
            .query(
                "SELECT DISTINCT ON (c.company_id) c.record
                   FROM instrument_company c
                   JOIN instrument_company_identifier i ON i.company_id = c.company_id
                  WHERE i.scheme = $1 AND i.value = $2
                  ORDER BY c.company_id, c.version DESC",
                &[&scheme, &value],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                meridian_domain::v1::CompanyRecord::decode(bytes.as_slice()).map_err(|failed| {
                    StoreError::Unavailable(format!("a company record did not read: {failed}"))
                })
            })
            .collect()
    }

    fn venues(&self) -> Result<Vec<meridian_domain::v1::VenueRecord>> {
        use prost::Message;
        let rows = self
            .conn()?
            .query("SELECT record FROM instrument_venue ORDER BY venue_id", &[])
            .map_err(unavailable)?;
        rows.iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                meridian_domain::v1::VenueRecord::decode(&bytes[..]).map_err(|failed| {
                    StoreError::Unavailable(format!("a kept venue did not read: {failed}"))
                })
            })
            .collect()
    }
}

/// Every database failure is the instrument store being unavailable.
///
/// Not a loss of meaning: nothing above this trait can act differently on a
/// connection refused than on a syntax error, and a caller given the
/// distinction would only be tempted to.
/// A record's versions, newest first, as their rows.
fn history_rows(conn: &mut impl GenericClient, instrument_id: &str) -> Result<Vec<postgres::Row>> {
    conn.query(
        "SELECT version, operation, changes, person, instance_id, note,
                merged_instrument_id, record_time_ns, acting_through_delegation,
                client_name, prepared_call_id
           FROM instrument_version
          WHERE instrument_id = $1
          ORDER BY version DESC",
        &[&instrument_id],
    )
    .map_err(unavailable)
}

fn unavailable(failed: impl std::error::Error + 'static) -> StoreError {
    // With each cause, because this driver's own message for most failures
    // is the words "db error" and everything useful is one level down; and
    // its SQLSTATE, so a query cancelled at the serving session's
    // statement_timeout is answered with this component's own refusal for
    // load (the resilience spec's section 10a).
    StoreError::Unavailable(meridian_changes::serving::described(&failed))
}

/// The instrument store's change log, read a page at a time (step 3a).
impl meridian_changes::ChangeLog for PostgresStore {
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        let mut conn = self
            .pool
            .get()
            .map_err(|failed| meridian_changes::ReadError::Unavailable(failed.to_string()))?;
        CHANGES.read(&mut conn, partition, after, most_bytes)
    }
}
