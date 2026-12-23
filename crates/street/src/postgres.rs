//! The street store in Postgres, behind the same trait the in-memory store answers.
//!
//! Synchronous, for the reason the reference crate's store is: the bus runs
//! request handlers on a blocking pool already, precisely so a handler may
//! block on something.
//!
//! # Where the rules live
//!
//! In two places on purpose, and they say the same thing. The code refuses a
//! holding that names both an instrument and identifiers, or neither, and so
//! does a check constraint. The code is what gives a caller a sentence; the
//! constraint is what makes the rule true of the table no matter which path
//! wrote to it, including a person at a prompt.
//!
//! # Numbers
//!
//! A quantity and an amount are `numeric` with no fixed precision, which keeps
//! a value exactly and at the scale it was stated with: 1.50 is stored as 1.50
//! and read back as 1.50, and compares equal to 1.5. They cross the driver as
//! text -- the one form both sides read exactly, and one that needs no
//! dependency for a decimal type -- written from [`Exact`]'s formatting and
//! parsed back by it. Check constraints refuse a value the wire could not have
//! carried, 18 places and 38 digits, whoever writes it.

use meridian_changes::transaction;
use postgres::types::ToSql;
use postgres::{GenericClient, Row, Transaction};
use r2d2_postgres::PostgresConnectionManager;

use crate::amounts::{Exact, Money, Quantity};
use crate::migrations;
use crate::store::{
    activity_cursor, activity_named, already_resolved, check_activity, check_re_resolution,
    from_activity_cursor, from_statement_cursor, from_sync_status_cursor, sequence_cursor,
    statement_cursor, sync_status_cursor, ActivitiesRead, Activity, ActivityPage, Amended,
    Amendment, Cause, Chain, Change, Collateral, Completed, Completion, Cost, Counts,
    CustodialPosition, Direction, Encumbrance, Figures, Holding, Identifier, Kept, Key, Lot,
    Opened, Page, Pending, Provenance, RawRecord, ReResolution, Read, Result, Scope, Settled, Side,
    Statement, StatementPage, StatementsRead, Store, StoreError, SyncStatus, SyncStatusPage,
    SyncStatusesRead, PARTITION, SYNC_STATUS_NOT_KNOWN_BEFORE,
};

type Pool = r2d2::Pool<PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;
type Connection =
    r2d2::PooledConnection<PostgresConnectionManager<meridian_changes::tls::DatabaseTls>>;

/// Names the schema lock. Distinct from the instrument store's, so a deployment running
/// both does not have one wait on the other.
const SCHEMA_LOCK: i64 = 0x6b65_726e_656c_0001_u64 as i64;

pub struct PostgresStore {
    pool: Pool,
    /// The epoch this writer's commits are fenced by (step 3a); none until
    /// it adopts one, as the migration Job never does.
    fence: meridian_changes::Fence,
    /// Its database's identity as its connections found it (contract v30,
    /// stage C): a new timeline raises the epoch before a commit there.
    watch: std::sync::Arc<meridian_changes::timeline::Watch>,
}

/// The street store's change log (step 3a): its one partition's sequence,
/// as it has numbered its changes since 0005, with every row of each change
/// captured beside it.
pub const CHANGES: meridian_changes::captured::Spec = meridian_changes::captured::Spec {
    component: "street",
    prefix: "street",
    head: "partition_head",
    partition: PARTITION,
    tables: &[
        "statement",
        "statement_figures",
        "statement_collateral",
        "statement_provenance",
        "holding",
        "holding_lot",
        "holding_encumbrance",
        "holding_provenance",
        "holding_pending",
        "holding_amendment",
        "custodial_position",
        "activity",
        "activity_re_resolution",
        "sync_status",
        "account_chain",
        "street_cash_instrument",
    ],
    not_captured: &[(
        "street_writer_took_over",
        "the store's takeovers, written as the epoch is raised, beside its control partition",
    )],
    announce: None,
};

impl PostgresStore {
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

    /// The store's epoch, adopted: what a starting street store does before
    /// it serves (step 3a; ruling 1060).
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
    /// The store's watch on its database's identity: what a test marks
    /// moved, as a connection reaching a new timeline does.
    #[doc(hidden)]
    pub fn timeline_watch(&self) -> &meridian_changes::timeline::Watch {
        &self.watch
    }

    /// What this writer knows its database by, made `identity`: what a
    /// failover leaves it holding (tests).
    #[doc(hidden)]
    pub fn known_by(&self, identity: &str) {
        let _alone = self.watch.alone();
        self.watch.settled(identity);
        self.fence.known_by(identity);
    }

    /// The record's answer to a take, held before its raise (tests).
    /// Nothing yet: a take hands the store nothing until its raise commits.
    #[doc(hidden)]
    pub fn hold_taken(&self, _by: &meridian_changes::TookOver) {}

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

    /// Apply every migration not yet recorded, under a lock.
    ///
    /// Run once per release by `meridian-runtime migrate`, never by a starting
    /// process: N replicas starting together would race to apply the same
    /// migration, and a process that migrates on start changes a customer's
    /// database because somebody restarted a pod.
    ///
    /// Each migration is recorded at the deployment's time, from `clock`.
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
        let outcome = apply_migrations(&mut conn, clock)
            .and_then(|()| CHANGES.install(&mut *conn).map_err(unavailable));
        let _ = conn.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK]);

        outcome
    }

    /// What a start does instead of migrating: read where the database is and
    /// refuse to serve unless this binary recognises it.
    ///
    /// One read of one table, and no lock, so a start with nothing to do
    /// blocks nothing. That is not an optimisation: the mechanism this
    /// replaces took an exclusive lock on every start, which deadlocks against
    /// live traffic during exactly the rollout it was meant to survive.
    pub fn verify(&self) -> Result<()> {
        let mut conn = self.conn()?;
        let applied = if table_exists(&mut conn, "schema_migration")? {
            applied_version(&mut conn)?
        } else {
            None
        };
        migrations::verify(applied)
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
}

/// A statement's columns, in the order [`statement_of`] reads them.
const STATEMENT_COLUMNS: &str = "statement_id, source, external_statement_id, as_of_date,
        read_at_ns, expected_rows, account_id, external_account_id, institution,
        currency_assumed, completed_at_ns, completion_sequence, completion_previous,
        cause_instance_id, cause_acting_for_subject, cause_correlation_id, cause_causation_id,
        security_interest, raw_instance, raw_key";

/// A custodial position's columns, in the order [`position_of`] reads them.
const POSITION_COLUMNS: &str = "account_id, instrument_id, side, quantity::text,
        settle_date_quantity::text, market_value::text, currency, last_statement_id,
        as_of_date, updated_at_ns, also_counted_in_cash, cost_basis::text, cost_basis_currency,
        average_cost::text, average_cost_currency, margin_requirement::text,
        margin_requirement_currency, sequence, previous_sequence, removed, last_holding_id";

/// A held position, and the row whose lots it carries.
type Held = (CustodialPosition, Option<String>);

/// An activity's columns, in the order [`activity_of`] reads them.
const ACTIVITY_COLUMNS: &str = "activity_id, account_id, external_account_id, source,
        external_activity_id, trade_date, kind, instrument_id, units::text, record,
        recorded_at_ns, sequence, previous_sequence, cause_instance_id,
        cause_acting_for_subject, cause_correlation_id, cause_causation_id";

/// A re-resolution's columns, in the order [`re_resolution_of`] reads them,
/// joined to its activity as `a` for the names it was recorded under.
const RE_RESOLUTION_COLUMNS: &str = "r.activity_id, r.account_id, a.source,
        a.external_activity_id, r.instrument_id, r.provenance, r.resolved_at_ns,
        r.recorded_at_ns, r.sequence, r.previous_sequence, r.cause_instance_id,
        r.cause_acting_for_subject, r.cause_correlation_id, r.cause_causation_id";

/// A sync status's columns, in the order [`sync_status_of`] reads them.
const SYNC_STATUS_COLUMNS: &str = "account_id, external_account_id, source, state, history_from,
        record, recorded_at_ns, sequence, previous_sequence, cause_instance_id,
        cause_acting_for_subject, cause_correlation_id, cause_causation_id, not_known_before";

impl Store for PostgresStore {
    fn open(&self, statement: Statement, cause: &Cause) -> Result<(Statement, Opened, Completion)> {
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            // Inserted first and conditionally, so the decision is Postgres' under
            // the unique index rather than ours across a read and a write. Two
            // connectors sending the same statement at once cannot both open it.
            // `currency_assumed` is not written: its request field is removed at
            // contract 31 (C7), so a new row takes the column's default, and a
            // row recorded before contract 31 keeps its own.
            let inserted = tx
                .execute(
                    "INSERT INTO statement
                            (statement_id, source, external_statement_id, as_of_date, read_at_ns,
                             expected_rows, account_id, external_account_id, institution,
                             security_interest, raw_instance, raw_key)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                     ON CONFLICT (source, external_statement_id) DO NOTHING",
                    &[
                        &statement.statement_id,
                        &statement.source,
                        &statement.external_statement_id,
                        &statement.as_of_date,
                        &statement.read_at_ns,
                        &(statement.expected_rows as i32),
                        &statement.account_id,
                        &statement.external_account_id,
                        &statement.institution,
                        &statement.security_interest,
                        &raw_instance(&statement.raw_record),
                        &raw_key(&statement.raw_record),
                    ],
                )
                .map_err(unavailable)?;

            if inserted == 1 {
                insert_figures(tx, &statement)?;
                for (ordinal, held) in statement.provenance.iter().enumerate() {
                    tx.execute(
                        "INSERT INTO statement_provenance (statement_id, ordinal, field, kind,
                                                           raw_instance, raw_key, source, person, rule,
                                                           date_basis)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                        &[
                            &statement.statement_id,
                            &(ordinal as i32),
                            &held.field,
                            &held.kind,
                            &raw_instance(&held.raw_record),
                            &raw_key(&held.raw_record),
                            &held.source,
                            &held.person,
                            &held.rule,
                            &held.date_basis,
                        ],
                    )
                    .map_err(unavailable)?;
                }
                let mut statement = statement;
                // Not written (above): a statement recorded now reads false.
                statement.currency_assumed = false;
                // Nothing is coming, so nothing is outstanding. Marked here, in the
                // same transaction that decides it, so a redelivery finds it done.
                let completion = if statement.expected_rows == 0 {
                    let change = next_change(tx, Chain::Statement, &statement.account_id)?;
                    complete(tx, &statement.statement_id, change, cause)?;
                    statement.completed = Some(Completed {
                        change,
                        cause: cause.clone(),
                    });
                    Completion::JustCompleted(change)
                } else {
                    Completion::Nothing
                };
                return Ok((statement, Opened::Opened, completion));
            }

            let row = tx
                .query_one(
                    &format!(
                        "SELECT {STATEMENT_COLUMNS}
                           FROM statement WHERE source = $1 AND external_statement_id = $2"
                    ),
                    &[&statement.source, &statement.external_statement_id],
                )
                .map_err(unavailable)?;
            let mut held = statement_of(&row)?;
            held.figures = figures_of(&mut **tx, &held.statement_id)?;
            held.provenance = statement_provenance_of(&mut **tx, &held.statement_id)?;

            Ok((held, Opened::AlreadyRecorded, Completion::Nothing))
        })
    }

    fn statement(&self, statement_id: &str) -> Result<Option<Statement>> {
        let mut conn = self.conn()?;
        let row = conn
            .query_opt(
                &format!("SELECT {STATEMENT_COLUMNS} FROM statement WHERE statement_id = $1"),
                &[&statement_id],
            )
            .map_err(unavailable)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let mut statement = statement_of(&row)?;
        statement.figures = figures_of(&mut *conn, statement_id)?;
        statement.provenance = statement_provenance_of(&mut *conn, statement_id)?;
        Ok(Some(statement))
    }

    fn record(&self, holding: Holding, cause: &Cause) -> Result<(Settled, Completion)> {
        holding.validate()?;

        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            // Locked for the length of the transaction, so two rows landing at
            // once cannot both see themselves as the one that completed it.
            let statement = tx
                .query_opt(
                    "SELECT as_of_date, expected_rows, completed_at_ns, account_id
                       FROM statement WHERE statement_id = $1 FOR UPDATE",
                    &[&holding.statement_id],
                )
                .map_err(unavailable)?
                .ok_or_else(|| StoreError::UnknownStatement(holding.statement_id.clone()))?;

            let as_of: String = statement.get(0);
            let expected: i32 = statement.get(1);
            let already_completed: Option<i64> = statement.get(2);
            let mut account_id: String = statement.get(3);

            // A statement is one account's: one from a plugin before v7 takes its
            // first row's, and a row naming another is refused (W2.2).
            if account_id.is_empty() {
                tx.execute(
                    "UPDATE statement SET account_id = $1 WHERE statement_id = $2",
                    &[&holding.account_id, &holding.statement_id],
                )
                .map_err(unavailable)?;
                account_id = holding.account_id.clone();
            } else if account_id != holding.account_id {
                return Err(StoreError::AnotherAccount {
                    row: holding.account_id.clone(),
                    statement: account_id,
                });
            }

            let identifiers = to_json(&holding.unresolved_identifiers);
            let (market_value, currency) = money_columns(&holding.market_value);
            let (cost_basis, cost_basis_currency) = money_columns(&holding.cost.cost_basis);
            let (average_cost, average_cost_currency) = money_columns(&holding.cost.average_cost);
            let (margin_requirement, margin_requirement_currency) =
                money_columns(&holding.cost.margin_requirement);
            let settle_date_quantity = holding.settle_date_quantity.map(|q| q.to_string());
            let available = holding.cost.available_quantity.map(|q| q.to_string());
            let not_available = holding.cost.not_available_quantity.map(|q| q.to_string());
            let raw_instance_column = raw_instance(&holding.cost.raw_record);
            let raw_key_column = raw_key(&holding.cost.raw_record);
            // `currency_assumed` and `also_counted_in_cash` are not written: their
            // request fields are removed at contract 31 (C7), so a new row takes
            // the columns' defaults, and a row recorded before contract 31 keeps
            // its own.
            let parameters: [&(dyn ToSql + Sync); 22] = [
                &holding.holding_id,
                &holding.statement_id,
                &holding.account_id,
                &holding.instrument_id,
                &holding.side.as_str(),
                &holding.quantity.to_string(),
                &settle_date_quantity,
                &market_value,
                &currency,
                &holding.escalated,
                &identifiers,
                &cost_basis,
                &cost_basis_currency,
                &average_cost,
                &average_cost_currency,
                &margin_requirement,
                &margin_requirement_currency,
                &available,
                &not_available,
                &holding.cost.available_basis,
                &raw_instance_column,
                &raw_key_column,
            ];
            tx.execute(
                "INSERT INTO holding (holding_id, statement_id, account_id, instrument_id, side,
                                      quantity, settle_date_quantity, market_value, currency,
                                      escalated, identifiers,
                                      cost_basis, cost_basis_currency, average_cost,
                                      average_cost_currency, margin_requirement,
                                      margin_requirement_currency, available_quantity,
                                      not_available_quantity, available_basis, raw_instance, raw_key)
                 VALUES ($1, $2, $3, $4, $5, $6::text::numeric, $7::text::numeric,
                         $8::text::numeric, $9, $10, $11::text::jsonb,
                         $12::text::numeric, $13, $14::text::numeric, $15, $16::text::numeric, $17,
                         $18::text::numeric, $19::text::numeric, $20, $21, $22)",
                &parameters,
            )
            .map_err(unavailable)?;
            insert_edge(
                tx,
                &holding.holding_id,
                "",
                &holding.cost.provenance,
                &holding.cost.pending,
            )?;
            for (ordinal, lot) in holding.cost.lots.iter().enumerate() {
                let (cost, cost_currency) = money_columns(&lot.cost);
                tx.execute(
                    "INSERT INTO holding_lot (holding_id, ordinal, quantity, cost, cost_currency,
                                              acquired_date)
                     VALUES ($1, $2, $3::text::numeric, $4::text::numeric, $5, $6)",
                    &[
                        &holding.holding_id,
                        &(ordinal as i32),
                        &lot.quantity.to_string(),
                        &cost,
                        &cost_currency,
                        &lot.acquired_date,
                    ],
                )
                .map_err(unavailable)?;
            }
            for (ordinal, held) in holding.cost.encumbrances.iter().enumerate() {
                tx.execute(
                    "INSERT INTO holding_encumbrance (holding_id, ordinal, kind, quantity, available,
                                                      source_code, pledgee, held_at, segment, detail)
                     VALUES ($1, $2, $3, $4::text::numeric, $5, $6, $7, $8, $9, $10)",
                    &[
                        &holding.holding_id,
                        &(ordinal as i32),
                        &held.kind,
                        &held.quantity.to_string(),
                        &held.available,
                        &held.source_code,
                        &held.pledgee,
                        &held.held_at,
                        &held.segment,
                        &held.detail,
                    ],
                )
                .map_err(unavailable)?;
            }

            let settled = match holding.instrument_id.clone() {
                None => Settled::Unresolved,
                Some(instrument_id) => settle(tx, &holding, instrument_id, &as_of, cause)?,
            };

            let received: i64 = tx
                .query_one(
                    "SELECT count(*) FROM holding WHERE statement_id = $1",
                    &[&holding.statement_id],
                )
                .map_err(unavailable)?
                .get(0);

            let completion =
                if already_completed.is_none() && expected > 0 && received >= expected as i64 {
                    let change = next_change(tx, Chain::Statement, &account_id)?;
                    complete(tx, &holding.statement_id, change, cause)?;
                    Completion::JustCompleted(change)
                } else {
                    Completion::Nothing
                };

            Ok((settled, completion))
        })
    }

    fn counts(&self, statement_id: &str) -> Result<Counts> {
        let mut conn = self.conn()?;

        if conn
            .query_opt(
                "SELECT 1 FROM statement WHERE statement_id = $1",
                &[&statement_id],
            )
            .map_err(unavailable)?
            .is_none()
        {
            return Err(StoreError::UnknownStatement(statement_id.to_string()));
        }

        counts_of(&mut *conn, statement_id)
    }

    fn page(&self, read: &Read) -> Result<Page> {
        read.scope.admit(&read.account_id)?;
        let after = if read.cursor.is_empty() {
            None
        } else {
            Some(Key::from_cursor(&read.cursor)?)
        };
        let mut conn = self.conn()?;
        // One snapshot, so the page and the number it answers agree.
        transaction::read(&mut conn, unavailable, |tx| {
            let as_of = head(&mut **tx)?;
            let wanted = (read.limit as i64) + 1;
            let within = within(&read.scope);
            let since = read.since.map(|since| since as i64);

            // After the cursor's whole key, compared as a row, which is the order
            // the rows come back in: a cursor of the instrument alone skipped every
            // row in a later account whose instrument sorted before it.
            let (after_account, after_instrument, after_side) = match &after {
                None => (String::new(), String::new(), String::new()),
                Some(key) => (
                    key.account_id.clone(),
                    key.instrument_id.clone(),
                    key.side.as_str().to_string(),
                ),
            };
            let rows = tx
                .query(
                    &format!(
                        "SELECT {POSITION_COLUMNS}
                           FROM custodial_position
                          WHERE ($1 = '' OR account_id = $1)
                            AND ($7::text[] IS NULL OR account_id = ANY($7))
                            AND (($8::bigint IS NULL AND NOT removed) OR sequence > $8)
                            AND (NOT $2 OR (account_id, instrument_id, side) > ($3, $4, $5))
                          ORDER BY account_id, instrument_id, side
                          LIMIT $6"
                    ),
                    &[
                        &read.account_id,
                        &after.is_some(),
                        &after_account,
                        &after_instrument,
                        &after_side,
                        &wanted,
                        &within,
                        &since,
                    ],
                )
                .map_err(unavailable)?;

            let held: Vec<Held> = rows.iter().map(position_of).collect::<Result<_>>()?;
            let mut positions = with_lots(&mut **tx, held)?;

            let more = positions.len() > read.limit;
            positions.truncate(read.limit);
            let next_cursor = match positions.last() {
                Some(last) if more => last.key().cursor(),
                _ => String::new(),
            };

            // With the first page only, so a reader going page by page sees each
            // once.
            let unresolved = if read.include_unresolved && after.is_none() {
                tx.query(
                    "SELECT holding_id, statement_id, account_id, side, quantity::text,
                            settle_date_quantity::text, market_value::text, currency,
                            currency_assumed, escalated, identifiers::text, also_counted_in_cash,
                            raw_instance, raw_key
                       FROM holding
                      WHERE instrument_id IS NULL AND ($1 = '' OR account_id = $1)
                        AND ($2::text[] IS NULL OR account_id = ANY($2))
                      ORDER BY holding_id",
                    &[&read.account_id, &within],
                )
                .map_err(unavailable)?
                .iter()
                .map(|row| {
                    Ok(Holding {
                        holding_id: row.get(0),
                        statement_id: row.get(1),
                        account_id: row.get(2),
                        instrument_id: None,
                        unresolved_identifiers: from_json(row.get(10)),
                        side: side_of(row, 3)?,
                        quantity: quantity_of(row, 4)?,
                        settle_date_quantity: reported_quantity_of(row, 5)?,
                        market_value: money_of(row, 6, 7)?,
                        currency_assumed: row.get(8),
                        also_counted_in_cash: row.get(11),
                        cost: Cost {
                            raw_record: raw_of(row, 12, 13),
                            ..Cost::default()
                        },
                        escalated: row.get(9),
                    })
                })
                .collect::<Result<_>>()?
            } else {
                Vec::new()
            };

            Ok(Page {
                positions,
                unresolved,
                next_cursor,
                as_of,
            })
        })
    }

    fn statements(&self, read: &StatementsRead) -> Result<StatementPage> {
        read.scope.admit(&read.account_id)?;
        let (after_sequence, after_statement) = if read.cursor.is_empty() {
            (-1_i64, String::new())
        } else {
            let (sequence, statement_id) = from_statement_cursor(&read.cursor)?;
            (sequence as i64, statement_id)
        };
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            let as_of = head(&mut **tx)?;
            let wanted = (read.limit as i64) + 1;
            let since = read.since.map(|since| since as i64);
            let rows = tx
                .query(
                    &format!(
                        "SELECT {STATEMENT_COLUMNS}
                           FROM statement
                          WHERE completed_at_ns IS NOT NULL
                            AND ($1 = '' OR account_id = $1)
                            AND ($2::text[] IS NULL OR account_id = ANY($2))
                            AND ($3 = '' OR as_of_date = $3)
                            AND ($4::bigint IS NULL OR completion_sequence > $4)
                            AND (completion_sequence, statement_id) > ($5, $6)
                          ORDER BY completion_sequence, statement_id
                          LIMIT $7"
                    ),
                    &[
                        &read.account_id,
                        &within(&read.scope),
                        &read.as_of_date,
                        &since,
                        &after_sequence,
                        &after_statement,
                        &wanted,
                    ],
                )
                .map_err(unavailable)?;
            let mut statements: Vec<Statement> =
                rows.iter().map(statement_of).collect::<Result<_>>()?;
            let more = statements.len() > read.limit;
            statements.truncate(read.limit);
            let next_cursor = match statements.last() {
                Some(last) if more => statement_cursor(last),
                _ => String::new(),
            };
            let mut page = Vec::with_capacity(statements.len());
            for mut statement in statements {
                statement.figures = figures_of(&mut **tx, &statement.statement_id)?;
                statement.provenance = statement_provenance_of(&mut **tx, &statement.statement_id)?;
                let counts = counts_of(&mut **tx, &statement.statement_id)?;
                page.push((statement, counts));
            }
            Ok(StatementPage {
                statements: page,
                next_cursor,
                as_of,
            })
        })
    }

    fn custodial_position(
        &self,
        account_id: &str,
        instrument_id: &str,
        side: Side,
    ) -> Result<Option<CustodialPosition>> {
        let mut conn = self.conn()?;
        let row = conn
            .query_opt(
                &format!(
                    "SELECT {POSITION_COLUMNS}
                       FROM custodial_position
                      WHERE account_id = $1 AND instrument_id = $2 AND side = $3
                        AND NOT removed"
                ),
                &[&account_id, &instrument_id, &side.as_str()],
            )
            .map_err(unavailable)?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(with_lots(&mut *conn, vec![position_of(&row)?])?.pop())
    }

    fn move_positions(
        &self,
        replaced_id: &str,
        instrument_id: &str,
        cause: &Cause,
    ) -> Result<Vec<Settled>> {
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            // Locked, so a row recorded against the placeholder while this runs
            // waits for it rather than landing beside a position already moved.
            let rows = tx
                .query(
                    &format!(
                        "SELECT {POSITION_COLUMNS}
                           FROM custodial_position WHERE instrument_id = $1 AND NOT removed
                          ORDER BY account_id, side
                            FOR UPDATE"
                    ),
                    &[&replaced_id],
                )
                .map_err(unavailable)?;
            let held: Vec<Held> = rows.iter().map(position_of).collect::<Result<_>>()?;
            let placeholders = with_lots(&mut **tx, held.clone())?
                .into_iter()
                .zip(held.into_iter().map(|(_, holding)| holding))
                .collect::<Vec<_>>();

            let mut settled = Vec::new();
            for (placeholder, holding_id) in placeholders {
                let mut moved = CustodialPosition {
                    instrument_id: instrument_id.to_string(),
                    updated_at_ns: cause.committed_at_ns,
                    ..placeholder.clone()
                };

                // Inserted first and conditionally, as `settle` does, so whether
                // the account already holds the instrument on that side is
                // Postgres' decision under the key rather than ours across a read
                // and a write.
                if insert_position(tx, &moved, holding_id.as_deref(), cause)? {
                    moved.last_change = number(tx, &moved, cause)?;
                    settled.push(Settled::Changed {
                        position: moved,
                        previous_quantity: Quantity::ZERO,
                    });
                } else {
                    let row = tx
                        .query_one(
                            &format!(
                                "SELECT {POSITION_COLUMNS}
                                   FROM custodial_position
                                  WHERE account_id = $1 AND instrument_id = $2 AND side = $3
                                    FOR UPDATE"
                            ),
                            &[
                                &moved.account_id,
                                &moved.instrument_id,
                                &moved.side.as_str(),
                            ],
                        )
                        .map_err(unavailable)?;
                    let standing = with_lots(&mut **tx, vec![position_of(&row)?])?
                        .pop()
                        .expect("one position read");

                    if standing.removed || moved.stated_later_than(&standing) {
                        moved.last_change = standing.last_change;
                        update_position(tx, &moved, holding_id.as_deref())?;
                        if standing.removed || moved.differs_from(&standing) {
                            moved.last_change = number(tx, &moved, cause)?;
                            settled.push(Settled::Changed {
                                position: moved,
                                previous_quantity: if standing.removed {
                                    Quantity::ZERO
                                } else {
                                    standing.quantity
                                },
                            });
                        } else {
                            settled.push(Settled::Unchanged { position: moved });
                        }
                    }
                }

                // The placeholder's stays as a tombstone, numbered, so a reader of
                // changes learns it is gone (W2.6, W3.9).
                let mut removed = placeholder.tombstone();
                removed.updated_at_ns = cause.committed_at_ns;
                update_position(tx, &removed, None)?;
                removed.last_change = number(tx, &removed, cause)?;
                settled.push(Settled::Changed {
                    position: removed,
                    previous_quantity: placeholder.quantity,
                });
            }

            Ok(settled)
        })
    }

    fn amend(&self, amendment: Amendment, cause: &Cause) -> Result<Amended> {
        amendment.validate()?;
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            if tx
                .query_opt(
                    "SELECT 1 FROM statement WHERE statement_id = $1 FOR UPDATE",
                    &[&amendment.statement_id],
                )
                .map_err(unavailable)?
                .is_none()
            {
                return Err(StoreError::UnknownStatement(amendment.statement_id.clone()));
            }
            let identifiers = to_json(&amendment.unresolved_identifiers);
            let row = tx
                .query_opt(
                    "SELECT holding_id FROM holding
                      WHERE statement_id = $1 AND account_id = $2 AND side = $3
                        AND (($4::text IS NOT NULL AND instrument_id = $4)
                             OR ($4::text IS NULL AND instrument_id IS NULL
                                 AND identifiers = $5::text::jsonb))
                      ORDER BY holding_id DESC LIMIT 1",
                    &[
                        &amendment.statement_id,
                        &amendment.account_id,
                        &amendment.side.as_str(),
                        &amendment.instrument_id,
                        &identifiers,
                    ],
                )
                .map_err(unavailable)?
                .ok_or_else(|| StoreError::NoSuchRow(amendment.describes()))?;
            let holding_id: String = row.get(0);

            if tx
                .query_opt(
                    "SELECT 1 FROM holding_amendment
                      WHERE holding_id = $1 AND contract_version = $2 AND field = $3",
                    &[&holding_id, &amendment.contract_version, &amendment.field],
                )
                .map_err(unavailable)?
                .is_some()
            {
                return Ok(Amended::Nothing);
            }
            let (raw_record, provenance, pending) =
                edges_of(&mut **tx, std::slice::from_ref(&holding_id))?
                    .remove(&holding_id)
                    .unwrap_or_default();
            let carried = Cost {
                raw_record,
                provenance,
                pending,
                ..Cost::default()
            };
            if amendment.already_carried(&carried) {
                return Ok(Amended::Nothing);
            }

            // The position the row last stated, read before the amendment joins
            // it, so what it said before is what the change is measured against.
            let before = match &amendment.instrument_id {
                None => None,
                Some(instrument_id) => {
                    let found = tx
                        .query_opt(
                            &format!(
                                "SELECT {POSITION_COLUMNS}
                                   FROM custodial_position
                                  WHERE account_id = $1 AND instrument_id = $2 AND side = $3
                                    AND last_holding_id = $4 AND NOT removed
                                    FOR UPDATE"
                            ),
                            &[
                                &amendment.account_id,
                                instrument_id,
                                &amendment.side.as_str(),
                                &holding_id,
                            ],
                        )
                        .map_err(unavailable)?;
                    match found {
                        None => None,
                        Some(row) => with_lots(&mut **tx, vec![position_of(&row)?])?.pop(),
                    }
                }
            };

            // The record it was re-converted from, which for a raw record's
            // backfill is the value itself.
            let raw = amendment.raw_record.clone();
            tx.execute(
                "INSERT INTO holding_amendment (holding_id, contract_version, field, raw_instance,
                                                raw_key, cause_instance_id, cause_acting_for_subject,
                                                cause_correlation_id, cause_causation_id,
                                                committed_at_ns)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                &[
                    &holding_id,
                    &amendment.contract_version,
                    &amendment.field,
                    &raw_instance(&raw),
                    &raw_key(&raw),
                    &cause.instance_id,
                    &cause.acting_for_subject,
                    &cause.correlation_id,
                    &cause.causation_id,
                    &cause.committed_at_ns,
                ],
            )
            .map_err(unavailable)?;
            match amendment.field.as_str() {
                "pending" => insert_edge(
                    tx,
                    &holding_id,
                    &amendment.contract_version,
                    &[],
                    &amendment.pending,
                )?,
                "provenance" => insert_edge(
                    tx,
                    &holding_id,
                    &amendment.contract_version,
                    &amendment.provenance,
                    &[],
                )?,
                _ => {}
            }

            let settled = match before {
                None if amendment.instrument_id.is_none() => Settled::Unresolved,
                None => {
                    // Not the row that last stated its position: what it says now
                    // stands beside it, and the position is unchanged.
                    let position = match &amendment.instrument_id {
                        Some(instrument_id) => {
                            self_position(tx, &amendment.account_id, instrument_id, amendment.side)?
                        }
                        None => None,
                    };
                    match position {
                        Some(position) => Settled::Unchanged { position },
                        None => Settled::Unresolved,
                    }
                }
                Some(before) => {
                    let mut position = CustodialPosition {
                        cost: amendment.applied_to(&before.cost),
                        updated_at_ns: cause.committed_at_ns,
                        ..before.clone()
                    };
                    if position.differs_from(&before) {
                        tx.execute(
                            "UPDATE custodial_position SET updated_at_ns = $1
                              WHERE account_id = $2 AND instrument_id = $3 AND side = $4",
                            &[
                                &cause.committed_at_ns,
                                &position.account_id,
                                &position.instrument_id,
                                &position.side.as_str(),
                            ],
                        )
                        .map_err(unavailable)?;
                        position.last_change = number(tx, &position, cause)?;
                        Settled::Changed {
                            previous_quantity: before.quantity,
                            position,
                        }
                    } else {
                        Settled::Unchanged { position: before }
                    }
                }
            };
            Ok(Amended::Amended(settled))
        })
    }

    fn instruments_held(&self) -> Result<Vec<String>> {
        Ok(self
            .conn()?
            .query(
                "SELECT DISTINCT instrument_id FROM custodial_position
                  WHERE NOT removed
                  ORDER BY instrument_id",
                &[],
            )
            .map_err(unavailable)?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    fn record_activity(&self, activity: Activity, cause: &Cause) -> Result<(Activity, Kept)> {
        check_activity(&activity)?;
        let mut conn = self.conn()?;

        // A redelivery is answered without taking a number.
        if let Some(held) = held_activity(&mut *conn, &activity)? {
            return Ok((held, Kept::AlreadyRecorded));
        }

        // Numbered first, which takes the partition head's row lock and so
        // orders this against every other change: a second delivery racing
        // this one waits on the lock, then meets the unique constraint and
        // rolls back, its number with it, so there is no hole.
        let recorded = self.write_named(&mut conn, |tx| {
            let change = next_change(tx, Chain::Activity, &activity.account_id)?;
            let activity_id = activity.activity_id.clone();
            let units = activity.units.map(|units| units.to_string());
            let inserted = tx
                .execute(
                    "INSERT INTO activity
                            (activity_id, source, account_id, external_account_id,
                             external_activity_id, trade_date, kind, instrument_id, units, record,
                             recorded_at_ns, sequence, previous_sequence, cause_instance_id,
                             cause_acting_for_subject, cause_correlation_id, cause_causation_id)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::text::numeric, $10, $11, $12, $13,
                             $14, $15, $16, $17)
                     ON CONFLICT (source, account_id, external_activity_id) DO NOTHING",
                    &[
                        &activity_id,
                        &activity.source,
                        &activity.account_id,
                        &activity.external_account_id,
                        &activity.external_activity_id,
                        &activity.trade_date,
                        &activity.kind,
                        &activity.instrument_id,
                        &units,
                        &activity.record,
                        &cause.committed_at_ns,
                        &(change.sequence as i64),
                        &(change.previous as i64),
                        &cause.instance_id,
                        &cause.acting_for_subject,
                        &cause.correlation_id,
                        &cause.causation_id,
                    ],
                )
                .map_err(unavailable)?;
            if inserted == 0 {
                tx.undo();
                return Ok(None);
            }
            Ok(Some(change))
        })?;
        let Some(change) = recorded else {
            let held = held_activity(&mut *conn, &activity)?.ok_or_else(|| {
                StoreError::Unavailable("an activity refused as held already is not held".into())
            })?;
            return Ok((held, Kept::AlreadyRecorded));
        };
        Ok((
            Activity {
                recorded: Completed {
                    change,
                    cause: cause.clone(),
                },
                ..activity
            },
            Kept::Recorded,
        ))
    }

    fn activities(&self, read: &ActivitiesRead) -> Result<ActivityPage> {
        read.scope.admit(&read.account_id)?;
        let (after_date, after_sequence) = if read.cursor.is_empty() {
            (String::new(), -1_i64)
        } else {
            let (trade_date, sequence) = from_activity_cursor(&read.cursor)?;
            (trade_date, sequence as i64)
        };
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            let as_of = head(&mut **tx)?;
            let wanted = (read.limit as i64) + 1;
            let since = read.since.map(|since| since as i64);
            // By trade date, or in the order recorded when read since a
            // watermark, the cursor's place compared the same way.
            let rows = match since {
                Some(since) => tx.query(
                    &format!(
                        "SELECT {ACTIVITY_COLUMNS}
                           FROM activity
                          WHERE ($1 = '' OR account_id = $1)
                            AND ($2::text[] IS NULL OR account_id = ANY($2))
                            AND ($3 = '' OR trade_date >= $3)
                            AND ($4 = '' OR trade_date <= $4)
                            AND sequence > $5 AND sequence > $6
                          ORDER BY sequence
                          LIMIT $7"
                    ),
                    &[
                        &read.account_id,
                        &within(&read.scope),
                        &read.trade_date_from,
                        &read.trade_date_to,
                        &since,
                        &after_sequence,
                        &wanted,
                    ],
                ),
                None => tx.query(
                    &format!(
                        "SELECT {ACTIVITY_COLUMNS}
                           FROM activity
                          WHERE ($1 = '' OR account_id = $1)
                            AND ($2::text[] IS NULL OR account_id = ANY($2))
                            AND ($3 = '' OR trade_date >= $3)
                            AND ($4 = '' OR trade_date <= $4)
                            AND (trade_date > $5 OR (trade_date = $5 AND sequence > $6))
                          ORDER BY trade_date, sequence
                          LIMIT $7"
                    ),
                    &[
                        &read.account_id,
                        &within(&read.scope),
                        &read.trade_date_from,
                        &read.trade_date_to,
                        &after_date,
                        &after_sequence,
                        &wanted,
                    ],
                ),
            }
            .map_err(unavailable)?;
            let mut activities: Vec<Activity> =
                rows.iter().map(activity_of).collect::<Result<_>>()?;
            let (re_resolutions, next_cursor) = match since {
                // Since a watermark: the re-resolutions recorded after it, merged
                // with the activities in the order recorded, the read's limit of
                // the two together.
                Some(since) => {
                    let mut re_resolutions: Vec<ReResolution> = tx
                        .query(
                            &format!(
                                "SELECT {RE_RESOLUTION_COLUMNS}
                                   FROM activity_re_resolution r
                                   JOIN activity a USING (activity_id)
                                  WHERE ($1 = '' OR r.account_id = $1)
                                    AND ($2::text[] IS NULL OR r.account_id = ANY($2))
                                    AND ($3 = '' OR a.trade_date >= $3)
                                    AND ($4 = '' OR a.trade_date <= $4)
                                    AND r.sequence > $5 AND r.sequence > $6
                                  ORDER BY r.sequence
                                  LIMIT $7"
                            ),
                            &[
                                &read.account_id,
                                &within(&read.scope),
                                &read.trade_date_from,
                                &read.trade_date_to,
                                &since,
                                &after_sequence,
                                &wanted,
                            ],
                        )
                        .map_err(unavailable)?
                        .iter()
                        .map(re_resolution_of)
                        .collect();
                    let mut merged: Vec<u64> = activities
                        .iter()
                        .map(|activity| activity.recorded.change.sequence)
                        .chain(re_resolutions.iter().map(|re| re.recorded.change.sequence))
                        .collect();
                    merged.sort_unstable();
                    let more = merged.len() > read.limit;
                    let last = if more {
                        merged[read.limit - 1]
                    } else {
                        u64::MAX
                    };
                    activities.retain(|activity| activity.recorded.change.sequence <= last);
                    re_resolutions.retain(|re| re.recorded.change.sequence <= last);
                    (
                        re_resolutions,
                        if more {
                            sequence_cursor(last)
                        } else {
                            String::new()
                        },
                    )
                }
                // By trade date: every re-resolution of the activities answered.
                None => {
                    let more = activities.len() > read.limit;
                    activities.truncate(read.limit);
                    let next_cursor = match activities.last() {
                        Some(last) if more => activity_cursor(last),
                        _ => String::new(),
                    };
                    let answered: Vec<&str> = activities
                        .iter()
                        .map(|activity| activity.activity_id.as_str())
                        .collect();
                    let re_resolutions = if answered.is_empty() {
                        Vec::new()
                    } else {
                        tx.query(
                            &format!(
                                "SELECT {RE_RESOLUTION_COLUMNS}
                                   FROM activity_re_resolution r
                                   JOIN activity a USING (activity_id)
                                  WHERE r.activity_id = ANY($1)
                                  ORDER BY r.sequence"
                            ),
                            &[&answered],
                        )
                        .map_err(unavailable)?
                        .iter()
                        .map(re_resolution_of)
                        .collect()
                    };
                    (re_resolutions, next_cursor)
                }
            };
            let history_from = if read.account_id.is_empty() {
                String::new()
            } else {
                tx.query_opt(
                    "SELECT history_from FROM sync_status WHERE account_id = $1
                      ORDER BY sequence DESC LIMIT 1",
                    &[&read.account_id],
                )
                .map_err(unavailable)?
                .map(|row| row.get(0))
                .unwrap_or_default()
            };
            Ok(ActivityPage {
                activities,
                re_resolutions,
                next_cursor,
                as_of,
                history_from,
            })
        })
    }

    fn re_resolve(&self, mut re: ReResolution, cause: &Cause) -> Result<(ReResolution, Kept)> {
        check_re_resolution(&re)?;
        let mut conn = self.conn()?;
        let named = Activity {
            activity_id: String::new(),
            account_id: re.account_id.clone(),
            external_account_id: String::new(),
            source: re.source.clone(),
            external_activity_id: re.external_activity_id.clone(),
            trade_date: String::new(),
            kind: 0,
            instrument_id: String::new(),
            units: None,
            record: Vec::new(),
            recorded: Completed::default(),
        };
        self.write_named(&mut conn, |tx| {
            let Some(activity) = held_activity(&mut **tx, &named)? else {
                tx.undo();
                return Err(StoreError::NoSuchActivity(activity_named(&re)));
            };
            re.activity_id = activity.activity_id.clone();

            // Numbered first, which takes the partition head's row lock and so
            // orders this against every other change: the latest resolution is
            // read under it, so two re-resolutions naming the same cannot both be
            // recorded. One already recorded rolls back, its number with it.
            let change = next_change(tx, Chain::ReResolution, &re.account_id)?;
            let latest = tx
                .query_opt(
                    &format!(
                        "SELECT {RE_RESOLUTION_COLUMNS}
                           FROM activity_re_resolution r
                           JOIN activity a USING (activity_id)
                          WHERE r.activity_id = $1
                          ORDER BY r.sequence DESC
                          LIMIT 1"
                    ),
                    &[&re.activity_id],
                )
                .map_err(unavailable)?
                .as_ref()
                .map(re_resolution_of);
            if already_resolved(&activity, latest.as_ref(), &re) {
                tx.undo();
                return Ok((re, Kept::AlreadyRecorded));
            }
            tx.execute(
                "INSERT INTO activity_re_resolution
                        (sequence, previous_sequence, activity_id, account_id, instrument_id,
                         provenance, resolved_at_ns, recorded_at_ns, cause_instance_id,
                         cause_acting_for_subject, cause_correlation_id, cause_causation_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                &[
                    &(change.sequence as i64),
                    &(change.previous as i64),
                    &re.activity_id,
                    &re.account_id,
                    &re.instrument_id,
                    &re.provenance,
                    &re.resolved_at_ns,
                    &cause.committed_at_ns,
                    &cause.instance_id,
                    &cause.acting_for_subject,
                    &cause.correlation_id,
                    &cause.causation_id,
                ],
            )
            .map_err(unavailable)?;
            re.recorded = Completed {
                change,
                cause: cause.clone(),
            };
            Ok((re, Kept::Recorded))
        })
    }

    fn record_sync_status(&self, status: SyncStatus, cause: &Cause) -> Result<SyncStatus> {
        let mut conn = self.conn()?;
        self.write_named(&mut conn, |tx| {
            let change = next_change(tx, Chain::SyncStatus, &status.account_id)?;
            // The connection's first: nothing is known of it before this one.
            // Read after numbering, so under the partition's lock: two first
            // sync statuses cannot both be the first.
            let heard_before: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM sync_status
                                     WHERE account_id = $1 AND source = $2
                                       AND external_account_id = $3)",
                    &[
                        &status.account_id,
                        &status.source,
                        &status.external_account_id,
                    ],
                )
                .map_err(unavailable)?
                .get(0);
            let not_known_before = if heard_before {
                String::new()
            } else {
                SYNC_STATUS_NOT_KNOWN_BEFORE.to_string()
            };
            tx.execute(
                "INSERT INTO sync_status
                        (sequence, previous_sequence, account_id, external_account_id, source, state,
                         history_from, record, recorded_at_ns, cause_instance_id,
                         cause_acting_for_subject, cause_correlation_id, cause_causation_id,
                         not_known_before)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
                &[
                    &(change.sequence as i64),
                    &(change.previous as i64),
                    &status.account_id,
                    &status.external_account_id,
                    &status.source,
                    &status.state,
                    &status.history_from,
                    &status.record,
                    &cause.committed_at_ns,
                    &cause.instance_id,
                    &cause.acting_for_subject,
                    &cause.correlation_id,
                    &cause.causation_id,
                    &not_known_before,
                ],
            )
            .map_err(unavailable)?;
            Ok(SyncStatus {
                recorded: Completed {
                    change,
                    cause: cause.clone(),
                },
                not_known_before,
                ..status
            })
        })
    }

    fn sync_statuses(&self, read: &SyncStatusesRead) -> Result<SyncStatusPage> {
        read.scope.admit(&read.account_id)?;
        let ((after_account, after_source, after_external), after_sequence, first) =
            if read.cursor.is_empty() {
                (Default::default(), -1_i64, true)
            } else {
                let (connection, sequence) = from_sync_status_cursor(&read.cursor)?;
                (connection, sequence as i64, false)
            };
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            let as_of = head(&mut **tx)?;
            let wanted = (read.limit as i64) + 1;
            let rows = match read.since {
                Some(since) => tx.query(
                    &format!(
                        "SELECT {SYNC_STATUS_COLUMNS}
                           FROM sync_status
                          WHERE ($1 = '' OR account_id = $1)
                            AND ($2::text[] IS NULL OR account_id = ANY($2))
                            AND sequence > $3 AND sequence > $4
                          ORDER BY sequence
                          LIMIT $5"
                    ),
                    &[
                        &read.account_id,
                        &within(&read.scope),
                        &(since as i64),
                        &after_sequence,
                        &wanted,
                    ],
                ),
                // The latest of each connection, in the order of its account,
                // source and external account.
                None => tx.query(
                    &format!(
                        "SELECT {SYNC_STATUS_COLUMNS}
                           FROM (SELECT DISTINCT ON (account_id, source, external_account_id) *
                                   FROM sync_status
                                  WHERE ($1 = '' OR account_id = $1)
                                    AND ($2::text[] IS NULL OR account_id = ANY($2))
                                  ORDER BY account_id, source, external_account_id, sequence DESC)
                                latest
                          WHERE $3 OR (account_id, source, external_account_id) > ($4, $5, $6)
                          ORDER BY account_id, source, external_account_id
                          LIMIT $7"
                    ),
                    &[
                        &read.account_id,
                        &within(&read.scope),
                        &first,
                        &after_account,
                        &after_source,
                        &after_external,
                        &wanted,
                    ],
                ),
            }
            .map_err(unavailable)?;
            let mut statuses: Vec<SyncStatus> =
                rows.iter().map(sync_status_of).collect::<Result<_>>()?;
            let more = statuses.len() > read.limit;
            statuses.truncate(read.limit);
            let next_cursor = match statuses.last() {
                Some(last) if more => sync_status_cursor(last),
                _ => String::new(),
            };
            Ok(SyncStatusPage {
                statuses,
                next_cursor,
                as_of,
            })
        })
    }

    fn cash_instruments(&self) -> Result<Vec<meridian_domain::money::Resolution>> {
        Ok(self
            .conn()?
            .query(
                "SELECT currency_code, instrument_id, resolved_at_ns, backfilled
                   FROM street_cash_instrument ORDER BY currency_code",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| meridian_domain::money::Resolution {
                code: row.get(0),
                instrument_id: row.get(1),
                resolved_at_ns: row.get(2),
                backfilled: row.get(3),
            })
            .collect())
    }

    fn keep_cash_instrument(&self, resolution: &meridian_domain::money::Resolution) -> Result<()> {
        self.write_named(&mut *self.conn()?, |tx| {
            tx.execute(
                "INSERT INTO street_cash_instrument
                        (currency_code, instrument_id, resolved_at_ns, backfilled)
                 VALUES ($1, $2, $3, $4) ON CONFLICT (currency_code) DO NOTHING",
                &[
                    &resolution.code,
                    &resolution.instrument_id,
                    &resolution.resolved_at_ns,
                    &resolution.backfilled,
                ],
            )
            .map_err(unavailable)
        })?;
        Ok(())
    }

    fn currency_codes(&self) -> Result<Vec<String>> {
        // Every currency column the street's tables hold, as the schema
        // says them: an amount's code beside its number.
        let mut conn = self.conn()?;
        let columns = conn
            .query(
                "SELECT table_name, column_name FROM information_schema.columns
                  WHERE table_schema = current_schema() AND data_type = 'text'
                    AND (column_name = 'currency' OR column_name LIKE '%\\_currency')
                    AND table_name = ANY($1)",
                &[&vec![
                    "holding",
                    "custodial_position",
                    "statement",
                    "statement_figures",
                    "statement_collateral",
                    "holding_lot",
                    "holding_amendment",
                    "activity",
                ]],
            )
            .map_err(unavailable)?;
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let union = columns
            .iter()
            .map(|row| {
                let table: String = row.get(0);
                let column: String = row.get(1);
                format!("SELECT \"{column}\" AS code FROM \"{table}\"")
            })
            .collect::<Vec<_>>()
            .join(" UNION ");
        Ok(conn
            .query(
                &format!(
                    "SELECT DISTINCT code FROM ({union}) codes WHERE code ~ '^[A-Z]{{3}}$' ORDER BY code"
                ),
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }
}

/// The activity held under an activity's source, account and the
/// custodian's identifier, if any.
fn held_activity(client: &mut impl GenericClient, activity: &Activity) -> Result<Option<Activity>> {
    client
        .query_opt(
            &format!(
                "SELECT {ACTIVITY_COLUMNS} FROM activity
                  WHERE source = $1 AND account_id = $2 AND external_activity_id = $3"
            ),
            &[
                &activity.source,
                &activity.account_id,
                &activity.external_activity_id,
            ],
        )
        .map_err(unavailable)?
        .as_ref()
        .map(activity_of)
        .transpose()
}

fn activity_of(row: &Row) -> Result<Activity> {
    Ok(Activity {
        activity_id: row.get(0),
        account_id: row.get(1),
        external_account_id: row.get(2),
        source: row.get(3),
        external_activity_id: row.get(4),
        trade_date: row.get(5),
        kind: row.get(6),
        instrument_id: row.get(7),
        units: reported_quantity_of(row, 8)?,
        record: row.get(9),
        recorded: Completed {
            change: Change {
                sequence: row.get::<_, i64>(11).max(0) as u64,
                previous: row.get::<_, i64>(12).max(0) as u64,
            },
            cause: Cause {
                instance_id: row.get(13),
                acting_for_subject: row.get(14),
                correlation_id: row.get(15),
                causation_id: row.get(16),
                committed_at_ns: row.get(10),
            },
        },
    })
}

fn re_resolution_of(row: &Row) -> ReResolution {
    ReResolution {
        activity_id: row.get(0),
        account_id: row.get(1),
        source: row.get(2),
        external_activity_id: row.get(3),
        instrument_id: row.get(4),
        provenance: row.get(5),
        resolved_at_ns: row.get(6),
        recorded: Completed {
            change: Change {
                sequence: row.get::<_, i64>(8).max(0) as u64,
                previous: row.get::<_, i64>(9).max(0) as u64,
            },
            cause: Cause {
                instance_id: row.get(10),
                acting_for_subject: row.get(11),
                correlation_id: row.get(12),
                causation_id: row.get(13),
                committed_at_ns: row.get(7),
            },
        },
    }
}

fn sync_status_of(row: &Row) -> Result<SyncStatus> {
    Ok(SyncStatus {
        account_id: row.get(0),
        external_account_id: row.get(1),
        source: row.get(2),
        state: row.get(3),
        history_from: row.get(4),
        record: row.get(5),
        recorded: Completed {
            change: Change {
                sequence: row.get::<_, i64>(7).max(0) as u64,
                previous: row.get::<_, i64>(8).max(0) as u64,
            },
            cause: Cause {
                instance_id: row.get(9),
                acting_for_subject: row.get(10),
                correlation_id: row.get(11),
                causation_id: row.get(12),
                committed_at_ns: row.get(6),
            },
        },
        not_known_before: row.get(13),
    })
}

/// The partition's number now.
fn head(client: &mut impl GenericClient) -> Result<u64> {
    let row = client
        .query_one(
            "SELECT sequence FROM partition_head WHERE partition = $1",
            &[&PARTITION],
        )
        .map_err(unavailable)?;
    Ok(row.get::<_, i64>(0).max(0) as u64)
}

/// The partition's next number, and the previous change of `chain` for the
/// account, both taken in the change's own transaction: the head's row lock
/// orders every change, and a rollback takes its number back with it, so
/// there are no holes (design decision 5).
fn next_change(tx: &mut Transaction<'_>, chain: Chain, account_id: &str) -> Result<Change> {
    // The rows this change writes are captured under this sequence (step
    // 3a): the head names the transaction that took it. Where the
    // transaction's rows written before it already took one for the log,
    // this change is that one, so a transaction is one change.
    let sequence: i64 = tx
        .query_one(
            "UPDATE partition_head
                SET sequence = CASE WHEN tx = pg_current_xact_id() AND NOT claimed
                                    THEN sequence ELSE sequence + 1 END,
                    ordinal = CASE WHEN tx = pg_current_xact_id() AND NOT claimed
                                   THEN ordinal ELSE -1 END,
                    tx = pg_current_xact_id(),
                    claimed = true
              WHERE partition = $1
             RETURNING sequence",
            &[&PARTITION],
        )
        .map_err(unavailable)?
        .get(0);
    let previous: i64 = tx
        .query_opt(
            "SELECT sequence FROM account_chain WHERE chain = $1 AND account_id = $2 FOR UPDATE",
            &[&chain.as_str(), &account_id],
        )
        .map_err(unavailable)?
        .map(|row| row.get(0))
        .unwrap_or(0);
    tx.execute(
        "INSERT INTO account_chain (chain, account_id, sequence) VALUES ($1, $2, $3)
         ON CONFLICT (chain, account_id) DO UPDATE SET sequence = EXCLUDED.sequence",
        &[&chain.as_str(), &account_id, &sequence],
    )
    .map_err(unavailable)?;
    Ok(Change {
        sequence: sequence as u64,
        previous: previous as u64,
    })
}

/// A position's change numbered, and recorded on it with who made it.
fn number(tx: &mut Transaction<'_>, position: &CustodialPosition, cause: &Cause) -> Result<Change> {
    let change = next_change(tx, Chain::Position, &position.account_id)?;
    tx.execute(
        "UPDATE custodial_position
            SET sequence = $1, previous_sequence = $2, changed_by_instance = $3,
                changed_for_subject = $4
          WHERE account_id = $5 AND instrument_id = $6 AND side = $7",
        &[
            &(change.sequence as i64),
            &(change.previous as i64),
            &cause.instance_id,
            &cause.acting_for_subject,
            &position.account_id,
            &position.instrument_id,
            &position.side.as_str(),
        ],
    )
    .map_err(unavailable)?;
    Ok(change)
}

/// A statement marked complete, with its change and who caused it.
fn complete(
    tx: &mut Transaction<'_>,
    statement_id: &str,
    change: Change,
    cause: &Cause,
) -> Result<()> {
    tx.execute(
        "UPDATE statement
            SET completed_at_ns = $1, completion_sequence = $2, completion_previous = $3,
                cause_instance_id = $4, cause_acting_for_subject = $5,
                cause_correlation_id = $6, cause_causation_id = $7
          WHERE statement_id = $8 AND completed_at_ns IS NULL",
        &[
            &cause.committed_at_ns,
            &(change.sequence as i64),
            &(change.previous as i64),
            &cause.instance_id,
            &cause.acting_for_subject,
            &cause.correlation_id,
            &cause.causation_id,
            &statement_id,
        ],
    )
    .map_err(unavailable)?;
    Ok(())
}

/// A statement's figures and their collateral, as it was opened.
fn insert_figures(tx: &mut Transaction<'_>, statement: &Statement) -> Result<()> {
    for (place, figures) in statement.figures.iter().enumerate() {
        let (buying_power, buying_power_currency) = money_columns(&figures.buying_power);
        let (margin_requirement, margin_requirement_currency) =
            money_columns(&figures.margin_requirement);
        let (maintenance_excess, maintenance_excess_currency) =
            money_columns(&figures.maintenance_excess);
        let (initial_margin, initial_margin_currency) = money_columns(&figures.initial_margin);
        let (variation_margin, variation_margin_currency) =
            money_columns(&figures.variation_margin);
        let (net_liquidation, net_liquidation_currency) = money_columns(&figures.net_liquidation);
        let parameters: [&(dyn ToSql + Sync); 15] = [
            &statement.statement_id,
            &figures.segment,
            &(place as i32),
            &buying_power,
            &buying_power_currency,
            &margin_requirement,
            &margin_requirement_currency,
            &maintenance_excess,
            &maintenance_excess_currency,
            &initial_margin,
            &initial_margin_currency,
            &variation_margin,
            &variation_margin_currency,
            &net_liquidation,
            &net_liquidation_currency,
        ];
        tx.execute(
            "INSERT INTO statement_figures
                    (statement_id, segment, ordinal, buying_power, buying_power_currency,
                     margin_requirement, margin_requirement_currency, maintenance_excess,
                     maintenance_excess_currency, initial_margin, initial_margin_currency,
                     variation_margin, variation_margin_currency, net_liquidation,
                     net_liquidation_currency)
             VALUES ($1, $2, $3, $4::text::numeric, $5, $6::text::numeric, $7,
                     $8::text::numeric, $9, $10::text::numeric, $11, $12::text::numeric, $13,
                     $14::text::numeric, $15)",
            &parameters,
        )
        .map_err(unavailable)?;
        for (ordinal, balance) in figures.collateral.iter().enumerate() {
            let (value, value_currency) = money_columns(&balance.value);
            let (after, after_currency) = money_columns(&balance.value_after_haircut);
            let haircut = balance.haircut.map(|haircut| haircut.to_string());
            let identifiers = to_json(&balance.unresolved_identifiers);
            let parameters: [&(dyn ToSql + Sync); 14] = [
                &statement.statement_id,
                &figures.segment,
                &(ordinal as i32),
                &balance.direction.as_str(),
                &balance.instrument_id,
                &identifiers,
                &balance.quantity.to_string(),
                &value,
                &value_currency,
                &haircut,
                &after,
                &after_currency,
                &balance.held_at,
                &balance.reusable,
            ];
            tx.execute(
                "INSERT INTO statement_collateral
                        (statement_id, segment, ordinal, direction, instrument_id, identifiers,
                         quantity, value, value_currency, haircut, value_after_haircut,
                         value_after_haircut_currency, held_at, reusable)
                 VALUES ($1, $2, $3, $4, $5, $6::text::jsonb, $7::text::numeric,
                         $8::text::numeric, $9, $10::text::numeric, $11::text::numeric, $12, $13,
                         $14)",
                &parameters,
            )
            .map_err(unavailable)?;
        }
    }
    Ok(())
}

/// A statement's figures, by segment, each with its collateral in order.
fn figures_of(client: &mut impl GenericClient, statement_id: &str) -> Result<Vec<Figures>> {
    let mut figures: Vec<Figures> = client
        .query(
            "SELECT segment, buying_power::text, buying_power_currency,
                    margin_requirement::text, margin_requirement_currency,
                    maintenance_excess::text, maintenance_excess_currency,
                    initial_margin::text, initial_margin_currency,
                    variation_margin::text, variation_margin_currency,
                    net_liquidation::text, net_liquidation_currency
               FROM statement_figures WHERE statement_id = $1 ORDER BY ordinal, segment",
            &[&statement_id],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| {
            Ok(Figures {
                segment: row.get(0),
                buying_power: money_of(row, 1, 2)?,
                margin_requirement: money_of(row, 3, 4)?,
                maintenance_excess: money_of(row, 5, 6)?,
                initial_margin: money_of(row, 7, 8)?,
                variation_margin: money_of(row, 9, 10)?,
                net_liquidation: money_of(row, 11, 12)?,
                collateral: Vec::new(),
            })
        })
        .collect::<Result<_>>()?;
    for row in client
        .query(
            "SELECT segment, direction, instrument_id, identifiers::text, quantity::text,
                    value::text, value_currency, haircut::text, value_after_haircut::text,
                    value_after_haircut_currency, held_at, reusable
               FROM statement_collateral WHERE statement_id = $1 ORDER BY segment, ordinal",
            &[&statement_id],
        )
        .map_err(unavailable)?
    {
        let segment: String = row.get(0);
        let direction: String = row.get(1);
        let balance = Collateral {
            direction: Direction::parse(&direction).ok_or_else(|| {
                StoreError::Unavailable(format!(
                    "a stored direction, {direction}, is neither posted nor received"
                ))
            })?,
            instrument_id: row.get(2),
            unresolved_identifiers: from_json(row.get(3)),
            quantity: quantity_of(&row, 4)?,
            value: money_of(&row, 5, 6)?,
            haircut: reported_quantity_of(&row, 7)?,
            value_after_haircut: money_of(&row, 8, 9)?,
            held_at: row.get(10),
            reusable: row.get(11),
        };
        if let Some(figures) = figures.iter_mut().find(|f| f.segment == segment) {
            figures.collateral.push(balance);
        }
    }
    // In the order the statement gave them.
    Ok(figures)
}

fn counts_of(client: &mut impl GenericClient, statement_id: &str) -> Result<Counts> {
    let row = client
        .query_one(
            "SELECT count(*),
                    count(*) FILTER (WHERE instrument_id IS NOT NULL),
                    count(*) FILTER (WHERE instrument_id IS NULL)
               FROM holding WHERE statement_id = $1",
            &[&statement_id],
        )
        .map_err(unavailable)?;

    let received: i64 = row.get(0);
    let resolved: i64 = row.get(1);
    let unresolved: i64 = row.get(2);

    Ok(Counts {
        received: received as u32,
        resolved: resolved as u32,
        unresolved: unresolved as u32,
    })
}

/// A plugin's scope as a parameter: the accounts, or NULL for every account.
fn within(scope: &Scope) -> Option<Vec<String>> {
    match scope {
        Scope::Everything => None,
        Scope::Within(accounts) => Some(accounts.iter().cloned().collect()),
    }
}

/// Positions with the lots, sub-balances and available split of the rows that
/// last stated them, read in one go.
fn with_lots(client: &mut impl GenericClient, held: Vec<Held>) -> Result<Vec<CustodialPosition>> {
    let holding_ids: Vec<String> = held.iter().filter_map(|(_, id)| id.clone()).collect();
    let mut lots: std::collections::HashMap<String, Vec<Lot>> = std::collections::HashMap::new();
    let mut encumbrances: std::collections::HashMap<String, Vec<Encumbrance>> =
        std::collections::HashMap::new();
    type Split = (Option<Quantity>, Option<Quantity>, i32);
    let mut splits: std::collections::HashMap<String, Split> = std::collections::HashMap::new();
    let mut edges = edges_of(client, &holding_ids)?;
    if !holding_ids.is_empty() {
        for row in client
            .query(
                "SELECT holding_id, kind, quantity::text, available, source_code, pledgee,
                        held_at, segment, detail
                   FROM holding_encumbrance WHERE holding_id = ANY($1)
                  ORDER BY holding_id, ordinal",
                &[&holding_ids],
            )
            .map_err(unavailable)?
        {
            encumbrances
                .entry(row.get(0))
                .or_default()
                .push(Encumbrance {
                    kind: row.get(1),
                    quantity: quantity_of(&row, 2)?,
                    available: row.get(3),
                    source_code: row.get(4),
                    pledgee: row.get(5),
                    held_at: row.get(6),
                    segment: row.get(7),
                    detail: row.get(8),
                });
        }
        for row in client
            .query(
                "SELECT holding_id, available_quantity::text, not_available_quantity::text,
                        available_basis
                   FROM holding WHERE holding_id = ANY($1)",
                &[&holding_ids],
            )
            .map_err(unavailable)?
        {
            splits.insert(
                row.get(0),
                (
                    reported_quantity_of(&row, 1)?,
                    reported_quantity_of(&row, 2)?,
                    row.get(3),
                ),
            );
        }
        for row in client
            .query(
                "SELECT holding_id, quantity::text, cost::text, cost_currency, acquired_date
                   FROM holding_lot WHERE holding_id = ANY($1) ORDER BY holding_id, ordinal",
                &[&holding_ids],
            )
            .map_err(unavailable)?
        {
            lots.entry(row.get(0)).or_default().push(Lot {
                quantity: quantity_of(&row, 1)?,
                cost: money_of(&row, 2, 3)?,
                acquired_date: row.get(4),
            });
        }
    }
    Ok(held
        .into_iter()
        .map(|(mut position, holding_id)| {
            if let Some(id) = holding_id {
                if let Some((raw_record, provenance, pending)) = edges.remove(&id) {
                    position.cost.raw_record = raw_record;
                    position.cost.provenance = provenance;
                    position.cost.pending = pending;
                }
                if let Some(found) = lots.remove(&id) {
                    position.cost.lots = found;
                }
                if let Some(found) = encumbrances.remove(&id) {
                    position.cost.encumbrances = found;
                }
                if let Some((available, not_available, basis)) = splits.remove(&id) {
                    position.cost.available_quantity = available;
                    position.cost.not_available_quantity = not_available;
                    position.cost.available_basis = basis;
                }
            }
            position
        })
        .collect())
}

/// Replace the position, and say what it was.
///
/// Three statements rather than one clever one. The insert makes the row exist
/// and does nothing if it already did; the select then locks a row that is
/// certainly there and reads what it held; the update replaces it. A single
/// upsert would be shorter and could not report the previous value under
/// concurrency, and the previous value is what the event carries. A change
/// is numbered in the same transaction; a row saying what was held takes no
/// number, so the numbers have no holes.
fn settle(
    tx: &mut Transaction<'_>,
    holding: &Holding,
    instrument_id: String,
    as_of_date: &str,
    cause: &Cause,
) -> Result<Settled> {
    let mut position = CustodialPosition {
        account_id: holding.account_id.clone(),
        instrument_id,
        side: holding.side,
        quantity: holding.quantity,
        settle_date_quantity: holding.settle_date_quantity,
        market_value: holding.market_value.clone(),
        // Not the struct's: no request carries the flag from contract 31
        // (C7), so a row recorded now is false, and so is the position it
        // settles.
        also_counted_in_cash: false,
        cost: holding.cost.clone(),
        last_statement_id: holding.statement_id.clone(),
        as_of_date: as_of_date.to_string(),
        updated_at_ns: cause.committed_at_ns,
        last_change: Change::default(),
        removed: false,
    };

    if insert_position(tx, &position, Some(&holding.holding_id), cause)? {
        position.last_change = number(tx, &position, cause)?;
        return Ok(Settled::Changed {
            position,
            previous_quantity: Quantity::ZERO,
        });
    }

    let before = tx
        .query_one(
            &format!(
                "SELECT {POSITION_COLUMNS}
                   FROM custodial_position
                  WHERE account_id = $1 AND instrument_id = $2 AND side = $3
                    FOR UPDATE"
            ),
            &[
                &position.account_id,
                &position.instrument_id,
                &position.side.as_str(),
            ],
        )
        .map_err(unavailable)?;
    let before = with_lots(&mut *tx, vec![position_of(&before)?])?
        .pop()
        .expect("one position read");

    position.last_change = before.last_change;
    update_position(tx, &position, Some(&holding.holding_id))?;

    // Compared as numbers, so a statement restating 12.5 as 12.50 announces no
    // change; the row still takes the scale it was restated with.
    Ok(if position.differs_from(&before) {
        position.last_change = number(tx, &position, cause)?;
        Settled::Changed {
            position,
            previous_quantity: if before.removed {
                Quantity::ZERO
            } else {
                before.quantity
            },
        }
    } else {
        Settled::Unchanged { position }
    })
}

/// Make the position exist, unless one is already held under its key. True
/// when this made it.
fn insert_position(
    tx: &mut Transaction<'_>,
    position: &CustodialPosition,
    holding_id: Option<&str>,
    cause: &Cause,
) -> Result<bool> {
    let (market_value, currency) = money_columns(&position.market_value);
    let (cost_basis, cost_basis_currency) = money_columns(&position.cost.cost_basis);
    let (average_cost, average_cost_currency) = money_columns(&position.cost.average_cost);
    let (margin_requirement, margin_requirement_currency) =
        money_columns(&position.cost.margin_requirement);
    let settle_date_quantity = position.settle_date_quantity.map(|q| q.to_string());
    let parameters: [&(dyn ToSql + Sync); 20] = [
        &position.account_id,
        &position.instrument_id,
        &position.side.as_str(),
        &position.quantity.to_string(),
        &settle_date_quantity,
        &market_value,
        &currency,
        &position.last_statement_id,
        &position.as_of_date,
        &position.updated_at_ns,
        &position.also_counted_in_cash,
        &cost_basis,
        &cost_basis_currency,
        &average_cost,
        &average_cost_currency,
        &margin_requirement,
        &margin_requirement_currency,
        &holding_id,
        &cause.instance_id,
        &cause.acting_for_subject,
    ];
    Ok(tx
        .execute(
            "INSERT INTO custodial_position
                    (account_id, instrument_id, side, quantity, settle_date_quantity,
                     market_value, currency, last_statement_id, as_of_date, updated_at_ns,
                     also_counted_in_cash, cost_basis, cost_basis_currency, average_cost,
                     average_cost_currency, margin_requirement, margin_requirement_currency,
                     last_holding_id, changed_by_instance, changed_for_subject)
             VALUES ($1, $2, $3, $4::text::numeric, $5::text::numeric, $6::text::numeric, $7,
                     $8, $9, $10, $11, $12::text::numeric, $13, $14::text::numeric, $15,
                     $16::text::numeric, $17, $18, $19, $20)
             ON CONFLICT (account_id, instrument_id, side) DO NOTHING",
            &parameters,
        )
        .map_err(unavailable)?
        == 1)
}

/// Replace what the position under this key says with what `position` says,
/// its lots being `holding_id`'s.
fn update_position(
    tx: &mut Transaction<'_>,
    position: &CustodialPosition,
    holding_id: Option<&str>,
) -> Result<()> {
    let (market_value, currency) = money_columns(&position.market_value);
    let (cost_basis, cost_basis_currency) = money_columns(&position.cost.cost_basis);
    let (average_cost, average_cost_currency) = money_columns(&position.cost.average_cost);
    let (margin_requirement, margin_requirement_currency) =
        money_columns(&position.cost.margin_requirement);
    let settle_date_quantity = position.settle_date_quantity.map(|q| q.to_string());
    let parameters: [&(dyn ToSql + Sync); 19] = [
        &position.quantity.to_string(),
        &settle_date_quantity,
        &market_value,
        &currency,
        &position.last_statement_id,
        &position.as_of_date,
        &position.updated_at_ns,
        &position.account_id,
        &position.instrument_id,
        &position.side.as_str(),
        &position.also_counted_in_cash,
        &cost_basis,
        &cost_basis_currency,
        &average_cost,
        &average_cost_currency,
        &margin_requirement,
        &margin_requirement_currency,
        &holding_id,
        &position.removed,
    ];
    tx.execute(
        "UPDATE custodial_position
            SET quantity = $1::text::numeric, settle_date_quantity = $2::text::numeric,
                market_value = $3::text::numeric, currency = $4,
                last_statement_id = $5, as_of_date = $6, updated_at_ns = $7,
                also_counted_in_cash = $11, cost_basis = $12::text::numeric,
                cost_basis_currency = $13, average_cost = $14::text::numeric,
                average_cost_currency = $15, margin_requirement = $16::text::numeric,
                margin_requirement_currency = $17, last_holding_id = $18, removed = $19
          WHERE account_id = $8 AND instrument_id = $9 AND side = $10",
        &parameters,
    )
    .map_err(unavailable)?;
    Ok(())
}

/// A statement from a row selected as [`STATEMENT_COLUMNS`] lists it, its
/// figures read apart.
fn statement_of(row: &Row) -> Result<Statement> {
    let completed_at: Option<i64> = row.get(10);
    Ok(Statement {
        statement_id: row.get(0),
        source: row.get(1),
        external_statement_id: row.get(2),
        as_of_date: row.get(3),
        read_at_ns: row.get(4),
        expected_rows: row.get::<_, i32>(5).max(0) as u32,
        account_id: row.get(6),
        external_account_id: row.get(7),
        institution: row.get(8),
        figures: Vec::new(),
        currency_assumed: row.get(9),
        security_interest: row.get(17),
        raw_record: raw_of(row, 18, 19),
        provenance: Vec::new(),
        completed: completed_at.map(|committed_at_ns| Completed {
            change: Change {
                sequence: row.get::<_, i64>(11).max(0) as u64,
                previous: row.get::<_, i64>(12).max(0) as u64,
            },
            cause: Cause {
                instance_id: row.get(13),
                acting_for_subject: row.get(14),
                correlation_id: row.get(15),
                causation_id: row.get(16),
                committed_at_ns,
            },
        }),
    })
}

/// A custodial position from a row selected as [`POSITION_COLUMNS`] lists
/// it, and the row whose lots it carries, read apart.
fn position_of(row: &Row) -> Result<Held> {
    Ok((
        CustodialPosition {
            account_id: row.get(0),
            instrument_id: row.get(1),
            side: side_of(row, 2)?,
            quantity: quantity_of(row, 3)?,
            settle_date_quantity: reported_quantity_of(row, 4)?,
            market_value: money_of(row, 5, 6)?,
            last_statement_id: row.get(7),
            as_of_date: row.get(8),
            updated_at_ns: row.get(9),
            also_counted_in_cash: row.get(10),
            cost: Cost {
                cost_basis: money_of(row, 11, 12)?,
                average_cost: money_of(row, 13, 14)?,
                lots: Vec::new(),
                margin_requirement: money_of(row, 15, 16)?,
                available_quantity: None,
                not_available_quantity: None,
                available_basis: 0,
                encumbrances: Vec::new(),
                raw_record: None,
                provenance: Vec::new(),
                pending: Vec::new(),
            },
            last_change: Change {
                sequence: row.get::<_, i64>(17).max(0) as u64,
                previous: row.get::<_, i64>(18).max(0) as u64,
            },
            removed: row.get(19),
        },
        row.get(20),
    ))
}

/// A position under its key, if one stands, with what its row carried.
fn self_position(
    tx: &mut Transaction<'_>,
    account_id: &str,
    instrument_id: &str,
    side: Side,
) -> Result<Option<CustodialPosition>> {
    let row = tx
        .query_opt(
            &format!(
                "SELECT {POSITION_COLUMNS}
                   FROM custodial_position
                  WHERE account_id = $1 AND instrument_id = $2 AND side = $3 AND NOT removed"
            ),
            &[&account_id, &instrument_id, &side.as_str()],
        )
        .map_err(unavailable)?;
    match row {
        None => Ok(None),
        Some(row) => Ok(with_lots(&mut *tx, vec![position_of(&row)?])?.pop()),
    }
}

fn raw_instance(raw: &Option<RawRecord>) -> String {
    raw.as_ref()
        .map(|raw| raw.instance_id.clone())
        .unwrap_or_default()
}

fn raw_key(raw: &Option<RawRecord>) -> String {
    raw.as_ref().map(|raw| raw.key.clone()).unwrap_or_default()
}

/// A raw record's reference from its two columns, or none where both are empty.
fn raw_of(row: &Row, instance: usize, key: usize) -> Option<RawRecord> {
    let instance_id: String = row.get(instance);
    let key: String = row.get(key);
    (!instance_id.is_empty() || !key.is_empty()).then_some(RawRecord { instance_id, key })
}

/// A row's provenance and pending quantities, as first recorded (`amended_in`
/// empty) or as a backfill added them (its contract version).
fn insert_edge(
    tx: &mut Transaction<'_>,
    holding_id: &str,
    amended_in: &str,
    provenance: &[Provenance],
    pending: &[Pending],
) -> Result<()> {
    for (ordinal, held) in provenance.iter().enumerate() {
        tx.execute(
            "INSERT INTO holding_provenance (holding_id, ordinal, field, kind, raw_instance,
                                             raw_key, source, person, rule, amended_in,
                                             date_basis)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            &[
                &holding_id,
                &(ordinal as i32),
                &held.field,
                &held.kind,
                &raw_instance(&held.raw_record),
                &raw_key(&held.raw_record),
                &held.source,
                &held.person,
                &held.rule,
                &amended_in,
                &held.date_basis,
            ],
        )
        .map_err(unavailable)?;
    }
    for (ordinal, held) in pending.iter().enumerate() {
        tx.execute(
            "INSERT INTO holding_pending (holding_id, ordinal, value_date, quantity, amended_in)
             VALUES ($1, $2, $3, $4::text::numeric, $5)",
            &[
                &holding_id,
                &(ordinal as i32),
                &held.value_date,
                &held.quantity.to_string(),
                &amended_in,
            ],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// What each row carries now of what the edge keeps (contract v11): its raw
/// record, provenance and pending quantities as first recorded, each filled
/// from a backfill's amendment where the row as first recorded carried none.
type Edge = (Option<RawRecord>, Vec<Provenance>, Vec<Pending>);

fn edges_of(
    client: &mut impl GenericClient,
    holding_ids: &[String],
) -> Result<std::collections::HashMap<String, Edge>> {
    use std::collections::HashMap;
    let mut out: HashMap<String, Edge> = HashMap::new();
    if holding_ids.is_empty() {
        return Ok(out);
    }
    for row in client
        .query(
            "SELECT holding_id, raw_instance, raw_key FROM holding WHERE holding_id = ANY($1)",
            &[&holding_ids],
        )
        .map_err(unavailable)?
    {
        out.entry(row.get(0)).or_default().0 = raw_of(&row, 1, 2);
    }
    for row in client
        .query(
            "SELECT holding_id, raw_instance, raw_key FROM holding_amendment
              WHERE holding_id = ANY($1) AND field = 'raw_record'
              ORDER BY committed_at_ns",
            &[&holding_ids],
        )
        .map_err(unavailable)?
    {
        let edge = out.entry(row.get(0)).or_default();
        if edge.0.is_none() {
            edge.0 = raw_of(&row, 1, 2);
        }
    }
    let mut provenance: HashMap<(String, bool), Vec<Provenance>> = HashMap::new();
    for row in client
        .query(
            "SELECT holding_id, field, kind, raw_instance, raw_key, source, person, rule,
                    amended_in, date_basis
               FROM holding_provenance WHERE holding_id = ANY($1)
              ORDER BY holding_id, amended_in, ordinal",
            &[&holding_ids],
        )
        .map_err(unavailable)?
    {
        let amended: String = row.get(8);
        provenance
            .entry((row.get(0), amended.is_empty()))
            .or_default()
            .push(Provenance {
                field: row.get(1),
                kind: row.get(2),
                raw_record: raw_of(&row, 3, 4),
                source: row.get(5),
                person: row.get(6),
                rule: row.get(7),
                date_basis: row.get(9),
            });
    }
    let mut pending: HashMap<(String, bool), Vec<Pending>> = HashMap::new();
    for row in client
        .query(
            "SELECT holding_id, value_date, quantity::text, amended_in
               FROM holding_pending WHERE holding_id = ANY($1)
              ORDER BY holding_id, amended_in, ordinal",
            &[&holding_ids],
        )
        .map_err(unavailable)?
    {
        let amended: String = row.get(3);
        pending
            .entry((row.get(0), amended.is_empty()))
            .or_default()
            .push(Pending {
                value_date: row.get(1),
                quantity: quantity_of(&row, 2)?,
            });
    }
    for id in holding_ids {
        let edge = out.entry(id.clone()).or_default();
        edge.1 = provenance
            .remove(&(id.clone(), true))
            .or_else(|| provenance.remove(&(id.clone(), false)))
            .unwrap_or_default();
        edge.2 = pending
            .remove(&(id.clone(), true))
            .or_else(|| pending.remove(&(id.clone(), false)))
            .unwrap_or_default();
    }
    Ok(out)
}

/// A statement's provenance, in its order.
fn statement_provenance_of(
    client: &mut impl GenericClient,
    statement_id: &str,
) -> Result<Vec<Provenance>> {
    client
        .query(
            "SELECT field, kind, raw_instance, raw_key, source, person, rule, date_basis
               FROM statement_provenance WHERE statement_id = $1 ORDER BY ordinal",
            &[&statement_id],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| {
            Ok(Provenance {
                field: row.get(0),
                kind: row.get(1),
                raw_record: raw_of(row, 2, 3),
                source: row.get(4),
                person: row.get(5),
                rule: row.get(6),
                date_basis: row.get(7),
            })
        })
        .collect()
}

fn side_of(row: &Row, column: usize) -> Result<Side> {
    let text: String = row.get(column);
    Side::parse(&text).ok_or_else(|| {
        StoreError::Unavailable(format!(
            "a stored side, {text}, is neither long nor short, which the table's check refuses"
        ))
    })
}

fn quantity_of(row: &Row, column: usize) -> Result<Quantity> {
    exact_of(row, column).map(Quantity::new)
}

/// A quantity the venue may not have reported: NULL is absent, not zero.
fn reported_quantity_of(row: &Row, column: usize) -> Result<Option<Quantity>> {
    match row.get::<_, Option<String>>(column) {
        None => Ok(None),
        Some(_) => quantity_of(row, column).map(Some),
    }
}

/// An amount and its currency, or absent where the venue reported none: the
/// two columns are NULL together, which a check holds them to.
fn money_of(row: &Row, amount: usize, currency: usize) -> Result<Option<Money>> {
    match row.get::<_, Option<String>>(amount) {
        None => Ok(None),
        Some(_) => Ok(Some(Money::new(
            exact_of(row, amount)?,
            row.get::<_, Option<String>>(currency).unwrap_or_default(),
        ))),
    }
}

/// An amount as the two columns it is kept in, both NULL where it is absent.
fn money_columns(money: &Option<Money>) -> (Option<String>, Option<String>) {
    match money {
        None => (None, None),
        Some(money) => (Some(money.amount.to_string()), Some(money.currency.clone())),
    }
}

/// A `numeric` read as the text Postgres writes for it. One that does not
/// read is a column holding what no path here writes and the constraints
/// refuse, so it is reported rather than defaulted.
fn exact_of(row: &Row, column: usize) -> Result<Exact> {
    let text: String = row.get(column);
    text.parse().map_err(|why| {
        StoreError::Unavailable(format!(
            "a stored number, {text}, does not read back: {why}"
        ))
    })
}

/// The identifiers as JSON, hand-built because there are three string fields
/// and pulling in a serialiser for them would be a dependency to keep current
/// forever.
fn to_json(identifiers: &[Identifier]) -> String {
    let mut out = String::from("[");
    for (index, identifier) in identifiers.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            r#"{{"scheme":{},"value":{},"source":{}}}"#,
            quote(&identifier.scheme),
            quote(&identifier.value),
            quote(&identifier.source)
        ));
    }
    out.push(']');
    out
}

fn quote(value: &str) -> String {
    let mut out = String::from("\"");
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The inverse, equally hand-rolled and equally narrow: it reads exactly what
/// `to_json` writes and nothing else.
fn from_json(text: String) -> Vec<Identifier> {
    let mut identifiers = Vec::new();
    for object in text.trim_matches(['[', ']'].as_slice()).split("},") {
        let mut scheme = String::new();
        let mut value = String::new();
        let mut source = String::new();

        for (key, found) in [
            ("\"scheme\":", &mut scheme),
            ("\"value\":", &mut value),
            ("\"source\":", &mut source),
        ] {
            if let Some(start) = object.find(key) {
                let rest = &object[start + key.len()..];
                if let Some(opening) = rest.find('"') {
                    let body = &rest[opening + 1..];
                    let mut collected = String::new();
                    let mut characters = body.chars();
                    while let Some(character) = characters.next() {
                        match character {
                            '\\' => match characters.next() {
                                Some('n') => collected.push('\n'),
                                Some('r') => collected.push('\r'),
                                Some('t') => collected.push('\t'),
                                Some(escaped) => collected.push(escaped),
                                None => break,
                            },
                            '"' => break,
                            character => collected.push(character),
                        }
                    }
                    *found = collected;
                }
            }
        }

        if !scheme.is_empty() || !value.is_empty() {
            identifiers.push(Identifier {
                scheme,
                value,
                source,
            });
        }
    }
    identifiers
}

/// The history table, the baseline for a database that predates it, and then
/// everything outstanding in order.
fn apply_migrations(conn: &mut Connection, clock: &dyn meridian_clock::Clock) -> Result<()> {
    conn.batch_execute(migrations::HISTORY)
        .map_err(unavailable)?;
    adopt_existing_schema(conn, clock)?;

    let applied = applied_version(conn)?;
    apply_each(conn, migrations::MIGRATIONS, applied, clock)
}

/// Each migration of `migrations` after `applied`, in its own transaction
/// with the row recording it. A table one makes is captured before anything
/// after it writes rows (review-core-3b E), where the log is installed. Not
/// rows the same file writes into a table it also makes: those escape the
/// log, so a migration that makes a captured table and fills it is two
/// files. Public for a test that runs migrations of its own this way.
pub fn apply_each(
    client: &mut postgres::Client,
    migrations: &[migrations::Migration],
    applied: Option<i64>,
    clock: &dyn meridian_clock::Clock,
) -> Result<()> {
    for migration in migrations {
        if applied.is_some_and(|at| at >= migration.version) {
            continue;
        }

        // The migration and the row recording it commit together, its changes
        // dated by the clock read in it and naming no writer (decisions/031
        // rule 3; review A1c N1). A failure part way leaves everything before
        // it applied and recorded, and the one that failed neither, so running
        // again resumes rather than repeats.
        transaction::write(&mut *client, unavailable, |tx| {
            let at_ns = clock.now_ns();
            CHANGES
                .prepare(&mut **tx, meridian_changes::token::Token::default(), at_ns)
                .map_err(unavailable)?;
            tx.batch_execute(migration.sql).map_err(unavailable)?;
            CHANGES.capture_new_tables(&mut **tx).map_err(unavailable)?;
            migrations::record(tx, migration, at_ns)?;
            Ok(())
        })?;
    }
    Ok(())
}

/// Tables that mean the street store's schema is already here, whatever record of it
/// exists. `position` is in the list because a database old enough to carry
/// that name is exactly the one adoption is for.
const LEDGER_TABLES: &[&str] = &["statement", "holding", "custodial_position", "position"];

/// A database made before this history existed has the tables and no record of
/// them. Recording the baseline is right where re-running it would be wrong:
/// the first migration creates tables that already hold statements, and
/// creating `custodial_position` fresh beside an old `position` leaves a full
/// table and an empty one with nothing to say which is which.
///
/// Recognised by the tables themselves rather than by a flag, because a flag
/// would have to have been written by the code that did not have one.
fn adopt_existing_schema(conn: &mut Connection, clock: &dyn meridian_clock::Clock) -> Result<()> {
    if applied_version(conn)?.is_some() {
        return Ok(());
    }

    let mut present = false;
    for table in LEDGER_TABLES {
        if table_exists(conn, table)? {
            present = true;
            break;
        }
    }
    if !present {
        return Ok(());
    }

    let baseline = &migrations::MIGRATIONS[0];
    transaction::write(&mut *conn, unavailable, |tx| {
        migrations::record(tx, baseline, clock.now_ns())?;
        Ok(())
    })
}

fn applied_version(conn: &mut Connection) -> Result<Option<i64>> {
    let row = conn
        .query_opt("SELECT max(version) FROM schema_migration", &[])
        .map_err(unavailable)?;
    Ok(row.and_then(|row| row.get::<_, Option<i64>>(0)))
}

fn table_exists(conn: &mut Connection, table: &str) -> Result<bool> {
    Ok(conn
        .query_opt(
            "SELECT 1 FROM information_schema.tables
              WHERE table_schema = current_schema() AND table_name = $1",
            &[&table],
        )
        .map_err(unavailable)?
        .is_some())
}

fn unavailable(failed: impl std::error::Error + 'static) -> StoreError {
    // With each cause, because this driver's own message for most failures
    // is the words "db error" and everything useful is one level down; and
    // its SQLSTATE, so a query cancelled at the serving session's
    // statement_timeout is answered with this component's own refusal for
    // load (the resilience spec's section 10a).
    StoreError::Unavailable(meridian_changes::serving::described(&failed))
}

/// The street store's change log, read a page at a time (step 3a).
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
