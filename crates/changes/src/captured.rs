//! The change log a store captures in Postgres: every row its transactions
//! write, in the same transaction, numbered from its partition's head row.
//!
//! The instrument store, the street store and the conductor's configuration
//! store each write many tables from many paths. Their log is taken where no
//! path can miss it: a trigger on each of the store's tables appends the row
//! written -- its table, what was done to it and its columns -- to
//! `{prefix}_change` under the partition's next sequence, one sequence per
//! transaction, taken from the head row with the head row's lock, so a
//! rollback takes it back and there are no holes. The same trigger is the
//! fence: a writer names its epoch in each of its transactions
//! (`meridian.{prefix}_epoch`, [`Spec::prepare`]), and a commit under any
//! other epoch than the head row's is refused in its own transaction
//! (SQLSTATE `MF001`). A connection naming none -- the
//! migration Job -- is no writer and is not fenced.
//!
//! The log starts where it was installed: a store that held rows before keeps
//! the state they make as its first sequence, never kept, so a follower
//! asking from the start is told it is behind and reloads the partition at
//! its head (`kept_from`).

use postgres::GenericClient;

use crate::{check_kept, origin, Change, Page, ReadChangesReply, ReadError, CONTROL, FENCED};

/// The SQLSTATE a fenced commit is refused with.
///
/// (Integrity at rest's scrub of a captured log: [`Spec::scrub`].)
pub const FENCED_STATE: &str = "MF001";

/// What a store captures, and where.
#[derive(Debug, Clone, Copy)]
pub struct Spec {
    /// The component whose store this is, as its records name it: the
    /// conductor's for the configuration store.
    pub component: &'static str,
    /// Names the change table (`{prefix}_change`), the trigger function and
    /// the connection's epoch setting.
    pub prefix: &'static str,
    /// The head table, one row per partition, and the partition the store's
    /// changes are numbered in.
    pub head: &'static str,
    pub partition: &'static str,
    /// Every table whose rows are the store's changes.
    pub tables: &'static [&'static str],
    /// The store's tables that are not its changes, each with why: a cache
    /// another source fills again, or working state the record never was.
    /// Named so a test can hold every table to one list or the other.
    pub not_captured: &'static [(&'static str, &'static str)],
    /// What the store's tail publishes besides the log's page, once for each
    /// committed transaction, whether or not the log is followed: a small
    /// event a component that needs no rows hears (the configuration store's
    /// access announcement, contract 32 row 28). None for a store with none.
    pub announce: Option<Announce>,
}

/// Publishes one committed transaction's announcement on the bus.
pub type Announce = fn(&meridian_bus::Bus, &Change);

impl Spec {
    /// Every partition the log keeps: the store's own, and `control`.
    pub fn partitions(&self) -> [&'static str; 2] {
        [self.partition, CONTROL]
    }

    fn change_table(&self) -> String {
        format!("{}_change", self.prefix)
    }

    /// Re-read the log (step 3b, integrity at rest): every row's digest
    /// checked against its body, a row kept before digests given its own, a
    /// row that no longer matches named by its partition's first bad
    /// sequence. Postgres verifies each page's checksum as it reads it.
    pub fn scrub(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<crate::integrity::Scrubbed, postgres::Error> {
        match self.scrub_pages(client) {
            Err(failed) => match crate::integrity::page_finding(
                &failed,
                &format!("a page of {} failed its checksum", self.change_table()),
            ) {
                Some(finding) => Ok(crate::integrity::Scrubbed {
                    findings: vec![finding],
                    ..Default::default()
                }),
                None => Err(failed),
            },
            scrubbed => scrubbed,
        }
    }

    /// INTERIM(v32): a captured log's scrub reads it whole and does not complete past a size;
    /// status says since when (batch k2, item 10) until v32 walks it under its bound.
    fn scrub_pages(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<crate::integrity::Scrubbed, postgres::Error> {
        let change = self.change_table();
        let filled = client.execute(
            &format!(
                "UPDATE {change} SET digest = sha256(convert_to(body::text, 'UTF8'))
                  WHERE digest IS NULL"
            ),
            &[],
        )?;
        let checked = client
            .query_one(&format!("SELECT count(*) FROM {change}"), &[])?
            .get::<_, i64>(0) as u64;
        let findings = client
            .query(
                &format!(
                    "SELECT partition, min(sequence), min(committed_at_ns) FROM {change}
                      WHERE digest <> sha256(convert_to(body::text, 'UTF8'))
                      GROUP BY partition ORDER BY partition"
                ),
                &[],
            )?
            .iter()
            .map(|row| crate::integrity::Finding {
                partition: row.get(0),
                sequence: row.get::<_, i64>(1) as u64,
                committed_at_ns: row.get(2),
                what: "a row does not match its digest: the record changed beneath the store"
                    .to_string(),
            })
            .collect();
        Ok(crate::integrity::Scrubbed {
            checked,
            filled,
            findings,
        })
    }

    /// The connection setting a writer names its epoch in.
    pub fn epoch_setting(&self) -> String {
        format!("meridian.{}_epoch", self.prefix)
    }

    /// The connection setting a writer names its token's generation in.
    pub fn generation_setting(&self) -> String {
        format!("meridian.{}_generation", self.prefix)
    }

    /// The connection setting a writer names the deployment's time in.
    pub fn now_setting(&self) -> String {
        format!("meridian.{}_now_ns", self.prefix)
    }

    /// The SQL that installs the log: run by the store's `migrate`, after its
    /// numbered migrations, every time; each statement may run again.
    pub fn install_sql(&self) -> String {
        self.install_sql_for(self.tables)
    }

    /// [`Spec::install_sql`] for the captured tables the schema holds.
    fn install_sql_for(&self, tables: &[&str]) -> String {
        let head = self.head;
        let partition = self.partition;
        let change = self.change_table();
        let prefix = self.prefix;
        let epoch_setting = self.epoch_setting();
        let generation_setting = self.generation_setting();
        let now_setting = self.now_setting();
        // The refusal's words, inside a SQL literal.
        let fenced = FENCED.replace('\'', "''");
        let any_rows = tables
            .iter()
            .map(|table| format!("EXISTS (SELECT 1 FROM {table})"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let mut sql = format!(
            "CREATE TABLE IF NOT EXISTS {head} (
                partition text   PRIMARY KEY,
                sequence  bigint NOT NULL CHECK (sequence >= 0)
            );
            ALTER TABLE {head}
                ADD COLUMN IF NOT EXISTS epoch     bigint  NOT NULL DEFAULT 1,
                ADD COLUMN IF NOT EXISTS origin    text    NOT NULL DEFAULT '',
                ADD COLUMN IF NOT EXISTS kept_from bigint,
                ADD COLUMN IF NOT EXISTS tx        xid8,
                ADD COLUMN IF NOT EXISTS ordinal   integer NOT NULL DEFAULT 0,
                ADD COLUMN IF NOT EXISTS claimed   boolean NOT NULL DEFAULT false;
            -- The token's generation (M2 3.1, 3.3), compared before the
            -- epoch: 0, absent, until the migrate's seed stamps the
            -- record's (2.5) or a takeover raises it.
            ALTER TABLE {head}
                ADD COLUMN IF NOT EXISTS generation integer NOT NULL DEFAULT 0
                    CHECK (generation >= 0);
            -- The database's identity the writer last saw, on the control
            -- row (contract v30, stage C): a new timeline raises the epoch.
            ALTER TABLE {head}
                ADD COLUMN IF NOT EXISTS database_identity text NOT NULL DEFAULT '';
            INSERT INTO {head} (partition, sequence) VALUES ('{partition}', 0), ('{CONTROL}', 0)
                ON CONFLICT (partition) DO NOTHING;
            -- What the store held before its log began is not in it: a
            -- follower with nothing is told to reload, never handed a log
            -- that would leave those rows out. A head already past 0 says
            -- so by itself; at 0, the rows held are numbered 1, never kept.
            UPDATE {head} SET sequence = 1
             WHERE partition = '{partition}' AND kept_from IS NULL AND sequence = 0
               AND ({any_rows});
            UPDATE {head} SET kept_from = sequence + 1 WHERE kept_from IS NULL;
            CREATE TABLE IF NOT EXISTS {change} (
                partition       text    NOT NULL,
                sequence        bigint  NOT NULL CHECK (sequence > 0),
                ordinal         integer NOT NULL CHECK (ordinal >= 0),
                epoch           bigint  NOT NULL,
                -- NULL for a change made here: the partition's own origin.
                origin          text,
                committed_at_ns bigint  NOT NULL,
                kind            text    NOT NULL,
                body            jsonb   NOT NULL,
                PRIMARY KEY (partition, sequence, ordinal)
            );
            -- Each row's digest, SHA-256 of its body as text (step 3b,
            -- integrity at rest): checked when it is read and by the scrub.
            ALTER TABLE {change} ADD COLUMN IF NOT EXISTS digest bytea;
            CREATE TABLE IF NOT EXISTS {prefix}_integrity_finding (
                id              bigserial PRIMARY KEY,
                partition       text   NOT NULL,
                sequence        bigint NOT NULL,
                committed_at_ns bigint NOT NULL,
                what            text   NOT NULL,
                member          text   NOT NULL,
                origin          text   NOT NULL,
                found_at_ns     bigint NOT NULL,
                UNIQUE (partition, sequence, what)
            );
            CREATE TABLE IF NOT EXISTS {prefix}_scrub (
                started_at_ns  bigint PRIMARY KEY,
                finished_at_ns bigint NOT NULL,
                checked        bigint NOT NULL,
                filled         bigint NOT NULL,
                findings       bigint NOT NULL,
                member         text   NOT NULL
            );
            CREATE OR REPLACE FUNCTION {prefix}_capture() RETURNS trigger
                LANGUAGE plpgsql AS $f$
            DECLARE
                h    record;
                mine text := current_setting('{epoch_setting}', true);
                named text := current_setting('{generation_setting}', true);
                gen  integer;
                seq  bigint;
                ord  integer;
                body jsonb;
            BEGIN
                SELECT epoch, generation, tx INTO h FROM {head} WHERE partition = '{partition}' FOR UPDATE;
                -- The token's compare (M2 3.1, 3.3), generation then
                -- epoch: lower refused, equal passes, higher raises the
                -- head to it and passes. A writer naming an epoch and no
                -- generation -- an older binary, after a rollback --
                -- is compared by its epoch alone, at the head's generation.
                IF mine IS NOT NULL AND mine <> '' THEN
                    gen := coalesce(nullif(named, '')::integer, h.generation);
                    IF (gen, mine::bigint) < (h.generation, h.epoch) THEN
                        RAISE EXCEPTION USING ERRCODE = '{FENCED_STATE}',
                            MESSAGE = format('{fenced} (this writer''s %s at generation %s, the partition''s %s at generation %s)',
                                             mine, gen, h.epoch, h.generation);
                    ELSIF (gen, mine::bigint) > (h.generation, h.epoch) THEN
                        UPDATE {head} SET generation = gen, epoch = mine::bigint
                         WHERE partition = '{partition}';
                        h.epoch := mine::bigint;
                    END IF;
                END IF;
                IF h.tx IS DISTINCT FROM pg_current_xact_id() THEN
                    UPDATE {head} SET sequence = sequence + 1, tx = pg_current_xact_id(), ordinal = 0,
                                      claimed = false
                     WHERE partition = '{partition}' RETURNING sequence, ordinal INTO seq, ord;
                ELSE
                    UPDATE {head} SET ordinal = ordinal + 1
                     WHERE partition = '{partition}' RETURNING sequence, ordinal INTO seq, ord;
                END IF;
                IF TG_LEVEL = 'STATEMENT' THEN
                    body := '{{}}'::jsonb;
                ELSIF TG_OP = 'DELETE' THEN
                    body := to_jsonb(OLD);
                ELSE
                    body := to_jsonb(NEW);
                END IF;
                INSERT INTO {change} (partition, sequence, ordinal, epoch, committed_at_ns, kind, body,
                                      digest)
                VALUES ('{partition}', seq, ord, h.epoch,
                        coalesce(nullif(current_setting('{now_setting}', true), '')::bigint, 0),
                        TG_TABLE_NAME || '.' || lower(TG_OP), body,
                        sha256(convert_to(body::text, 'UTF8')));
                -- Heard after commit by the tail's publisher, once a
                -- transaction: Postgres folds a channel's equal payloads.
                PERFORM pg_notify('{prefix}_changes', '');
                RETURN NULL;
            END
            $f$;
            "
        );
        for table in tables {
            sql.push_str(&self.triggers_sql(table));
        }
        sql
    }

    /// The triggers that capture one table's rows.
    fn triggers_sql(&self, table: &str) -> String {
        let prefix = self.prefix;
        format!(
            "DROP TRIGGER IF EXISTS {prefix}_captured ON {table};
            CREATE TRIGGER {prefix}_captured AFTER INSERT OR DELETE ON {table}
                FOR EACH ROW EXECUTE FUNCTION {prefix}_capture();
            DROP TRIGGER IF EXISTS {prefix}_captured_update ON {table};
            CREATE TRIGGER {prefix}_captured_update AFTER UPDATE ON {table}
                FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*)
                EXECUTE FUNCTION {prefix}_capture();
            DROP TRIGGER IF EXISTS {prefix}_captured_truncate ON {table};
            CREATE TRIGGER {prefix}_captured_truncate AFTER TRUNCATE ON {table}
                FOR EACH STATEMENT EXECUTE FUNCTION {prefix}_capture();
            "
        )
    }

    /// In a migration's own transaction, after its SQL and before it writes
    /// rows of its own (a backfill): each of the store's tables the schema
    /// holds that is not captured yet -- one the migration just made --
    /// given its capture triggers, so those rows are in the log. Where no
    /// log is installed yet, nothing: the log, installed after, starts from
    /// what the store holds (`kept_from`). [`Spec::install`], run after the
    /// migrations, installs every table's again as it always does.
    pub fn capture_new_tables(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<(), postgres::Error> {
        let logged: bool = client
            .query_one(
                "SELECT to_regprocedure($1) IS NOT NULL",
                &[&format!("{}_capture()", self.prefix)],
            )?
            .get(0);
        if !logged {
            return Ok(());
        }
        let bare: Vec<String> = client
            .query(
                "SELECT name FROM unnest($1::text[]) AS name
                  WHERE to_regclass(name) IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM pg_trigger
                                     WHERE tgrelid = to_regclass(name) AND tgname = $2)",
                &[
                    &self
                        .tables
                        .iter()
                        .map(|t| t.to_string())
                        .collect::<Vec<_>>(),
                    &format!("{}_captured", self.prefix),
                ],
            )?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        for table in &bare {
            client.batch_execute(&self.triggers_sql(table))?;
        }
        Ok(())
    }

    /// Install the log; see [`Spec::install_sql`]. Done once per version of
    /// it: a log installed as this one would be is left alone, so a
    /// migration takes no table's lock it does not need. Where writers are
    /// running -- a rolling upgrade's migration Job -- each try waits at most
    /// a few seconds for a table's lock and is tried again, never deadlocking
    /// the store's writers for longer than one of their transactions.
    pub fn install(&self, client: &mut impl GenericClient) -> Result<(), postgres::Error> {
        let present: Vec<String> = client
            .query(
                "SELECT name FROM unnest($1::text[]) AS name WHERE to_regclass(name) IS NOT NULL",
                &[&self
                    .tables
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<Vec<_>>()],
            )?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        let present: Vec<&str> = present.iter().map(String::as_str).collect();
        let sql = self.install_sql_for(&present);
        let print = fingerprint(&sql);
        if self.installed(client, &print, present.len())? {
            return Ok(());
        }
        let mut attempt = 0u32;
        loop {
            // One simple query, so one implicit transaction: its bound is
            // `SET LOCAL`, gone with it, never left on the session a pooler
            // hands on (the record-store interface, 3.7).
            let tried = client.batch_execute(&format!(
                "SET LOCAL lock_timeout = '3s';
                 {sql}
                 COMMENT ON FUNCTION {prefix}_capture() IS '{print}';",
                prefix = self.prefix
            ));
            match tried {
                Ok(()) => return Ok(()),
                Err(failed) if attempt < 30 && contended(&failed) => {
                    attempt += 1;
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "a migration's retry on a contended lock, between statements on a \
                                  session client: no transaction is open across it"
                    )]
                    std::thread::sleep(std::time::Duration::from_millis(100 * u64::from(attempt)));
                }
                Err(failed) => return Err(failed),
            }
        }
    }

    /// Whether this version of the log is installed: its function carries
    /// this fingerprint and every captured table its triggers.
    fn installed(
        &self,
        client: &mut impl GenericClient,
        print: &str,
        tables: usize,
    ) -> Result<bool, postgres::Error> {
        let row = client.query_one(
            "SELECT obj_description(to_regprocedure($1), 'pg_proc'),
                    (SELECT count(*) FROM pg_trigger t
                      WHERE t.tgname = $2 AND t.tgrelid = ANY(
                            SELECT to_regclass(name) FROM unnest($3::text[]) AS name))",
            &[
                &format!("{}_capture()", self.prefix),
                &format!("{}_captured", self.prefix),
                &self
                    .tables
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<Vec<_>>(),
            ],
        )?;
        let described: Option<String> = row.get(0);
        let triggers: i64 = row.get(1);
        Ok(described.as_deref() == Some(print) && triggers == tables as i64)
    }

    /// Name the writer's token and the deployment's time in the transaction
    /// `client` is in, as its first statement: its commits are fenced by the
    /// one (generation then epoch, M2 3.1) and dated by the other. A token
    /// whose epoch is absent names none: no writer, not fenced. Both last that transaction only
    /// (`set_config(.., true)`), never the session, so a pooler in
    /// transaction mode, which hands each transaction any backend, changes
    /// nothing (the record-store interface, 3.7). Outside a transaction it
    /// names nothing.
    pub fn prepare(
        &self,
        client: &mut impl GenericClient,
        token: crate::token::Token,
        now_ns: i64,
    ) -> Result<(), postgres::Error> {
        let (epoch, generation) = if token.epoch == 0 {
            (String::new(), String::new())
        } else {
            (token.epoch.to_string(), token.generation.to_string())
        };
        client.execute(
            "SELECT set_config($1, $2, true), set_config($3, $4, true), set_config($5, $6, true)",
            &[
                &self.epoch_setting(),
                &epoch,
                &self.generation_setting(),
                &generation,
                &self.now_setting(),
                &now_ns.to_string(),
            ],
        )?;
        Ok(())
    }

    /// The partition's token now, the head row given this deployment as its
    /// origin where it had none: what a writer adopts at start.
    pub fn adopt(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<crate::token::Token, postgres::Error> {
        client.execute(
            &format!(
                "UPDATE {} SET origin = $1 WHERE origin = '' AND $1 <> ''",
                self.head
            ),
            &[&origin()],
        )?;
        self.head_token(client)
    }

    /// The partition's token now, as its head row says.
    pub fn head_token(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<crate::token::Token, postgres::Error> {
        let row = client.query_one(
            &format!(
                "SELECT generation, epoch FROM {} WHERE partition = $1",
                self.head
            ),
            &[&self.partition],
        )?;
        Ok(crate::token::Token {
            generation: u32::try_from(row.get::<_, i32>(0)).unwrap_or_default(),
            epoch: u64::try_from(row.get::<_, i64>(1)).unwrap_or_default(),
        })
    }

    /// Whether the store's migrate has stamped the record's generation on
    /// the heads ([`Self::stamp_generation`]): the partition's head past
    /// generation 0, the token a writer would adopt. What a writer told
    /// the record waits for before it adopts (M2 2.5, 3.1; debug-245-r7):
    /// one that adopted at generation 0 was refused by its own head once
    /// the stamp landed under it.
    pub fn stamped(&self, client: &mut impl GenericClient) -> Result<bool, postgres::Error> {
        Ok(self.head_token(client)?.generation > 0)
    }

    /// Stamp each head row still at generation 0 (absent) with the record's
    /// `generation`, its epoch unchanged: what the store's migrate does
    /// once it has seeded its seat (M2 2.5; the CTO's check of 2026-12-13),
    /// so no head sits at generation 0 with a live epoch, which any token
    /// of a later generation would beat whatever its epoch. A head a
    /// takeover or a restore stamped already is left as it is.
    pub fn stamp_generation(
        &self,
        client: &mut impl GenericClient,
        generation: u32,
    ) -> Result<u64, postgres::Error> {
        client.execute(
            &format!(
                "UPDATE {} SET generation = $1 WHERE generation = 0",
                self.head
            ),
            &[&i32::try_from(generation).unwrap_or(i32::MAX)],
        )
    }

    /// Take the store over: raise the epoch of its partition and its control
    /// partition, and record who took it over and why (`WriterTookOver`, in
    /// `{prefix}_writer_took_over`), in one transaction; answer the new
    /// epoch, which the writer taking over adopts. Every commit under the
    /// old one fails.
    pub fn take_over(
        &self,
        client: &mut postgres::Client,
        by: &crate::TookOver,
    ) -> Result<crate::token::Token, postgres::Error> {
        crate::transaction::write(
            client,
            |failed| failed,
            |tx| {
                crate::end_deposed_writers(&mut **tx, &[self.head])?;
                self.raise(tx, by)
            },
        )
    }

    /// Follow the database's timeline for the writer at epoch `mine`
    /// (contract v30, stage C; [`crate::timeline`]): on a new one, the epoch
    /// raised as a takeover raises it, the takeover recorded with
    /// [`crate::timeline::DATABASE_TIMELINE`] by `member`, in one
    /// transaction, and adopted by `fence` before it can be read
    /// ([`crate::Fence::adopt_committing`]). Answers what was found, and the
    /// identity now.
    pub fn follow_timeline(
        &self,
        client: &mut postgres::Client,
        fence: &crate::Fence,
        member: &str,
    ) -> Result<(crate::timeline::Timeline, String), postgres::Error> {
        let mine = fence.epoch();
        let mut by = crate::TookOver {
            member: member.to_string(),
            previous: String::new(),
            why: crate::timeline::DATABASE_TIMELINE.to_string(),
            at_ns: crate::now_ns(),
            token: None,
            items: Vec::new(),
        };
        // Where this process's writer holds its seat through the record, a
        // new timeline re-takes it there, under a fresh epoch, before the
        // heads are raised to it (M2 4.6). The re-take runs before the
        // store's transaction: none is held across the record's call.
        if let Some(retake) = crate::seat::retake_of(self.component) {
            match crate::timeline::moved_from(client, self.head, CONTROL, mine)? {
                false => {}
                true => match retake(&by, mine) {
                    Ok(token) => by.token = Some(token),
                    Err(why) => {
                        return Ok((crate::timeline::Timeline::NotRetaken(why), String::new()))
                    }
                },
            }
        }
        crate::transaction::write_ending(
            client,
            |failed| failed,
            |tx| crate::timeline::follow(tx, self.head, CONTROL, mine, |tx| self.raise(tx, &by)),
            |(found, identity, raised), commit| {
                // Its own raise is its token, whole as the raise answered
                // it, before the raise can be read (R9).
                match raised {
                    Some(token) => fence.adopt_committing(token, || commit.commit()),
                    None => commit.commit(),
                }?;
                Ok((found, identity))
            },
        )
    }

    /// Raise the epoch of the partition and its control partition, and
    /// record who raised it and why, in `tx`: answer the epoch. The
    /// captured stores' one raise: a takeover's ([`Spec::take_over`], once
    /// it has ended the deposed writers) and a new timeline's
    /// ([`Spec::follow_timeline`]). Answers the token raised to.
    pub fn raise(
        &self,
        tx: &mut postgres::Transaction<'_>,
        by: &crate::TookOver,
    ) -> Result<crate::token::Token, postgres::Error> {
        // Every head row first, the control partition's before the rest
        // (as the book's and the lake's raises take them), then the epoch
        // from what they hold: a raise still committing -- its COMMIT
        // waiting on a synchronous standby -- holds the rows it raised, and
        // a max read before they are taken is that raise's own epoch again
        // (debug-234, 2026-12-12: two takeover rows at one epoch).
        tx.execute(
            &format!(
                "SELECT 1 FROM {} WHERE partition = '{CONTROL}' FOR UPDATE",
                self.head
            ),
            &[],
        )?;
        tx.execute(
            &format!(
                "SELECT 1 FROM {} WHERE partition <> '{CONTROL}' ORDER BY partition FOR UPDATE",
                self.head
            ),
            &[],
        )?;
        let (generation, epoch): (i32, i64) = match by.token {
            // The record's token (M2 2.3, 4.1 step 2): the heads raised to
            // it, both parts, none minted here. A head above it refuses,
            // nothing written (3.3, lower); one at it is raised already
            // (equal).
            Some(token) => {
                let held = tx
                    .query_one(
                        &format!(
                            "SELECT generation, epoch FROM {} WHERE partition IN ($1, '{CONTROL}')
                              ORDER BY generation DESC, epoch DESC LIMIT 1",
                            self.head
                        ),
                        &[&self.partition],
                    )
                    .map(|row| stored(row.get(0), row.get(1)))?;
                let took_over = format!("{}_writer_took_over", self.prefix);
                let Some(to) = raise_to_token(tx, token, held, &took_over, &by.member)? else {
                    return Ok(token);
                };
                tx.execute(
                    &format!(
                        "UPDATE {} SET generation = $2, epoch = $3
                          WHERE partition IN ($1, '{CONTROL}')",
                        self.head
                    ),
                    &[&self.partition, &to.0, &to.1],
                )?;
                to
            }
            // A sole member's raise (no lease, no seat): one past the
            // greatest head, as before. A writer holding its seat through
            // the record mints none: refused by name (M2 3.2).
            None => {
                mints_none_where_seated(tx, self.component)?;
                let row = tx.query_one(
                    &format!(
                        "WITH raised AS (
                            UPDATE {head} SET epoch = (SELECT max(epoch) + 1 FROM {head}),
                                              generation = (SELECT max(generation) FROM {head})
                             WHERE partition IN ($1, '{CONTROL}') RETURNING generation, epoch)
                         SELECT max(generation), max(epoch) FROM raised",
                        head = self.head
                    ),
                    &[&self.partition],
                )?;
                (row.get(0), row.get(1))
            }
        };
        let partitions = vec![self.partition.to_string(), CONTROL.to_string()];
        tx.execute(
            &format!(
                "INSERT INTO {}_writer_took_over
                    (generation, epoch, member, partitions, why, origin, at_ns)
                 VALUES ($7, $1, $2, $3, $4, $5, $6)",
                self.prefix
            ),
            &[
                &epoch,
                &by.member,
                &partitions,
                &by.why,
                &origin(),
                &by.at_ns,
                &generation,
            ],
        )?;
        // And in the control partition, in the same transaction (contract
        // v30, stage D): the record the conductor reads.
        self.log_control(
            tx,
            &crate::records::Record::TookOver(crate::records::took_over(
                self.component,
                by,
                partitions,
                epoch as u64,
            )),
            by.at_ns,
        )?;
        Ok(stored(generation, epoch))
    }
}

/// Raise each of `above` -- an item the record answered above the seat's
/// token (M2 2.3, 4.1 step 2) -- to its own token, in `table` keyed by
/// `key`, a head a move let go (state `let-go`) left as it is; one whose head holds a token
/// above the item's is another writer's, and refused as a fenced raise is
/// (`raise_to_token`), nothing written.
pub fn raise_items_above(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    key: &str,
    above: &[(String, crate::token::Token)],
    took_over: &str,
    member: &str,
) -> std::result::Result<(), postgres::Error> {
    for (item, token) in above {
        let Some(row) = tx.query_opt(
            &format!("SELECT generation, epoch FROM {table} WHERE {key} = $1 AND state = 'open'"),
            &[item],
        )?
        else {
            continue;
        };
        let held = stored(row.get(0), row.get(1));
        if held > *token {
            // Refused by name, the transaction ended.
            raise_to_token(tx, *token, held, took_over, member)?;
        }
        if held < *token {
            tx.execute(
                &format!("UPDATE {table} SET generation = $2, epoch = $3 WHERE {key} = $1"),
                &[
                    item,
                    &i32::try_from(token.generation).unwrap_or(i32::MAX),
                    &i64::try_from(token.epoch).unwrap_or(i64::MAX),
                ],
            )?;
        }
    }
    Ok(())
}

/// Each head a move let go (state `let-go`) that the take's answer gives
/// its group in database `here`, in `table` keyed by `key`: stamped to
/// its item's token -- never below the seat's -- its state unchanged, only
/// where below (M2 4.1 step 2: every head, let-go included; 3.3: a take
/// still raises its token, and it admits nothing; DL 2026-12-20, rows 5f's
/// stopped questions, A, and rows 5h's questions, 3). The items are the
/// take's own answer (4.1 step 1), never the head's `writer_group`, which
/// a copy names its target's before the record does. Under the heads'
/// locks its raise holds: an open or a reopen under a token before this
/// take's that comes after is refused at the head as fenced, and one that
/// came first is open, and raised with the open heads. Nothing where no
/// seat was taken through the record. The one rule of the book's raise and
/// the lake's.
pub fn stamp_let_go(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    key: &str,
    by: &crate::TookOver,
    here: u32,
) -> std::result::Result<(), postgres::Error> {
    let Some(seat) = by.token else {
        return Ok(());
    };
    let (mut let_go, mut generations, mut epochs) = (Vec::new(), Vec::new(), Vec::new());
    for held in &by.items {
        if by.lives_elsewhere(&held.item, here) {
            continue;
        }
        let to = held.assigned.token.max(seat);
        let_go.push(held.item.clone());
        generations.push(i32::try_from(to.generation).unwrap_or(i32::MAX));
        epochs.push(i64::try_from(to.epoch).unwrap_or(i64::MAX));
    }
    tx.execute(
        &format!(
            "UPDATE {table} AS head
                SET generation = given.generation, epoch = given.epoch
               FROM unnest($1::text[], $2::integer[], $3::bigint[])
                    AS given(item, generation, epoch)
              WHERE head.{key} = given.item AND head.state = 'let-go'
                AND (head.generation, head.epoch) < (given.generation, given.epoch)"
        ),
        &[&let_go, &generations, &epochs],
    )?;
    Ok(())
}

/// The greatest generation any of `heads` -- a database's head tables,
/// each with its `generation` -- holds, as a subquery: what a statement
/// that makes a head row compares the maker's generation with, in itself
/// (M2 3.3, a head first made; DL 2026-12-18 N1). A head is made only at or
/// above it; a database with no head row has nothing to compare (M2 10.14).
pub fn greatest_generation_of(heads: &[&str]) -> String {
    let each: Vec<String> = heads
        .iter()
        .map(|table| format!("SELECT generation FROM {table}"))
        .collect();
    format!(
        "(SELECT coalesce(max(generation), 0) FROM ({}) AS heads)",
        each.join(" UNION ALL ")
    )
}

/// A head not made under `mine` because `heads` hold a later generation
/// ([`greatest_generation_of`]): refused as fenced, that generation carried
/// and the epoch absent, as a stamped head refuses (M2 3.3).
pub fn made_below(
    tx: &mut postgres::Transaction<'_>,
    heads: &[&str],
    mine: crate::token::Token,
) -> std::result::Result<crate::Fenced, postgres::Error> {
    let greatest: i32 = tx
        .query_one(&format!("SELECT {}", greatest_generation_of(heads)), &[])?
        .get(0);
    Ok(crate::Fenced {
        mine,
        head: crate::token::Token {
            generation: u32::try_from(greatest).unwrap_or_default(),
            epoch: 0,
        },
    })
}

/// A token as a head row stores it, either part read below 0 as absent.
pub fn stored(generation: i32, epoch: i64) -> crate::token::Token {
    crate::token::Token {
        generation: u32::try_from(generation).unwrap_or_default(),
        epoch: u64::try_from(epoch).unwrap_or_default(),
    }
}

/// A raise to the record's token `to` against `held`, the greatest token
/// the heads it raises hold, compared generation then epoch (M2 3.1, 3.3),
/// in `tx`: the token to raise them to, as stored, where `to` is above;
/// none where they hold it already and the store's takeover row at that
/// epoch, in `took_over`, is `member`'s own (raised); and below -- or equal
/// with no row of its own there, the token minted twice for another writer
/// (review-b1-pr2 A-F1, B-3) -- refused as a fenced commit is, nothing
/// written. The raise of every store that takes its seat through the
/// record: none mints here.
pub fn raise_to_token(
    tx: &mut postgres::Transaction<'_>,
    to: crate::token::Token,
    held: crate::token::Token,
    took_over: &str,
    member: &str,
) -> Result<Option<(i32, i64)>, postgres::Error> {
    let stored = (
        i32::try_from(to.generation).unwrap_or(i32::MAX),
        i64::try_from(to.epoch).unwrap_or(i64::MAX),
    );
    let refused = |tx: &mut postgres::Transaction<'_>, why: &str| {
        let said = format!(
            "{FENCED} (this writer's {} at generation {}, {why})",
            to.epoch, to.generation
        )
        .replace('\'', "''");
        tx.batch_execute(&format!(
            "DO $refused$ BEGIN RAISE EXCEPTION USING ERRCODE = '{FENCED_STATE}',
                MESSAGE = '{said}';
             END $refused$"
        ))
    };
    if held > to {
        refused(
            tx,
            &format!(
                "the partition's {} at generation {}",
                held.epoch, held.generation
            ),
        )?;
    }
    if held == to {
        let own = tx
            .query_opt(
                &format!(
                    "SELECT 1 FROM {took_over}
                      WHERE generation = $1 AND epoch = $2 AND member = $3 LIMIT 1"
                ),
                &[&stored.0, &stored.1, &member],
            )?
            .is_some();
        if !own {
            refused(
                tx,
                "the partition's already, raised by another writer's takeover",
            )?;
        }
    }
    Ok((held < to).then_some(stored))
}

/// Refuse a raise with no token in `tx`, by name ([`crate::seat::MINTS_NONE`]),
/// where `component`'s writer holds its seat through the record (M2 3.2;
/// review-b1-pr2 A-F2, B-3): only a sole member, which holds no seat, mints
/// its own epoch.
pub fn mints_none_where_seated(
    tx: &mut postgres::Transaction<'_>,
    component: &str,
) -> Result<(), postgres::Error> {
    if crate::seat::retake_of(component).is_none() {
        return Ok(());
    }
    let words = crate::seat::MINTS_NONE.replace('\'', "''");
    tx.batch_execute(&format!(
        "DO $refused$ BEGIN RAISE EXCEPTION USING MESSAGE = '{words}'; END $refused$"
    ))
}

impl Spec {
    /// Append one of the store's own records to its `control` partition in
    /// `tx` (contract v30, stage D; [`crate::records`]): the next sequence
    /// from the control head row, under that row's lock and its epoch now,
    /// its digest beside it as every captured change's. Nothing here applies
    /// it: a follower's captured apply passes over a kind that is no table's.
    pub fn log_control(
        &self,
        tx: &mut postgres::Transaction<'_>,
        record: &crate::records::Record,
        at_ns: i64,
    ) -> Result<(), postgres::Error> {
        log_control_named(tx, self.prefix, self.head, record, at_ns)
    }

    /// The greatest epoch the store's heads hold, its partition's or its
    /// control's: what its migrate seeds its seat in the ownership record
    /// from (M2 2.5). 0 before any was raised.
    pub fn seed_epoch(&self, client: &mut impl GenericClient) -> Result<i64, postgres::Error> {
        client
            .query_one(
                &format!("SELECT coalesce(max(epoch), 0) FROM {}", self.head),
                &[],
            )
            .map(|row| row.get(0))
    }

    /// The partition's epoch now, as its head row says: what a writer
    /// compares its own with, to step down once another took it over.
    pub fn head_epoch(&self, client: &mut impl GenericClient) -> Result<u64, postgres::Error> {
        let epoch: i64 = client
            .query_one(
                &format!("SELECT epoch FROM {} WHERE partition = $1", self.head),
                &[&self.partition],
            )?
            .get(0);
        Ok(epoch as u64)
    }

    /// A page of the partition's changes after `after`: each transaction's
    /// rows one change, never split across pages.
    ///
    /// Read by the log's key alone (`enable_seqscan` off for its
    /// transaction): every question asked of a log is a range of one
    /// partition's sequences, and a log small enough that Postgres would
    /// scan it whole once analysed (a few pages) otherwise reads every page
    /// to answer one -- so a page damaged anywhere in it failed every read,
    /// the `control` partition's too, which holds no rows here and is what a
    /// member's probe and followers ask (the tolerant bit-rot class: failover-
    /// repeat 42977259116, the configuration store's log, its first page
    /// flipped, refused the probe's read of `control` with "invalid page in
    /// block 0" until the class gave up). A damaged page still fails the
    /// reads that reach its rows, and the scrub records it.
    pub fn read(
        &self,
        client: &mut postgres::Client,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> Result<ReadChangesReply, ReadError> {
        if partition != self.partition && partition != CONTROL {
            return Err(ReadError::UnknownPartition(partition.to_string()));
        }
        let unavailable = |failed: postgres::Error| ReadError::Unavailable(failed.to_string());
        crate::transaction::write(client, unavailable, |tx| {
            tx.batch_execute(BY_KEY).map_err(unavailable)?;
            self.read_by_key(&mut **tx, partition, after, most_bytes)
        })
    }

    fn read_by_key(
        &self,
        client: &mut impl GenericClient,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> Result<ReadChangesReply, ReadError> {
        let unavailable = |failed: postgres::Error| ReadError::Unavailable(failed.to_string());
        let head_row = client
            .query_opt(
                &format!(
                    "SELECT sequence, epoch, origin, coalesce(kept_from, 1) FROM {} WHERE partition = $1",
                    self.head
                ),
                &[&partition],
            )
            .map_err(unavailable)?
            .ok_or_else(|| ReadError::UnknownPartition(partition.to_string()))?;
        let head = head_row.get::<_, i64>(0) as u64;
        let epoch = head_row.get::<_, i64>(1) as u64;
        let own_origin: String = head_row.get(2);
        let kept_from = head_row.get::<_, i64>(3) as u64;

        let lowest: Option<i64> = client
            .query_one(
                &format!(
                    "SELECT min(sequence) FROM {} WHERE partition = $1",
                    self.change_table()
                ),
                &[&partition],
            )
            .map_err(unavailable)?
            .get(0);
        let lowest_kept = lowest.map_or(0, |at| at as u64);
        check_kept(after, lowest_kept.max(kept_from).min(head + 1), head)?;
        const BATCH: i64 = 4096;
        let mut page = Page::new(most_bytes);
        let mut from = after;
        'pages: loop {
            let rows = client
                .query(
                    &format!(
                        "SELECT sequence, epoch, origin, committed_at_ns, kind, body::text,
                                coalesce(digest = sha256(convert_to(body::text, 'UTF8')), true)
                           FROM {} WHERE partition = $1 AND sequence > $2
                          ORDER BY sequence, ordinal LIMIT $3",
                        self.change_table()
                    ),
                    &[&partition, &(from as i64), &BATCH],
                )
                .map_err(unavailable)?;
            if rows.is_empty() {
                break;
            }
            let full = rows.len() as i64 == BATCH;
            let mut groups: Vec<Change> = Vec::new();
            let mut bodies: Vec<Vec<String>> = Vec::new();
            for row in &rows {
                let sequence = row.get::<_, i64>(0) as u64;
                // A row changed beneath the store is never served: the
                // follower stays behind, and the scrub records it.
                if !row.get::<_, bool>(6) {
                    return Err(ReadError::Unavailable(format!(
                        "change {sequence} of partition {partition} does not match its digest: \
                         the record changed beneath the store"
                    )));
                }
                let entry = format!(
                    "{{\"kind\":{},\"row\":{}}}",
                    json_string(row.get::<_, &str>(4)),
                    row.get::<_, &str>(5)
                );
                if groups.last().is_some_and(|last| last.sequence == sequence) {
                    let last = groups.last_mut().expect("a group");
                    last.committed_at_ns = last.committed_at_ns.max(row.get(3));
                    bodies.last_mut().expect("a group").push(entry);
                    continue;
                }
                let origin: Option<String> = row.get(2);
                groups.push(Change {
                    partition: partition.to_string(),
                    sequence,
                    epoch: row.get::<_, i64>(1) as u64,
                    origin: origin.unwrap_or_else(|| own_origin.clone()),
                    committed_at_ns: row.get(3),
                    kind: "rows".to_string(),
                    body: Vec::new(),
                    digest: Vec::new(),
                });
                bodies.push(vec![entry]);
            }
            // A batch that filled may have cut its last transaction short:
            // that one is read again from its start, unless it is the only one.
            if full && groups.len() > 1 {
                groups.pop();
                bodies.pop();
            } else if full {
                let sequence = groups[0].sequence;
                let rest = client
                    .query(
                        &format!(
                            "SELECT kind, body::text FROM {} WHERE partition = $1 AND sequence = $2
                              ORDER BY ordinal OFFSET $3",
                            self.change_table()
                        ),
                        &[&partition, &(sequence as i64), &BATCH],
                    )
                    .map_err(unavailable)?;
                for row in rest {
                    bodies[0].push(format!(
                        "{{\"kind\":{},\"row\":{}}}",
                        json_string(row.get::<_, &str>(0)),
                        row.get::<_, &str>(1)
                    ));
                }
            }
            for (mut change, body) in groups.into_iter().zip(bodies) {
                change.body = format!("[{}]", body.join(",")).into_bytes();
                // The transaction's rows, as carried, verified by whoever
                // applies them.
                change.digest = crate::integrity::digest(&change.body);
                from = change.sequence;
                if !page.take(change) {
                    break 'pages;
                }
            }
            if page.is_full() {
                break;
            }
        }
        Ok(ReadChangesReply {
            changes: page.changes,
            head,
            lowest_kept,
            epoch,
            after_sequence: 0,
        })
    }
}

/// Whether a Postgres error is a commit refused by the fence.
pub fn is_fenced(failed: &postgres::Error) -> bool {
    failed
        .code()
        .is_some_and(|code| code.code() == FENCED_STATE)
}

/// A string as a JSON string literal.
fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The tail of a captured log: each change published on its partition's
/// tail after it commits, at most once, from a connection that listens for
/// the store's commits (`{prefix}_changes`) and reads what is new, and its
/// store's announcement of each ([`Spec::announce`]). It starts at the head:
/// a member that wants what came before reads it.
pub struct Tail;

impl Tail {
    /// Run the tail on a thread of its own, for as long as the process.
    pub fn spawn(
        url: String,
        spec: Spec,
        bus: std::sync::Arc<meridian_bus::Bus>,
        domain: &'static str,
    ) -> std::thread::JoinHandle<()> {
        std::thread::Builder::new()
            .name(format!("{}-tail", spec.prefix))
            .spawn(move || loop {
                if let Err(failed) = Self::run(&url, &spec, &bus, domain) {
                    tracing::warn!(%failed, prefix = spec.prefix, "the change log's tail stopped; starting it again");
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the tail's thread, before it starts again: its connection is closed"
                )]
                std::thread::sleep(std::time::Duration::from_secs(1));
            })
            .expect("a thread for the tail")
    }

    fn run(url: &str, spec: &Spec, bus: &meridian_bus::Bus, domain: &str) -> Result<(), String> {
        use postgres::fallible_iterator::FallibleIterator;
        let config = tail_config(url).map_err(|e| e.to_string())?;
        let (config, tls) = crate::tls::secured(config, crate::tls::names_ssl_mode(url))
            .map_err(|e| e.to_string())?;
        let mut client = config.connect(tls).map_err(|e| e.to_string())?;
        client
            .batch_execute(&format!("LISTEN {}_changes", spec.prefix))
            .map_err(|e| e.to_string())?;
        let mut after: u64 = client
            .query_one(
                &format!("SELECT sequence FROM {} WHERE partition = $1", spec.head),
                &[&spec.partition],
            )
            .map_err(|e| e.to_string())?
            .get::<_, i64>(0) as u64;
        loop {
            // Woken by a commit, or every few seconds whatever: a
            // notification lost is a change published late, never missed.
            {
                let mut heard = client.notifications();
                let _ = heard
                    .timeout_iter(std::time::Duration::from_secs(5))
                    .next()
                    .map_err(|e| e.to_string())?;
                while let Ok(Some(_)) = heard.iter().next() {}
            }
            loop {
                let page = spec
                    .read(&mut client, spec.partition, after, crate::PAGE_MOST)
                    .map_err(|e| e.to_string())?;
                // One transaction is one change here (each transaction's
                // rows share its sequence), so each is its own page.
                for change in &page.changes {
                    crate::publish(bus, domain, after, std::slice::from_ref(change));
                    if let Some(announce) = spec.announce {
                        announce(bus, change);
                    }
                    after = change.sequence;
                }
                if page.changes.is_empty() || after >= page.head {
                    break;
                }
            }
        }
    }
}

/// The tail's connection: the URL's, with the bounds every store's
/// connection takes ([`crate::DATABASE_GIVE_UP`]), so a primary lost with no
/// reset is given up within them and the tail starts again on the promoted
/// one, rather than waiting on the old for the kernel's retransmissions. The
/// timeouts alone: it keeps the URL's own login, as it always has.
fn tail_config(url: &str) -> Result<postgres::Config, postgres::Error> {
    let mut config: postgres::Config = url.parse()?;
    crate::gives_up(&mut config);
    Ok(config)
}

/// A partition's state as its rows: each table's rows by primary key, as
/// JSON. What a follower applying the captured log builds, and what the
/// tables hold: the two compared by each store's tests.
pub type State = std::collections::BTreeMap<(String, String), String>;

/// What a follower reloads before following: the partition's head, the
/// tables' state, and which captured tables the schema held then.
pub type Snapshot = (u64, State, std::collections::BTreeSet<String>);

/// The key of a row of `table`: its primary key's columns, as JSON.
fn key_of(
    keys: &std::collections::BTreeMap<String, Vec<String>>,
    table: &str,
    row: &str,
) -> String {
    let columns = keys.get(table).cloned().unwrap_or_default();
    if columns.is_empty() {
        return row.to_string();
    }
    columns
        .iter()
        .map(|column| json_field(row, column).unwrap_or_default())
        .collect::<Vec<_>>()
        .join("|")
}

/// A top-level field of a JSON object, as its JSON text: enough for the
/// flat rows `to_jsonb` makes.
fn json_field(object: &str, field: &str) -> Option<String> {
    let needle = format!("{}:", json_string(field));
    let at = object.find(&needle)? + needle.len();
    let rest = object[at..].trim_start();
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;
    for (i, c) in rest.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => in_string = true,
            '{' | '[' => depth += 1,
            '}' | ']' if depth == 0 => return Some(rest[..i].trim().to_string()),
            '}' | ']' => depth -= 1,
            ',' if depth == 0 => return Some(rest[..i].trim().to_string()),
            _ => {}
        }
    }
    Some(rest.trim().to_string())
}

impl Spec {
    /// Each captured table's primary key's columns.
    pub fn keys(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<std::collections::BTreeMap<String, Vec<String>>, postgres::Error> {
        let mut keys = std::collections::BTreeMap::new();
        for table in self.tables {
            let columns: Vec<String> = client
                .query(
                    "SELECT a.attname::text FROM pg_index i
                       JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                      WHERE i.indrelid = to_regclass($1) AND i.indisprimary
                      ORDER BY array_position(i.indkey, a.attnum)",
                    &[table],
                )?
                .into_iter()
                .map(|row| row.get(0))
                .collect();
            keys.insert(table.to_string(), columns);
        }
        Ok(keys)
    }

    /// What the captured tables hold now, as a [`State`]: none of a table
    /// the schema does not hold yet (a store a release before left, whose
    /// next migration makes it).
    pub fn state(&self, client: &mut impl GenericClient) -> Result<State, postgres::Error> {
        let keys = self.keys(client)?;
        let held = self.held(client)?;
        let mut state = State::new();
        for table in self.tables.iter().filter(|table| held.contains(**table)) {
            for row in client.query(&format!("SELECT to_jsonb(t)::text FROM {table} t"), &[])? {
                let row: String = row.get(0);
                // Through jsonb's own text, as the log keeps it.
                state.insert((table.to_string(), key_of(&keys, table, &row)), row);
            }
        }
        Ok(state)
    }

    /// Which of the captured tables the schema holds now.
    pub fn held(
        &self,
        client: &mut impl GenericClient,
    ) -> Result<std::collections::BTreeSet<String>, postgres::Error> {
        let mut held = std::collections::BTreeSet::new();
        for table in self.tables {
            let there: bool = client
                .query_one("SELECT to_regclass($1) IS NOT NULL", &[table])?
                .get(0);
            if there {
                held.insert(table.to_string());
            }
        }
        Ok(held)
    }

    /// Apply a change of this log to a state: each row's insert, update or
    /// delete, or a table emptied.
    pub fn apply(
        &self,
        keys: &std::collections::BTreeMap<String, Vec<String>>,
        state: &mut State,
        change: &Change,
    ) {
        let body = String::from_utf8_lossy(&change.body);
        for entry in split_array(&body) {
            let kind = json_field(&entry, "kind").unwrap_or_default();
            let kind = kind.trim_matches('"');
            let row = json_field(&entry, "row").unwrap_or_default();
            let (table, op) = kind.split_once('.').unwrap_or((kind, ""));
            match op {
                "insert" | "update" => {
                    // An update that moved its key leaves its old key behind
                    // in this simple follower only if the key changed, which
                    // no captured table's writes do.
                    state.insert((table.to_string(), key_of(keys, table, &row)), row);
                }
                "delete" => {
                    state.remove(&(table.to_string(), key_of(keys, table, &row)));
                }
                "truncate" => state.retain(|(held, _), _| held != table),
                _ => {}
            }
        }
    }
}

/// The elements of a JSON array, each as its text.
fn split_array(array: &str) -> Vec<String> {
    let inner = array.trim().trim_start_matches('[').trim_end_matches(']');
    let mut out = Vec::new();
    let (mut depth, mut in_string, mut escaped, mut start) = (0i32, false, false, 0usize);
    for (i, c) in inner.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => in_string = true,
            '{' | '[' => depth += 1,
            '}' | ']' => depth -= 1,
            ',' if depth == 0 => {
                out.push(inner[start..i].trim().to_string());
                start = i + 1;
            }
            _ => {}
        }
    }
    if !inner[start..].trim().is_empty() {
        out.push(inner[start..].trim().to_string());
    }
    out
}

/// What [`Spec::read`] sets for its transaction: the log read by its key
/// alone (its doc says why).
const BY_KEY: &str = "SET LOCAL enable_seqscan = off";

mod follows;

/// A stable fingerprint of the install's SQL (FNV-1a, 64 bits): the same
/// text, the same print, on every build.
fn fingerprint(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("meridian change log {hash:016x}")
}

/// Whether an install lost a race for a lock, and is worth trying again.
fn contended(failed: &postgres::Error) -> bool {
    failed.code().is_some_and(|code| {
        *code == postgres::error::SqlState::T_R_DEADLOCK_DETECTED
            || *code == postgres::error::SqlState::LOCK_NOT_AVAILABLE
    })
}

/// [`Spec::log_control`] by the log's names alone: its change table,
/// `{prefix}_change`, and its head table. The replica scrub's, which holds
/// each store's names rather than its `Spec`. Each name is `'static`, the
/// store's own, so no string read at run time reaches the SQL it builds.
pub fn log_control_named(
    tx: &mut postgres::Transaction<'_>,
    prefix: &'static str,
    head: &'static str,
    record: &crate::records::Record,
    at_ns: i64,
) -> Result<(), postgres::Error> {
    let kind = match record {
        crate::records::Record::TookOver(_) => crate::records::TOOK_OVER,
        crate::records::Record::Finding(_) => crate::records::FINDING,
    };
    let body = crate::records::to_json(record).to_string();
    tx.execute(
        &format!(
            "WITH next AS (
                UPDATE {head} SET sequence = sequence + 1
                 WHERE partition = '{CONTROL}' RETURNING sequence, epoch)
             INSERT INTO {prefix}_change (partition, sequence, ordinal, epoch, committed_at_ns,
                                          kind, body, digest)
             SELECT '{CONTROL}', next.sequence, 0, next.epoch, $1, $2, $3::text::jsonb,
                    sha256(convert_to($3::text::jsonb::text, 'UTF8'))
               FROM next"
        ),
        &[&at_ns, &kind, &body],
    )?;
    Ok(())
}

/// The same append for a log whose bodies are bytes, the lake's: one of the
/// store's own records to its `control` partition in `tx`, into
/// `{prefix}_control_change`, the next sequence from `head`'s control row,
/// under that row's lock and its epoch now, its body the record's protobuf,
/// as the store's other control kinds. Its followers pass over the kind; the
/// conductor reads it.
pub fn log_control_bytes(
    tx: &mut postgres::Transaction<'_>,
    prefix: &'static str,
    head: &'static str,
    record: &crate::records::Record,
    at_ns: i64,
) -> Result<(), postgres::Error> {
    let (kind, body) = crate::records::to_bytes(record);
    tx.execute(
        &format!(
            "WITH next AS (
                UPDATE {head} SET sequence = sequence + 1
                 WHERE partition = '{CONTROL}' RETURNING sequence, epoch)
             INSERT INTO {prefix}_control_change (sequence, epoch, committed_at_ns, kind, body)
             SELECT next.sequence, next.epoch, $1, $2, $3 FROM next"
        ),
        &[&at_ns, &kind, &body],
    )?;
    Ok(())
}

#[cfg(test)]
mod tail_bounds {
    /// The review of C1 part 3, R3: the tail's connection gives a silent
    /// database up within the bounds every store's connection takes, not the
    /// kernel's retransmissions, minutes later.
    #[test]
    fn the_tail_gives_a_silent_database_up_as_every_connection_does() {
        let config = super::tail_config("postgres://meridian@db:5432/meridian").unwrap();
        assert_eq!(
            config.get_tcp_user_timeout(),
            Some(&crate::DATABASE_GIVE_UP)
        );
        assert_eq!(config.get_connect_timeout(), Some(&crate::DATABASE_GIVE_UP));
        assert!(config.get_keepalives());
        assert_eq!(config.get_keepalives_idle(), crate::DATABASE_GIVE_UP);
        assert_eq!(config.get_user(), Some("meridian"), "the URL's own login");
    }
}
