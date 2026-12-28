//! The deployment's book of record, as its own process (W9).
//!
//! The firm's own positions, breaks and figures: an append-only journal per
//! account partition, and the projections rebuilt from it. It talks to the
//! bus and to its database and to nothing else, and holds no deployment key;
//! what it runs reaches the platform by way of the instrument store, as the
//! street store's does.
//!
//! Its own process and store, apart from the street's (decisions/012): the
//! custodian's statement is a street record, and the book is verified
//! against it, never loaded from it. They share no database credential the
//! deployment does not choose to share.
//!
//! `meridian-bor migrate` applies its schema, once per release; `meridian-bor
//! rebuild` replays every partition's journal into the projections and
//! stops. Starting verifies the schema and serves. One writer per partition:
//! every command takes its partition's lock in Postgres, so a rolling update
//! running two of these still writes each partition one entry at a time.

mod starting;

use std::sync::Arc;

use meridian_bor::store::StoreError;
use meridian_bor::PostgresStore;
use meridian_member::{
    bus_from_env, clock, now_ns, on_runtime, report_inward_forever, required, shutdown, var,
    wait_for_store, Ready, Wait,
};

fn main() {
    meridian_member::answer_version();
    let telemetry = meridian_member::start_telemetry("meridian-bor");

    if let Err(failed) = run() {
        tracing::error!("{failed}");
        telemetry.stop();
        std::process::exit(1);
    }
    telemetry.stop();
}

/// A book reader's following: each entry's account's book forgotten.
struct BookFollows(Arc<meridian_bor::reader::ReaderStore>);

impl meridian_member::member::Apply for BookFollows {
    fn apply(&self, _: &str, changes: &[meridian_changes::Change]) {
        self.0.follow(changes);
    }

    /// Every book, whichever partition is reset: a new account's says the
    /// first partition until the account is placed, so no partition's reset
    /// can tell which books are its own. A reset that dropped one partition's
    /// alone kept such a book, empty, and answered from it; the test of that,
    /// `a_partition_reset_forgets_its_own_books_and_no_others`, went with it.
    fn reset(&self, _: &str) {
        self.0.forget_all();
    }

    fn let_go(&self, _: &str, changes: &[meridian_changes::Change]) {
        self.0.let_go(changes);
    }
}

fn run() -> Result<(), String> {
    // Every path this member needs, probed from inside its pod: what
    // `meridian status` and `doctor` read (step 3b).
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return meridian_member::probe::run(&meridian_member::probe::Paths {
            component: "bor",
            domain: Some("book"),
            database: Some("MERIDIAN_BOR_DATABASE_URL"),
            record: Some("book"),
        });
    }
    let url = required("MERIDIAN_BOR_DATABASE_URL")?;
    // How many entries an account's journal grows by between snapshots
    // (contract v25, W9.10): the chart's `bor.snapshotInterval`.
    let interval =
        meridian_bor::snapshot::interval_from(var("MERIDIAN_BOR_SNAPSHOT_INTERVAL").as_deref())?;
    // Its partitions (step 3d; section 6.3; `bor.partitions`): where a new
    // account is placed, and the head rows `migrate` makes.
    let partitions =
        meridian_bor::store::partitions_from(var(meridian_bor::store::PARTITIONS_VAR).as_deref())?;

    match std::env::args().nth(1).as_deref() {
        Some("migrate") => {
            meridian_member::record::refuse_unserved_counts("bor")?;
            // A database past the first the chart brings (step 3d; section
            // 6.4): made, with its roles and each component's login, by its
            // superuser before its schema is applied.
            if let Some(serving) = var("MERIDIAN_SERVING_DATABASE_URL") {
                meridian_member::provision::provision_brought(&serving, &url)?;
            }
            // From before the ownership record: refused before any of its
            // schema is applied. After it is provisioned, which makes the
            // database this reads and its login where they are not there.
            meridian_member::before_the_record::refused(
                "the book's database",
                &url,
                meridian_member::before_the_record::Before::Version {
                    history: "book_schema_migration",
                    last: meridian_bor::migrations::LAST_BEFORE_THE_RECORD,
                    latest: meridian_bor::migrations::latest(),
                },
            )?;
            meridian_member::migrate_once_it_answers(
                "the book's database",
                &url,
                |url| PostgresStore::connect(url, 1).map_err(|failed| failed.to_string()),
                |store, lock_waits| {
                    store
                        .migrate_within(&*clock(), lock_waits)
                        .and_then(|()| store.make_partitions(partitions).map(|_| ()))
                        .map_err(|failed| failed.to_string())
                },
            )
            .map(|()| {
                tracing::info!(
                    version = meridian_bor::migrations::latest(),
                    "the book's schema is applied"
                )
            })
            .map_err(|failed| format!("the book's schema could not be applied: {failed}"))?;
            if let Some(serving) = var("MERIDIAN_SERVING_DATABASE_URL") {
                meridian_member::grant_once_it_answers("the book's database", &url, || {
                    meridian_member::grant_serving(&url, &serving)
                })?;
            }
            // Its writer groups' seats, its items and (the book's) its
            // accounts in the ownership record, seeded last from this
            // database's heads and journals (M2 2.5): the conductor's
            // migrate, which made the record's functions, ran before.
            // Then its heads still at generation 0 stamped with the
            // record's (M2 2.5, 3.1), before the store's seed passes: no
            // head sits at 0 with a live epoch once a take is let through.
            meridian_member::record::seed_groups(
                "bor",
                &url,
                // Read before the seed: every session made of it is the
                // migration's own, and each attempt makes one.
                |url| {
                    let config = meridian_changes::database_config(url)
                        .map_err(|failed| format!("the store's database URL: {failed}"))?;
                    let tls = meridian_changes::tls::database_tls()
                        .map_err(|failed| format!("the store's database TLS: {failed}"))?;
                    Ok((config, tls))
                },
                |(config, tls), count, database, databases| {
                    // One read of this database, made again with the seed
                    // on a session of its own: one snapshot
                    // (review-b1-rows-1-2 F2).
                    let mut session = config.connect(tls.clone()).map_err(|failed| {
                        format!(
                            "the connect to the store's database: {}",
                            meridian_changes::serving::described(&failed)
                        )
                    })?;
                    let held =
                        PostgresStore::seed_held_on(&mut session, count, database, databases)
                            .map_err(|failed| failed.to_string())?;
                    Ok(meridian_member::record::Found {
                        epochs: held.epochs,
                        heads: held.heads,
                        accounts: held.accounts,
                        shards: held.shards,
                        ..Default::default()
                    })
                },
                |generation| {
                    PostgresStore::connect(&url, 1)
                        .and_then(|store| store.stamp_generation(generation))
                        .map_err(|failed| failed.to_string())
                },
            )?;
            return Ok(());
        }
        Some("rebuild") => {
            // The projections made again from the journal alone (W9.8): what
            // a replay test holds the book to, and what an operator runs
            // after restoring a journal.
            let store = PostgresStore::connect(&url, 1)
                .map_err(|failed| failed.to_string())?
                .with_snapshot_interval(interval);
            store.verify().map_err(|failed| failed.to_string())?;
            let replayed = meridian_bor::Store::rebuild(&store)
                .map_err(|failed| format!("the book could not be rebuilt: {failed}"))?;
            tracing::info!(
                replayed,
                "the book's projections are rebuilt from its journal"
            );
            return Ok(());
        }
        // One scrub at once, from inside the pod (step 3b): what it found,
        // as JSON.
        Some("scrub") => {
            let said = meridian_member::scrub::run_once(
                "book",
                || {
                    let store =
                        PostgresStore::connect(&url, 1).map_err(|failed| failed.to_string())?;
                    store.scrub().map_err(|failed| failed.to_string())
                },
                |scrubbed, member, started, finished| {
                    PostgresStore::connect(&url, 1)
                        .and_then(|store| store.record_scrub(scrubbed, member, started, finished))
                        .map_err(|failed| failed.to_string())
                },
            )?;
            println!("{said}");
            return Ok(());
        }
        Some(other) => {
            return Err(format!(
                "{other:?} is not a command; migrate, rebuild or scrub"
            ))
        }
        None => {}
    }

    meridian_member::record::refuse_unserved_counts("bor")?;
    let ready = Ready::from_env();
    // Its writer group and the book's count (step 3d; section 6.3): the
    // partitions it writes, and those it hands to their owners.
    let groups = meridian_changes::groups::Groups::from_env()?;
    // Its own database login and its sessions' bounds (section 10a).
    meridian_member::serve_database_as("bor");
    // Its databases (step 3d; section 6.4; `bor.databases`): its group
    // writes to database `group mod count`, and reads fan out over them all.
    let databases = meridian_changes::databases::Databases::from_env("bor", &url)?;
    let own = databases.of_group(groups.mine()) as usize;
    let placed = |store: PostgresStore| {
        store
            .with_snapshot_interval(interval)
            .with_groups(groups)
            .with_partitions(partitions)
    };
    let connect = |d: usize, url: &str| -> Result<Arc<PostgresStore>, String> {
        let what = if d == 0 {
            "the book's database".to_string()
        } else {
            format!("the book's database {d}")
        };
        wait_for_store(
            &what,
            url,
            |url| {
                PostgresStore::connect(url, 8)
                    .map(placed)
                    .map_err(|failed| failed.to_string())
            },
            |store| {
                store.verify().map_err(|failed| match failed {
                    StoreError::SchemaAhead(_) => Wait::Refused(failed.to_string()),
                    other => Wait::NotYet(other.to_string()),
                })
            },
        )
        .map(Arc::new)
    };
    // The revision this member runs (step 3d; ruled 2026-11-15): the
    // release's version and each count that changes where it reads or
    // writes.
    let revision = meridian_changes::members::revision(
        meridian_member::VERSION,
        databases.count(),
        groups.count(),
        Some(partitions),
    );
    // INTERIM(v33): a writer's or a standby's start waits, not ready, until every book database has connected and verified, so while one of several does not answer no member started again comes up, though its own group's database answers: the accounts of a group with no other member running wait for the silent database, their acts refused or unanswered and asked again by their callers; one already running goes on, and nothing is lost; a member already running takes the seat meanwhile and serves what the others hold (seats.rs::a_database_silent_at_the_raise_refuses_its_items_by_name_and_the_rest_are_served), and a group left with no running member is not served until the silent one answers; ended by v33's first store item, a writer's start on the readers' second constructor (DL 2026-12-25)
    let mut stores = Vec::new();
    let not_begun = meridian_member::starting::not_begun("bor", &databases);
    if not_begun.is_some() {
        for url in databases.urls() {
            let store = PostgresStore::connect_without_waiting(url, 8)
                .map_err(|failed| failed.to_string())?;
            stores.push(Arc::new(placed(store)));
        }
        starting::one_answers(&stores)?;
    } else {
        for (d, url) in databases.urls().iter().enumerate() {
            stores.push(connect(d, url)?);
        }
    }
    // Its own database's store, and the book over every database.
    let postgres: Arc<PostgresStore> = Arc::clone(&stores[own]);
    let every_database: Vec<Arc<PostgresStore>> = stores.clone();
    let spread: Option<Arc<meridian_bor::spread::Spread>> = if databases.several() {
        tracing::info!(
            databases = databases.count(),
            own,
            "the book writes its group's database and reads every one"
        );
        // An account moved by hand to another database waits for the
        // rollout, as the sweep's moves home do.
        Some(Arc::new(
            meridian_bor::spread::Spread::new(stores, groups).waiting_for_rollout(
                revision.clone(),
                meridian_member::member::seen_every_and_within().1,
                clock(),
            ),
        ))
    } else {
        None
    };
    let record: Arc<dyn meridian_bor::Store> = match &spread {
        Some(spread) => spread.clone(),
        None => postgres.clone(),
    };
    // The deployment every change is made in, its time, and the writer's
    // epoch, adopted before the first command (step 3a; ruling 1060). Its time
    // dates each takeover and move this process records (review A1 F1).
    meridian_changes::set_origin(&var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default());
    meridian_changes::set_clock(clock());
    let member = meridian_member::member::Member::from_env("bor", Some("book"))?;
    // A reader's record-read replica, made before the runtime and held here,
    // as the primary is, so its blocking client closes its connections after
    // the runtime has stopped, never on its worker (contract v30, stage D;
    // a reader made it inside the runtime from stage C2, connecting in
    // block_in_place after PR CI 43014977978's "Cannot start a runtime from
    // within a runtime").
    let replica = if member.is_reader() {
        book_replica(&databases, groups, partitions, not_begun.is_none())?
    } else {
        None
    };

    let books_bound =
        meridian_bor::writer::books_bytes_from_mib(var("MERIDIAN_BOR_HOT_BOOKS_MIB").as_deref())?;
    tracing::info!(
        books_mib = books_bound >> 20,
        "the book's hot layer is bounded"
    );

    let instance_id = var("MERIDIAN_INSTANCE_ID").unwrap_or_else(|| "bor-1".into());

    meridian_member::serve_metrics();
    on_runtime(async {
        // Its working budget (stage M), less the hot layer's bound.
        meridian_member::install_budget("bor", books_bound as u64)?;
        let bus = bus_from_env(&instance_id).await?;
        // Its requests' sender segment is its component's name (M5 4.1), on
        // a broker URL that names no user too.
        bus.send_as("bor")?;
        // What it asks a store for goes to its owner, by the owners read in
        // the control database by its own login (M5 5.1), a reader member's
        // too; to `any` where it has no control database.
        let owners = meridian_member::owner_map::follow_on_the_record("bor")?;
        meridian_member::owner_map::route(&bus, owners)?;
        // The revision this member runs, said in the book's database 0 for
        // as long as it runs, whatever its mode (step 3d; `book_member`,
        // ruled 2026-11-15): what the control group's sweep waits on before
        // it moves a partition home to another database.
        {
            let home = Arc::clone(&every_database[0]);
            meridian_member::member::keep_seen(
                "bor",
                &instance_id,
                revision.clone(),
                move |member, revision, started, now| {
                    // With what it serves as, in the one statement (stage
                    // T; approved 2026-11-15; the review's finding 9): its
                    // group, and its mode once it serves.
                    home.member_says(
                        member,
                        revision,
                        started,
                        now,
                        groups.mine(),
                        &meridian_member::member::serving_mode(),
                    )
                    .map_err(|failed| failed.to_string())
                },
            );
        }
        // Told to stop, a writer of a group past the first serves on until
        // another group's writer serves (stage T; approved 2026-11-15): the
        // look it waits on, at the store's members in database 0.
        // No clock is compared with another pod's (the review's findings
        // 9 and 10): it watches for a writer said again between its own
        // looks that it did not find at its first. Where no lease fences
        // its group, its own group's replacement serving is leave to stop
        // too (finding 3).
        let another_serves = {
            let home = Arc::clone(&every_database[0]);
            let me = meridian_member::member::seen_as(&instance_id);
            let watch = std::sync::Mutex::new(meridian_changes::members::Watch::new(
                groups.mine(),
                &revision,
                !member.leased(),
            ));
            move |_told_at_ns: i64, _now_ns: i64| {
                let others = home.members_but(&me).map_err(|failed| failed.to_string())?;
                Ok(watch.lock().expect("watch poisoned").serves(&others))
            }
        };
        // A standby takes no free lease while its writer-group count is not
        // the ownership record's (ruled 2026-11-16; read from the record,
        // the coordinator's ruling of 2026-12-13): a member at the record's
        // count takes it, never one whose take at another count is refused
        // and who would hold the lease taking nothing. It never falls
        // through to a take while the record answers another count, nor
        // after it has until it answers this member's own; else a look
        // that fails falls through, after one lease duration.
        let member = match member.seats().cloned() {
            Some(seats) => member.deferring_to_newer(move || seats.newer()),
            None => member,
        };
        // A reader member (contract v30, stage B): the book's reads alone,
        // its books kept by the writer's change log, never acting.
        if member.is_reader() {
            bus.serve_only(meridian_bus::read_after::is_read);
            // Each partition's writer group as its furthest head names it,
            // at start and every few seconds, as a writer reads them: an
            // account is read in the database its partition is written in
            // (step 3d; CI 43631481777 and 43636763392, Elle: a reader that
            // never read them took each partition for its rendezvous owner's
            // and read P0's accounts as empty in database 1 once the count of
            // databases was raised).
            // Read from the ownership record, by its replicas too, which
            // take no seat; a record that does not answer is waited for.
            // INTERIM(v33): a reader whose login lacks a right on the ownership record says that the control database does not answer, the record's own words after it, and asks again each second, not ready, until it is granted (by reading; no test); ended by a reader's sessions on the record being refused by type, as a seat's are
            let through = meridian_member::record::reading_from_env()?;
            let (replica, replicas) = replica.clone().unzip();
            let mut reads = every_database.clone();
            reads.extend(replicas.into_iter().flatten());
            if let Some(open) = &through {
                for store in &reads {
                    store.places_through_record(Arc::clone(open), Arc::new(|| None));
                }
            }
            // Refused by every store it reads, its replicas' too, before its
            // first read: what it has not begun.
            for (store, left) in reads
                .iter()
                .flat_map(|s| not_begun.iter().map(move |l| (s, l)))
            {
                store.refuse_not_begun(left);
            }
            // What is in a database it does not run is refused by name,
            // as a writer's is.
            let look = move || reads.iter().try_for_each(|store| store.look_out_of_reach());
            let owners_read = || {
                tokio::task::block_in_place(|| {
                    PostgresStore::read_owners_from(&every_database)
                        .map_err(|failed| failed.to_string())?;
                    // Where each partition is, which its start beside a
                    // silent database is made of.
                    not_begun.as_ref().map_or(Ok(()), |_| look())
                })
            };
            if through.is_some() {
                meridian_member::record::waited_for(owners_read).await;
            } else {
                owners_read()
                    .map_err(|failed| format!("the writer groups could not be read: {failed}"))?;
            }
            let reading = every_database.clone();
            meridian_member::background(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    let stores = reading.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Err(failed) = PostgresStore::read_owners_from(&stores) {
                            tracing::debug!(%failed, "the writer groups were not read again");
                        }
                    })
                    .await;
                }
            });
            // Told to stop, heard from its first heads' wait on: before it,
            // nothing of this arm listens, and a signal ends the process.
            let mut heard = None;
            let followed = match &not_begun {
                None => {
                    meridian_member::look_every_few_seconds(look);
                    let told = heard.insert(meridian_member::stopping());
                    let start = tokio::task::block_in_place(|| {
                        meridian_member::starting::first_heads("the book's heads", told, || {
                            meridian_bor::Store::heads(record.as_ref()).map_err(|failed| {
                                match failed {
                                    StoreError::Unavailable(_) => Wait::NotYet(failed.to_string()),
                                    failed => Wait::Refused(failed.to_string()),
                                }
                            })
                        })
                    })?;
                    let Some(start) = start else {
                        tracing::info!("stopping");
                        return Ok(());
                    };
                    meridian_member::member::Followed::from_heads(start)
                }
                // Of the databases that answer; the rest is begun by the
                // look, once each does.
                Some(left) => {
                    let followed = starting::followed(&every_database, left).await;
                    meridian_member::look_every_few_seconds(look);
                    meridian_member::starting::begins_every_few_seconds(&followed);
                    followed
                }
            };
            // Its replies' watermarks: what it has applied, for a read from
            // the books it holds (spec section 5).
            let applied = Arc::clone(&followed);
            let reading = Arc::new(meridian_bor::reader::ReaderStore::new(
                record.clone(),
                replica,
                books_bound,
                Arc::new(move || applied.marks().into_iter().collect()),
            ));
            meridian_bor::service::serve(bus.clone(), reading.clone(), clock());
            member.read(
                &bus,
                followed,
                Arc::new(BookFollows(reading)),
                meridian_bor::writer::position(record.clone()),
            )?;
            let reporting = bus.clone();
            let schema = meridian_bor::migrations::latest();
            meridian_member::background(async move {
                report_inward_forever(reporting, "bor", schema).await
            });
            tracing::info!(instance_id, "the book is serving reads, as a reader");
            match heard {
                Some(mut told) => drop(told.wait_for(|told| *told).await),
                None => shutdown().await,
            }
            tracing::info!("stopping");
            return Ok(());
        }
        // A standby waits here (step 3b): following the writer's change log,
        // serving nothing, until it takes the lease. With no lease -- the
        // tolerant default, one member -- it writes at once, as it always has.
        // Told to stop, heard from here on (stage T's review, finding 6):
        // once this member holds its lease, a signal while it is still
        // starting, or waiting on the broker to say it serves, is kept and
        // answered by giving the lease up, never by ending where it stands.
        let mut told = meridian_member::stopping();
        // A standby told to stop holds nothing and stops at once; a stop
        // that lands while it takes the lease lets the take finish, then
        // gives the lease up (ruled 2026-11-15).
        let Some(holding) = member.wait_to_write_unless(&bus, &mut told).await? else {
            tracing::info!("stopping");
            return Ok(());
        };
        // Each first placement made in the ownership record, and each
        // account a member has not seen looked up there, where this writer
        // took its seat there (M2 4.5): the record is the index.
        // Before the first read of the writer groups, which the record
        // answers, each partition's database with it.
        let through = holding.mover();
        if let Some((open, seated)) = &through {
            for store in &every_database {
                store.places_through_record(Arc::clone(open), Arc::clone(seated));
            }
        }
        // The owners' read of the record, a right not granted yet told by
        // its type and never worded as the record's silence.
        if let Some(open) = holding.sessions_by_type() {
            for store in &every_database {
                store.names_through_record(Arc::clone(&open));
            }
        }
        // Each partition's writer group as its head names it (step 3d;
        // ruled 2026-11-14): the control partition's group names every
        // one not named yet, by the count now, so a later change of the
        // count moves nothing until a move moves it; every member reads
        // them at start and every few seconds, and again on each write
        // handed back to it.
        // Read before the epoch is adopted, which goes by them. Neither
        // sends the ownership record a take: with a record named the read
        // goes by its rows, on a session of its own.
        let pin = || -> Result<(), String> {
            for store in &every_database {
                if groups.holds_control() {
                    let pinned = store.pin_owners().map_err(|failed| failed.to_string())?;
                    if pinned > 0 {
                        tracing::info!(pinned, "each partition named its writer group");
                    }
                }
            }
            Ok(())
        };
        // By the record's rows where one is named, else by the furthest head
        // over every database (CI 43626539705).
        let read_owners = || {
            PostgresStore::read_owners_from(&every_database).map_err(|failed| failed.to_string())
        };
        // A writer that took a lease names them in every attempt at its
        // seat, its Lease renewed and read first (`epoch_naming`): here,
        // between its Lease and its seat, a database that did not answer
        // ended the process holding the Lease (the take-over review's
        // finding 1). One with no lease names them here, once, as it always
        // has; a record that does not answer yet is waited for by its take,
        // not here: read once the seat is taken.
        let known = holding.took_over()
            || tokio::task::block_in_place(|| {
                pin()?;
                match read_owners() {
                    Ok(_) => Ok(true),
                    Err(failed) if through.is_some() => {
                        tracing::info!(%failed, "the writer groups are read once the seat is taken");
                        Ok(false)
                    }
                    Err(failed) => Err(failed),
                }
            })?;
        if through.is_some() {
            // And what it holds in a database this member does not run, its
            // count lowered or its release rolled back: refused by name, so
            // looked for before it serves and every few seconds after.
            let looking = every_database.clone();
            meridian_member::look_every_few_seconds(move || {
                looking
                    .iter()
                    .try_for_each(|store| store.look_out_of_reach())
            });
        }
        // A writer with no lease a record is named to takes its seat here
        // at its start, waiting in place while it is not taken; one no
        // record is named to adopts, unless its heads carry a record's
        // generation (DL 2026-12-21). Told to stop meanwhile, it takes and
        // adopts nothing and stops (review-245-r6 F1).
        let adopted = tokio::task::block_in_place(|| {
            holding.epoch_naming(
                &told,
                // Whether any database it adopts in -- its own, and each
                // its partitions' heads are ahead in (step 3d) -- carries a
                // record's generation.
                || {
                    for database in &every_database {
                        if database
                            .stamped()
                            .map_err(|failed| format!("the book's database: {failed}"))?
                        {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                },
                || {
                    meridian_bor::Store::adopt(record.as_ref())
                        .map_err(|failed| format!("the book could not adopt its epoch: {failed}"))
                },
                || {
                    meridian_bor::Store::head_epoch(record.as_ref())
                        .map(|_| ())
                        .map_err(|failed| format!("the book's database: {failed}"))
                },
                || {
                    pin()
                        .and_then(|()| read_owners().map(|_| ()))
                        .map_err(|failed| format!("the book's writer groups: {failed}"))
                },
                (
                    |by| {
                        meridian_bor::Store::take_over(record.as_ref(), by)
                            .map_err(|failed| format!("the book could not take over: {failed}"))
                    },
                    || meridian_bor::Store::forget_taken(record.as_ref()),
                ),
            )
        })?;
        let Some(epoch) = adopted else {
            tracing::info!("stopping");
            return Ok(());
        };
        tracing::info!(epoch, "the book writes under its epoch");
        // Read again under the tokens the take answered. Never served with
        // none read: its partitions' databases would not be known.
        if through.is_some() {
            match tokio::task::block_in_place(read_owners) {
                Err(failed) if !known => {
                    return Err(format!("the writer groups could not be read: {failed}"))
                }
                Err(failed) => tracing::warn!(%failed, "the writer groups were not read again"),
                Ok(_) => {}
            }
        }
        let watched = record.clone();
        let writing = record.clone();
        // Before its lease is let go, however it stops (M5 5.5).
        let stopping = every_database.clone();
        holding.stops_by(true, move || {
            for store in &stopping {
                store.stop_committing();
            }
        });
        holding.keep(
            move || meridian_bor::Store::epoch(writing.as_ref()),
            move || {
                meridian_bor::Store::head_epoch(watched.as_ref())
                    .map_err(|failed| failed.to_string())
            },
        );
        // Its partitions in its report, as its record lists their heads,
        // and its control partition: what a standby following it names (CI
        // 44556229125: a writer named none).
        let listing = record.clone();
        holding.report_partitions(move || {
            meridian_bor::Store::heads(listing.as_ref())
                .map(|heads| {
                    heads
                        .into_keys()
                        .chain([meridian_changes::CONTROL.to_string()])
                        .collect()
                })
                .map_err(|failed| failed.to_string())
        });
        // Several writer groups (step 3d; section 6.7): a command whose
        // account another group writes is answered "not the owner", with
        // the facts its asker follows (M5 5.3). The partitions' owners are
        // read again now and on, and each partition the record gives this
        // group is opened by this writer, asked for or not (M2 4.2 step 5).
        if groups.several() {
            meridian_member::background(meridian_bor::partition_moves::follow_owners(
                every_database.clone(),
            ));
            tracing::info!(
                group = groups.mine(),
                groups = groups.count(),
                "the book writes its writer group's partitions alone"
            );
        }
        // The scrub, under the lease (step 3b, integrity at rest): the
        // control partition's group's, which reads every partition.
        for scrubbing in databases.urls().to_vec() {
            if !groups.holds_control() {
                break;
            }
            meridian_member::scrub::forever("book", move || {
                meridian_member::scrub::run_once(
                    "book",
                    || {
                        let store = PostgresStore::connect(&scrubbing, 1)
                            .map_err(|failed| failed.to_string())?;
                        store.scrub().map_err(|failed| failed.to_string())
                    },
                    |scrubbed, member, started, finished| {
                        PostgresStore::connect(&scrubbing, 1)
                            .and_then(|store| {
                                store.record_scrub(scrubbed, member, started, finished)
                            })
                            .map_err(|failed| failed.to_string())
                    },
                )
            });
        }
        // The conservation check across partitions where the scrub runs (M8 4.3).
        if groups.holds_control() && meridian_bor::postgres::conservation_is_on() {
            let (urls, at) = (databases.urls().to_vec(), clock());
            let member = Arc::clone(&every_database[0]);
            let every =
                std::time::Duration::from_nanos(meridian_bor::conservation::CHECK_EVERY_NS as u64);
            // The fold kept between runs, in memory (review F5).
            let running = Arc::new(std::sync::Mutex::new(
                meridian_bor::conservation::Running::default(),
            ));
            tokio::spawn(meridian_member::again_every(
                "the conservation check",
                every,
                move || {
                    meridian_bor::postgres::conservation_once(
                        Arc::clone(&member),
                        urls.clone(),
                        Arc::clone(&at),
                        Arc::clone(&running),
                    )
                },
            ));
        }
        // Every commit, whichever path makes it, told on its partition's
        // tail (step 3a).
        // and each account's book at its head held in memory, bounded by
        // bor.hotLayer.booksMiB (the hot layer).
        let writer =
            meridian_bor::writer::Writer::bounded(record.clone(), bus.clone(), books_bound);
        // M2 section 5 rule 5's bound (P-7 (b)): a book held at its head
        // answers from memory only while its group's databases confirmed
        // the writer's token within one lease duration, one bound per store
        // database, each confirmed by the acts that database admitted
        // (review-b2-part1 F5).
        let seat = Arc::new(meridian_changes::held::Seat::new(
            if spread.is_some() { own } else { 0 },
            if spread.is_some() {
                every_database.clone()
            } else {
                vec![postgres.clone()]
            }
            .into_iter()
            .map(|store| {
                let head = Arc::clone(&store);
                meridian_changes::held::Bound::new(
                    clock(),
                    meridian_member::member::seen_every_and_within().1,
                    move || meridian_bor::Store::token(&*store),
                    move |token| {
                        meridian_bor::Store::head_shows(&*head, token)
                            .map_err(|failed| failed.to_string())
                    },
                )
            })
            .collect(),
        ));
        if let Some(spread) = &spread {
            spread.held_to(Arc::clone(&seat));
        }
        writer.held_to(seat);
        let stamped = writer.stamped_held();
        let store: Arc<dyn meridian_bor::Store> = Arc::new(writer);
        // A new database timeline raises the epoch (contract v30, stage C):
        // the books held let go of what the record may have lost.
        // Its plugin shard fences, too: raised again to the lake's records of
        // the takes, which a new timeline may have lost (review c5a H1).
        let raising = Arc::clone(&store);
        let raise_book = move |instance: &str, shard: u32, epoch: u64| {
            meridian_bor::Store::raise_shard(raising.as_ref(), instance, shard, epoch)
                .map_err(|failed| failed.to_string())
        };
        let following = Arc::clone(&store);
        holding.follow_timeline(&bus, "book", move || {
            following
                .follow_timeline()
                .map_err(|failed| failed.to_string())
        });
        // As it starts, in the background once it serves, best effort and
        // bounded (review c5a3 M2, ruled 2026-11-16): a backstop, since
        // every raise commits on the synchronous standby and every take
        // needs every book group's. Until it ends, only commands stamped
        // with a shard's epoch are held back, UNAVAILABLE, "ask again";
        // every other is served at once. Then on each new database
        // timeline, whichever connection met it first (c5a2 N3).
        stamped.hold();
        meridian_member::background({
            let (bus, raise_book) = (Arc::clone(&bus), raise_book.clone());
            async move {
                meridian_member::shards::raise_book_until_done(
                    Arc::clone(&bus),
                    raise_book.clone(),
                    meridian_member::shards::RECORDS_WITHIN,
                )
                .await;
                stamped.serve();
                meridian_member::shards::raise_book_on_new_timelines(bus, raise_book).await;
            }
        });

        meridian_bor::service::serve(bus.clone(), Arc::clone(&store), clock());
        // This writer group's raise of a plugin shard's epoch (step 3d,
        // checkpoint 5, item 32), which the lake's control writer asks of
        // every group before it answers a take.
        meridian_bor::service::serve_shard_raises(&bus, Arc::clone(&store), groups.mine());
        // A partition's move asked of a group that does not run the moves
        // is answered "not the owner" (M5 5.3), where this writer took its
        // seat in the record.
        if !groups.holds_control() && holding.mover().is_some() {
            meridian_bor::partition_moves::refuse_moves(&bus, Arc::clone(&every_database[0]));
        }
        // A partition's move (step 3d; section 6.8): the control partition's
        // group runs each, one at a time, over every database.
        if groups.holds_control() {
            let mover = meridian_bor::partition_moves::Mover::new(
                every_database.clone(),
                groups,
                meridian_bor::partition_moves::Settings::from_env(),
                clock(),
            )
            .waiting_for_rollout(
                revision.clone(),
                meridian_member::member::seen_every_and_within().1,
            )
            .journalling(bus.clone(), Arc::clone(&store));
            // Through the ownership record where this writer took its seat
            // there (M2 4.2): each move intended, switched or aborted by
            // the holder of the book's group-0 seat, at its token as held
            // at each ask.
            let mover = Arc::new(match holding.mover() {
                Some((open, seated)) => mover.through_record(open, seated),
                None => mover.with_no_record(),
            });
            meridian_bor::partition_moves::serve(&bus, &store, &mover);
            // A changed count of writer groups (section 6.8, Triggers): each
            // partition its head names for another group than its owner at
            // the count now moved to it, one at a time, at start and each
            // minute after.
            // One group: each move the record holds `moving` finished or
            // undone from the record, then each account's move closed and
            // never opened, opened, at start and each minute after (M2 4.2,
            // Crashes; step 3d); with several, the rebalance below does both.
            if !groups.several() {
                let (bus, store, mover) = (bus.clone(), Arc::clone(&store), Arc::clone(&mover));
                meridian_member::background(async move {
                    loop {
                        let (bus, store, mover) =
                            (bus.clone(), Arc::clone(&store), Arc::clone(&mover));
                        let _ = tokio::task::spawn_blocking(move || {
                            meridian_bor::partition_moves::sweep_one_group(
                                &bus,
                                store.as_ref(),
                                &mover,
                            )
                        })
                        .await;
                        // INTERIM(v32): a move cut by its mover's restart is tried again only by this minute's sweep where the first look finds the source's raise a moment late, and until then the item is refused with "ask again", until a move left standing is looked at again sooner, before v32's release
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    }
                });
            }
            if groups.several() {
                let (bus, store, mover) = (bus.clone(), Arc::clone(&store), Arc::clone(&mover));
                meridian_member::background(async move {
                    loop {
                        let (bus, store, mover) =
                            (bus.clone(), Arc::clone(&store), Arc::clone(&mover));
                        let moved = tokio::task::spawn_blocking(move || {
                            meridian_bor::partition_moves::rebalance(&bus, store.as_ref(), &mover)
                                .len()
                        })
                        .await
                        .unwrap_or(0);
                        if moved > 0 {
                            tracing::info!(
                                moved,
                                "partitions moved by the changed count of writer groups"
                            );
                        }
                        // The same limit as the one-group loop's above.
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    }
                });
            }
        }
        // Its raises done and its handlers in place, a move's among them, it
        // answers what is addressed to its writer group (M5 4.2). A reader
        // of the book answers `any` alone: no row of the book's is its
        // readers'.
        bus.serve_as_writer_of(groups.mine())?;
        // The start's snapshots (v26; W9.10): every account whose journal
        // since its latest snapshot of this format reaches the interval --
        // a quiet one, or one upgraded from an older format -- kept now, off
        // the runtime's threads, while the book serves.
        let book_member = instance_id.clone();
        tokio::task::spawn_blocking(move || {
            match postgres.backfill_snapshots(None) {
                Ok(kept) => tracing::info!(kept, "the book's snapshots are taken where due"),
                Err(failed) => tracing::warn!(%failed, "the book's start-up snapshots stopped"),
            }
            // The expand's sender backfill (M8 3.8 step 3): entries kept
            // before their sender was, each batch under its partition's lock;
            // this member's own, the book's.
            match postgres.backfill_senders(None, SENDER_BACKFILL_BATCH, &book_member) {
                Ok((filled, left, skipped)) => tracing::info!(
                    filled,
                    left,
                    skipped,
                    "entries kept before their sender are filled"
                ),
                Err(failed) => tracing::warn!(%failed, "the book's sender backfill stopped"),
            }
        });
        // Each currency's cash instrument (contract v18): the codes held
        // before resolved once and said to be filled in.
        // Read from the store, which blocks: off the runtime's own threads.
        tokio::task::block_in_place(|| meridian_bor::cash::load(store.as_ref()));
        meridian_member::background(meridian_bor::cash::sweep_forever(
            bus.clone(),
            Arc::clone(&store),
            meridian_bor::cash::SWEEP_EVERY,
        ));

        // W9.9: subscribed before this returns; only the following is
        // spawned. And swept, for a replacement said while this was away.
        meridian_member::background(meridian_bor::service::follow_replacements(
            bus.clone(),
            Arc::clone(&store),
        ));
        meridian_member::background(meridian_bor::service::sweep_forever(
            bus.clone(),
            Arc::clone(&store),
            meridian_bor::service::SWEEP_EVERY,
        ));

        // The order path (W11, contract v22): orders whose time in force
        // ended by the deployment's clock expired, as the book's own act;
        // and, once at the upgrade, every account held recorded as waiting
        // for compliance (W9.13, decisions/031).
        let backfilling = bus.clone();
        let held = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || {
            meridian_bor::order_service::backfill_waits(&backfilling, held.as_ref())
        })
        .await
        {
            Ok(Ok(recorded)) if recorded > 0 => tracing::info!(
                recorded,
                "every account the book held is recorded as waiting for compliance"
            ),
            Ok(Ok(_)) => {}
            Ok(Err(why)) => tracing::warn!(
                why,
                "the accounts held could not be recorded as waiting for compliance"
            ),
            Err(failed) => tracing::warn!(%failed, "the waiting backfill failed"),
        }
        meridian_member::background(meridian_bor::order_service::expire_forever(
            bus.clone(),
            Arc::clone(&store),
            meridian_bor::order_service::EXPIRE_EVERY,
        ));

        // The control journal (step 3d; section 6.3, option (c)): the
        // book's takeovers, findings and assignments journalled on
        // `~control` by the control partition's group, the ones kept before
        // 3d backfilled first, then each new one within a minute.
        if groups.holds_control() {
            let journaling = bus.clone();
            let held = Arc::clone(&store);
            meridian_member::background(async move {
                loop {
                    let (bus, store) = (journaling.clone(), Arc::clone(&held));
                    match tokio::task::spawn_blocking(move || {
                        meridian_bor::control::journal_owed(&bus, store.as_ref())
                    })
                    .await
                    {
                        Ok(Ok(0)) => {}
                        Ok(Ok(journalled)) => tracing::info!(
                            journalled,
                            "the book's takeovers, findings and assignments journalled on its control"
                        ),
                        Ok(Err(why)) => tracing::warn!(why, "the book's control journal was not brought up to date"),
                        Err(failed) => tracing::warn!(%failed, "the book's control journal failed"),
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                }
            });
        }
        // Booking (W11.30, contract v24): the child entries every booking
        // owes the other accounts it allocates to, swept for on start and
        // every quarter hour; and, once at the upgrade, the escape hatch for
        // orders on local records recorded on by default (W11.36,
        // decisions/031).
        let backfilling = bus.clone();
        let held = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || {
            meridian_bor::booking_service::backfill_local_record_orders(&backfilling, held.as_ref())
        })
        .await
        {
            Ok(Ok(true)) => tracing::info!("orders on local records are allowed, by default"),
            Ok(Ok(false)) => {}
            Ok(Err(why)) => tracing::warn!(why, "the escape hatch's default could not be recorded"),
            Err(failed) => tracing::warn!(%failed, "the escape hatch's backfill failed"),
        }
        // Contract v26 (W11.38, decisions/031): the agents' guard recorded
        // on at the upgrade, once.
        let backfilling = bus.clone();
        let held = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || {
            meridian_bor::booking_service::backfill_agent_orders_demo_only(
                &backfilling,
                held.as_ref(),
            )
        })
        .await
        {
            Ok(Ok(true)) => tracing::info!("agents may place orders on demo connections only"),
            Ok(Ok(false)) => {}
            Ok(Err(why)) => tracing::warn!(why, "the agents' guard could not be recorded"),
            Err(failed) => tracing::warn!(%failed, "the agents' guard's backfill failed"),
        }
        // Contract v29 (W11.11, W11.27; decisions/031): once, the
        // fixed-income records held before the upgrade backfilled.
        let backfilling = bus.clone();
        let held = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || {
            meridian_bor::fixed_income_backfill::backfill(&backfilling, held.as_ref())
        })
        .await
        {
            Ok(Ok(written)) if written > 0 => tracing::info!(
                written,
                "the fixed-income records held before the upgrade are backfilled"
            ),
            Ok(Ok(_)) => {}
            Ok(Err(why)) => tracing::warn!(why, "the fixed-income backfill waits"),
            Err(failed) => tracing::warn!(%failed, "the fixed-income backfill failed"),
        }
        // Contract v29 (W11.11; ruling 992): the factors a pool's fills
        // await, read from the lake on start and every quarter hour, each
        // published one revised as the book's own record.
        meridian_member::background(meridian_bor::factors::sweep_forever(
            bus.clone(),
            Arc::clone(&store),
            meridian_bor::factors::SWEEP_EVERY,
        ));
        meridian_member::background(meridian_bor::booking_service::sweep_forever(
            bus.clone(),
            Arc::clone(&store),
            meridian_bor::booking_service::sweep_every(groups.count()),
        ));

        // Contract v26 (W11.34): the affirmation deadline and the
        // deployment's time zone, read from the conductor now and again, for
        // a held booking's due_by.
        meridian_member::background(meridian_bor::deadline::follow_forever(
            bus.clone(),
            meridian_bor::deadline::READ_EVERY,
        ));

        // W5.20, said on the bus for the instrument store to carry outward.
        let reporting = bus.clone();
        let schema = meridian_bor::migrations::latest();
        meridian_member::background(async move {
            report_inward_forever(reporting, "bor", schema).await
        });

        tracing::info!(instance_id, started_at_ns = now_ns(), "the book is serving");
        if ready.serving_on_unless(&bus, &mut told).await {
            let _ = told.wait_for(|told| *told).await;
        }
        tracing::info!("stopping");
        // No lease fences this writer's group (the tolerant default), and
        // its replacement starts beside it while it serves on: it commits
        // nothing more, from now (stage T's review, finding 3; ruled
        // 2026-11-15). What is addressed to its group is left to its
        // replacement first (M5 5.5). A write it receives on `any` is
        // refused with its owner named, its reads and its shared work are
        // left to the members that serve them, and every commit of its own
        // is refused. It only
        // keeps the store's public write topics served meanwhile. With a
        // lease nothing changes: no standby writes until it is given up.
        if !holding.took_over() && groups.mine() != 0 && groups.several() {
            holding.stop_writing(&bus).await;
            tracing::info!(
                writer_group = groups.mine(),
                "told to stop with no lease: committing nothing more"
            );
        }
        // A rollout keeps the store's public topics served (stage T).
        // Fenced meanwhile -- the count lowered, another group's writer
        // taking its partitions over before it serves -- it commits nothing
        // more through any database, at the fence, and answers each request
        // "ask again" until its serve-on ends (ruled 2026-11-18, item 110;
        // review-c5n2 M2), one with no lease too (item 120).
        holding
            .serve_on_until_another_group_serves(
                groups.mine(),
                groups.count(),
                meridian_member::now_ns(),
                another_serves,
                &bus,
            )
            .await;
        holding.release().await;
        Ok(())
    })
}

/// The book over a reader's replicas, and each one's store.
type Replicas = (Arc<dyn meridian_bor::Store>, Vec<Arc<PostgresStore>>);

/// A reader's record-read replicas (contract v30, stage B; step 3d): one
/// database's where the book has one, else every database's, each read from
/// its own replica where the chart names one -- database 0's from
/// `MERIDIAN_BOR_READ_DATABASE_URL`, each past it from
/// `MERIDIAN_BOR_READ_DATABASE_URL_<d>` -- and from the database itself
/// where it names none. Each is waited for where `waits`; else one that does
/// not answer is left to the reads, which the primary answers meanwhile.
fn book_replica(
    databases: &meridian_changes::databases::Databases,
    groups: meridian_changes::groups::Groups,
    partitions: u32,
    waits: bool,
) -> Result<Option<Replicas>, String> {
    let verify = |store: &PostgresStore| {
        store
            .verify()
            .map_err(|failed| Wait::NotYet(failed.to_string()))
    };
    let connect = |url: &str| {
        let connect = match waits {
            true => PostgresStore::connect,
            false => PostgresStore::connect_without_waiting,
        };
        connect(url, 4)
            .map(|store| store.with_groups(groups).with_partitions(partitions))
            .map_err(|failed| failed.to_string())
    };
    let made = |what: &str, url: &str| match waits {
        true => wait_for_store(what, url, connect, verify),
        false => connect(url),
    };
    let named = meridian_changes::databases::read_url_var("bor", 0);
    let first = meridian_member::read_database_url(&named)
        .map(|url| made("the book's read replica", &url))
        .transpose()?;
    if !databases.several() {
        return Ok(first.map(|store| {
            let store = Arc::new(store);
            (
                Arc::clone(&store) as Arc<dyn meridian_bor::Store>,
                vec![store],
            )
        }));
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let mut stores = vec![Arc::new(first)];
    for (d, url) in databases.urls().iter().enumerate().skip(1) {
        let replica = var(&meridian_changes::databases::read_url_var("bor", d as u32))
            .unwrap_or_else(|| url.clone());
        stores.push(Arc::new(made(
            &format!("the book's read replica of database {d}"),
            &replica,
        )?));
    }
    let book = meridian_bor::spread::Spread::new(stores.clone(), groups).over_replicas();
    Ok(Some((Arc::new(book), stores)))
}

/// Entries the sender backfill fills in one transaction (M8 3.8 step 3).
const SENDER_BACKFILL_BATCH: i64 = 500;
