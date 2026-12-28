//! The lake, as its own process (W10, contract v18).
//!
//! What sources say about entities: prices and bars recorded by a data plugin
//! plugins, read by the reading roles, under the deployment's licences,
//! entitlements and priority. It talks to the bus and to its database and to
//! nothing else, and holds no deployment key: licensed data never leaves the
//! deployment, and nothing here reaches the platform (spec/the-lake,
//! requirement 14).
//!
//! Its own process and store, apart from the street's and the book's
//! (decisions/012, decisions/032): the store is its only writer.
//!
//! `meridian-lake migrate` applies its schema, once per release. Starting
//! verifies the schema and serves. One writer per partition: each batch
//! takes its dataset's head in Postgres, so a rolling update running two of
//! these still numbers each partition one batch at a time.

mod starting;

use std::sync::Arc;

use meridian_lake::store::StoreError;
use meridian_lake::{LockTables, PostgresStore};
use meridian_member::waited::Settled;
use meridian_member::{
    bus_from_env, clock, now_ns, on_runtime, report_inward_forever, required, shutdown, var,
    wait_for_store, Ready, Wait,
};

fn main() {
    meridian_member::answer_version();
    let telemetry = meridian_member::start_telemetry("meridian-lake");

    if let Err(failed) = run() {
        tracing::error!("{failed}");
        telemetry.stop();
        std::process::exit(1);
    }
    telemetry.stop();
}

/// A lake reader's following: each change applied to its hot layer.
struct LakeFollows(Arc<meridian_lake::hot::HotStore>);

impl meridian_member::member::Apply for LakeFollows {
    fn apply(&self, partition: &str, changes: &[meridian_changes::Change]) {
        self.0.follow(partition, changes);
    }

    fn reset(&self, partition: &str) {
        self.0.forget_dataset(partition);
    }

    fn let_go(&self, partition: &str, changes: &[meridian_changes::Change]) {
        self.0.let_go(partition, changes);
    }
}

fn run() -> Result<(), String> {
    // Every path this member needs, probed from inside its pod: what
    // `meridian status` and `doctor` read (step 3b).
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return meridian_member::probe::run(&meridian_member::probe::Paths {
            component: "lake",
            domain: Some("lake"),
            database: Some("MERIDIAN_LAKE_DATABASE_URL"),
            record: Some("lake"),
        });
    }
    let url = required("MERIDIAN_LAKE_DATABASE_URL")?;

    match std::env::args().nth(1).as_deref() {
        Some("migrate") => {
            meridian_member::record::refuse_unserved_counts("lake")?;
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
                "the lake's database",
                &url,
                meridian_member::before_the_record::Before::Version {
                    history: "lake_schema_migration",
                    last: meridian_lake::migrations::LAST_BEFORE_THE_RECORD,
                    latest: meridian_lake::migrations::latest(),
                },
            )?;
            meridian_member::migrate_once_it_answers(
                "the lake's database",
                &url,
                |url| PostgresStore::connect(url, 1).map_err(|failed| failed.to_string()),
                |store, lock_waits| {
                    store
                        .migrate_within(&*clock(), lock_waits)
                        .map_err(|failed| failed.to_string())
                },
            )
            .map(|()| {
                tracing::info!(
                    version = meridian_lake::migrations::latest(),
                    "the lake's schema is applied"
                )
            })
            .map_err(|failed| format!("the lake's schema could not be applied: {failed}"))?;
            if let Some(serving) = var("MERIDIAN_SERVING_DATABASE_URL") {
                meridian_member::grant_once_it_answers("the lake's database", &url, || {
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
                "lake",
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
        // One scrub at once, from inside the pod (step 3b): what it found,
        // as JSON.
        Some("scrub") => {
            let said = meridian_member::scrub::run_once(
                "lake",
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
        Some(other) => return Err(format!("{other:?} is not a command; migrate or scrub")),
        None => {}
    }

    meridian_member::record::refuse_unserved_counts("lake")?;
    let ready = Ready::from_env();
    // Its writer group and the lake's count (step 3d; section 6.1): the
    // datasets it writes, and those it hands to their owners.
    // In ha each group's writer reads the write-ahead stream with its own
    // position, and commits its own datasets' writes (stage H).
    let groups = meridian_changes::groups::Groups::from_env()?;
    // Its pool of 8, and in ha 2 more for the write-ahead stream's writer --
    // its batch's transaction and its position -- so its commits never wait
    // behind the lake's reads (the chart's databaseConnections counts them).
    let pool = 8 + if write_ahead_on() {
        meridian_lake::write_ahead::CONNECTIONS
    } else {
        0
    };
    // Its own database login and its sessions' bounds (section 10a).
    meridian_member::serve_database_as("lake");
    // Its databases (step 3d; section 6.4; `lake.databases`): its group
    // writes to database `group mod count`, and reads fan out over them all.
    let databases = meridian_changes::databases::Databases::from_env("lake", &url)?;
    let own = databases.of_group(groups.mine());
    let among = lakes_connections()?;
    // The databases themselves; the read replicas have others.
    let lock_tables = LockTables::default();
    // Its own database's pool, with the write-ahead writer's; every other's
    // for its reads.
    let pool_of = |d: u32| if d == own { pool } else { 8 };
    let placed = |d: u32, store: PostgresStore| {
        store
            .with_groups(groups)
            .with_databases(databases.count())
            .in_database(d)
            .among(among)
            .sharing(&lock_tables)
    };
    let connect = |d: u32, url: &str| {
        let what = if d == 0 {
            "the lake's database".to_string()
        } else {
            format!("the lake's database {d}")
        };
        wait_for_store(
            &what,
            url,
            |url| {
                PostgresStore::connect(url, pool_of(d))
                    .map(|store| placed(d, store))
                    .map_err(|failed| failed.to_string())
            },
            |store| {
                store.verify().map_err(|failed| match failed {
                    StoreError::SchemaAhead(_) => Wait::Refused(failed.to_string()),
                    other => Wait::NotYet(other.to_string()),
                })
            },
        )
    };
    // Every database's store, database 0 first: what the lake writes and
    // reads through, and what a move warms and switches (step 3d).
    let mut every_database: Vec<Arc<PostgresStore>> = Vec::new();
    // INTERIM(v33): a writer's or a standby's start waits, not ready, until every lake database has connected and verified, so while one of several does not answer no member started again comes up, though its own group's database answers: the ranges of a group with no other member running wait for the silent database, their writes refused or unanswered and sent again by their writers; one already running goes on, and nothing is lost; a member already running takes the seat meanwhile and serves what the others hold (seats.rs::a_lake_database_silent_at_the_raise_refuses_its_datasets_by_name_and_serves_the_rest), and a group left with no running member is not served until the silent one answers; ended by v33's first store item, a writer's start on the readers' second constructor (DL 2026-12-25)
    let not_begun = meridian_member::starting::not_begun("lake", &databases);
    if not_begun.is_some() {
        for (d, url) in (0..).zip(databases.urls()) {
            let store = PostgresStore::connect_without_waiting(url, pool_of(d))
                .map_err(|failed| failed.to_string())?;
            every_database.push(Arc::new(placed(d, store)));
        }
        starting::one_answers(&every_database)?;
    } else if databases.several() {
        for (d, url) in databases.urls().iter().enumerate() {
            every_database.push(Arc::new(connect(d as u32, url)?));
        }
    } else {
        every_database.push(Arc::new(connect(0, &url)?));
    }
    // In `ha`, no range's switch until the writer has read the write-ahead
    // stream's identity: the groups' places are kept by it (item 191). In
    // `tolerant`, none: a switch reads and writes no place in a stream
    // (item 191's review, finding 2).
    for store in &every_database {
        if write_ahead_on() {
            store.stream_not_read();
        } else {
            meridian_lake::Store::in_stream(&**store, meridian_lake::postgres::NO_STREAM);
        }
    }
    let spread: Option<Arc<meridian_lake::spread::Spread>> = if databases.several() {
        tracing::info!(
            databases = databases.count(),
            own,
            "the lake writes its group's database and reads every one"
        );
        Some(Arc::new(meridian_lake::spread::Spread::new(
            every_database.clone(),
            groups,
        )))
    } else {
        None
    };
    let record: Arc<dyn meridian_lake::Store> = match &spread {
        Some(spread) => spread.clone(),
        None => every_database[0].clone(),
    };

    // The hot layer in front of the record (step 3a), each layer bounded by
    // its chart value: lake.hotLayer.latestMiB, lake.hotLayer.listingsMiB.
    let bounds = meridian_lake::hot::Bounds::from_mib(
        var("MERIDIAN_LAKE_HOT_LATEST_MIB").as_deref(),
        var("MERIDIAN_LAKE_HOT_LISTINGS_MIB").as_deref(),
    )?;
    let hot = meridian_lake::hot::HotStore::new(Arc::clone(&record), bounds);
    let store: Arc<dyn meridian_lake::Store> = hot.clone();
    tracing::info!(
        latest_mib = bounds.latest_bytes >> 20,
        listings_mib = bounds.listings_bytes >> 20,
        "the lake's hot layer is bounded"
    );
    // The deployment every change is made in, its time, and the writer's
    // epoch, adopted before the first batch (step 3a; ruling 1060). Its time
    // dates each takeover and move this process records (review A1 F1).
    meridian_changes::set_origin(&var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default());
    meridian_changes::set_clock(clock());
    let member = meridian_member::member::Member::from_env("lake", Some("lake"))?;
    // M2 section 5 rule 5's bound (P-7 (b)): a writer's latest rows and
    // listings answer from memory only while its databases confirmed its
    // token within one lease duration, one bound per store database, each
    // confirmed by the commits that database admitted (review-b2-part1
    // F5); a reader's never are held to it.
    if !member.is_reader() {
        let seat = Arc::new(meridian_changes::held::Seat::new(
            own as usize,
            every_database
                .iter()
                .map(|store| {
                    let (held, head) = (Arc::clone(store), Arc::clone(store));
                    meridian_changes::held::Bound::new(
                        clock(),
                        meridian_member::member::seen_every_and_within().1,
                        move || meridian_lake::Store::token(&*held),
                        move |token| {
                            meridian_lake::Store::head_shows(&*head, token)
                                .map_err(|failed| failed.to_string())
                        },
                    )
                })
                .collect(),
        ));
        if let Some(spread) = &spread {
            spread.held_to(Arc::clone(&seat));
        }
        hot.held_to(seat);
    }
    // A reader's record-read replica, made before the runtime and held here,
    // as the primary is, so its blocking client closes its connections after
    // the runtime has stopped, never on its worker (contract v30, stage D;
    // a reader made it inside the runtime from stage C2, connecting in
    // block_in_place after PR CI 43014977978's "Cannot start a runtime from
    // within a runtime").
    let replica = if member.is_reader() {
        lake_replica(&databases, groups, not_begun.is_none(), &lock_tables)?
    } else {
        None
    };
    let instance_id = var("MERIDIAN_INSTANCE_ID").unwrap_or_else(|| "lake-1".into());
    // How many whole answers are built at once (the chart's
    // lake.maxConcurrentAnswers; rulings 957, 958): refused, not guessed,
    // outside 1 to 8.
    let answers_at_once = meridian_lake::pages::answers_at_once(
        var("MERIDIAN_LAKE_MAX_CONCURRENT_ANSWERS").as_deref(),
    )?;
    meridian_member::serve_metrics();
    on_runtime(async {
        // Its working budget (stage M): the limit's share, less the hot
        // layer's bounds and the held answers' budget.
        meridian_member::install_budget(
            "lake",
            (bounds.latest_bytes + bounds.listings_bytes + meridian_lake::pages::MOST_BYTES) as u64,
        )?;
        let bus = bus_from_env(&instance_id).await?;
        // Its requests' sender segment is its component's name (M5 4.1), on
        // a broker URL that names no user too.
        bus.send_as("lake")?;
        // The revision this member runs, said in the lake's database 0 for
        // as long as it runs, whatever its mode (step 3d; `lake_member`,
        // ruled 2026-11-15): what the control group's sweep waits on before
        // it moves a range home to another database.
        let revision = meridian_changes::members::revision(
            meridian_member::VERSION,
            databases.count(),
            groups.count(),
            None,
        );
        {
            let home = Arc::clone(&every_database[0]);
            meridian_member::member::keep_seen(
                "lake",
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
        // A reader member (contract v30, stage B): the lake's reads alone,
        // its hot layer kept by the writer's change log, never writing.
        if member.is_reader() {
            bus.serve_only(meridian_bus::read_after::is_read);
            // Each range's writer group, as a writer reads them, at start and
            // every few seconds: a range is read where it is written (step
            // 3d; a reader that never read them took each range for its
            // dataset's rendezvous owner's once the count of databases was
            // raised). Read from the ownership record, by its replicas too,
            // which take no seat; a record that does not answer, or names no
            // raise yet, is waited for.
            // INTERIM(v33): a reader whose login lacks a right on the ownership record says that the control database does not answer, the record's own words after it, and asks again each second, not ready, until it is granted (by reading; no test); ended by a reader's sessions on the record being refused by type, as a seat's are
            let through = meridian_member::record::reading_from_env()?;
            let (replica, replicas) = replica.clone().unzip();
            let mut reads = every_database.clone();
            reads.extend(replicas.into_iter().flatten());
            let unseated: Arc<meridian_changes::assignment::Seated> = Arc::new(|| None);
            PostgresStore::all_through_record(&reads, through.clone().map(|open| (open, unseated)));
            // Refused by every store it reads, its replicas' too, before its
            // first read: what it has not begun.
            for (store, left) in reads
                .iter()
                .flat_map(|s| not_begun.iter().map(move |l| (s, l)))
            {
                store.refuse_not_begun(left);
            }
            let where_read = || {
                tokio::task::block_in_place(|| -> Result<(), String> {
                    if groups.several() {
                        record
                            .read_owners_again()
                            .map_err(|failed| failed.to_string())?;
                    }
                    reads.iter().try_for_each(|store| store.look_out_of_reach())
                })
            };
            if through.is_some() {
                meridian_member::record::waited_for(where_read).await;
            } else {
                where_read().map_err(|failed| {
                    format!("the ranges' writer groups could not be read: {failed}")
                })?;
            }
            if groups.several() {
                let reading = Arc::clone(&record);
                meridian_member::background(async move {
                    loop {
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        let record = Arc::clone(&reading);
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Err(failed) = record.read_owners_again() {
                                tracing::debug!(%failed, "the ranges' writer groups were not read again");
                            }
                        })
                        .await;
                    }
                });
            }
            // What is in a database it does not run is refused by name, as a
            // writer's is. The look reads the data configuration too, where the
            // lake below could not as it was made. That failing is not the
            // look failing: the next would wait longer.
            let serving: Arc<std::sync::OnceLock<Arc<meridian_lake::service::Lake>>> =
                Arc::default();
            let configured = Arc::clone(&serving);
            let look = move || {
                let looked = reads.iter().try_for_each(|store| store.look_out_of_reach());
                if let Some(Err(failed)) =
                    configured.get().map(|lake| lake.read_configuration_again())
                {
                    tracing::debug!(%failed, "the data configuration was not read yet: tried again");
                }
                looked
            };
            // Where it starts following from: the primary's heads before its
            // hot layer holds anything.
            // Told to stop, heard from its first heads' wait on: before it,
            // nothing of this arm listens, and a signal ends the process.
            let mut heard = None;
            let followed = match &not_begun {
                None => {
                    meridian_member::look_every_few_seconds(look);
                    let told = heard.insert(meridian_member::stopping());
                    let start = tokio::task::block_in_place(|| {
                        meridian_member::starting::first_heads("the lake's heads", told, || {
                            record.heads().map_err(|failed| match failed {
                                StoreError::Unavailable(_) => Wait::NotYet(failed.to_string()),
                                failed => Wait::Refused(failed.to_string()),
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
            // Its replies' watermarks: what it has applied, for an answer
            // from its hot layer (spec section 5).
            let applied = Arc::clone(&followed);
            let reading = meridian_lake::reader::ReaderStore::new(
                Arc::clone(&hot),
                Arc::clone(&record),
                replica,
                Arc::new(move || applied.heads().into_iter().collect()),
            );
            if let Some(left) = &not_begun {
                reading.refuse_not_begun(left);
            }
            let lake = meridian_lake::service::serve(bus.clone(), reading, clock());
            let _ = serving.set(Arc::clone(&lake));
            lake.build_at_most(answers_at_once);
            // It reads every writer group's database, so it answers what is
            // addressed to the readers of each (M5 4.2).
            for group in 0..groups.count() {
                bus.serve_as_reader_of(group)?;
            }
            let (primary, whole) = (Arc::clone(&record), Arc::clone(&record));
            member.read(
                &bus,
                followed,
                Arc::new(LakeFollows(Arc::clone(&hot))),
                Arc::new(meridian_bus::read_after::HeadsOf {
                    of: move |partitions: &[String]| {
                        primary
                            .heads_of(&meridian_lake::range::datasets_of(partitions))
                            .map_err(|failed| failed.to_string())
                    },
                    all: move || whole.heads().map_err(|failed| failed.to_string()),
                }),
            )?;
            let reporting = bus.clone();
            let schema = meridian_lake::migrations::latest();
            meridian_member::background(async move {
                report_inward_forever(reporting, "lake", schema).await
            });
            meridian_member::background(meridian_member::report_latency_forever(bus.clone()));
            tracing::info!(
                instance_id,
                answers_at_once,
                "the lake is serving reads, as a reader"
            );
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
        // The write-ahead stream's own connection, where the chart says the
        // lake writes ahead: made before the Lease is asked for, and waited
        // for as the bus's first is, so a broker server away for its roll
        // costs a standby a wait and never a writer its process (run
        // 51675426015: made once after the take, one server's name gone,
        // and the lake ended holding its Lease). Made once, the client
        // library makes it again by itself. A wait at start only: a
        // connection lost later is no gate on the Lease (M2 4.1.2's
        // registered limit stands). Not ready meanwhile, and said so.
        let stream_url = match write_ahead_on() {
            true => Some(required("MERIDIAN_BROKER_URL")?),
            false => None,
        };
        let mut stopping = told.clone();
        let stream = stream_url.as_deref().map(|url| {
            meridian_member::waited::reached_before_lease(
                "the write-ahead stream's broker",
                &mut stopping,
                move || meridian_bus::NatsBackend::client(url),
            )
        });
        let lease = member.wait_to_write_unless(&bus, &mut told);
        let Some((stream, holding)) =
            meridian_member::waited::first_then_lease(stream, lease).await?
        else {
            tracing::info!("stopping");
            return Ok(());
        };
        // What the record says of a range is asked there, at any count of
        // writer groups: by each raise, of an open range the take did not
        // name, and by a write to one held, or held above this writer's
        // token for it. With several groups, each new dataset this writer is
        // asked to write is also placed there first, under its own seat,
        // where it took one: only its own group's, over the record's count
        // (M2 10.7; DL 2026-12-20, L9). Wired before the ranges are named:
        // an unnamed one is named by the record's row.
        PostgresStore::all_through_record(&every_database, holding.mover());
        // The pin's read of the record, a right not granted yet told by its
        // type and never worded as the record's silence.
        if let Some(open) = holding.sessions_by_type() {
            for store in &every_database {
                store.names_through_record(Arc::clone(&open));
            }
        }
        // Each range's writer group (step 3d; `writer_group` ruled
        // 2026-11-14): the control partition's group names every one not
        // named yet, by the ownership record's row for it where one is
        // wired, else by its dataset's owner at the count now (CTO
        // 2026-12-22; M2 4.3 steps 4 and 5), so a later change of the count
        // moves nothing until a move moves it; every member reads them at
        // start and every few seconds, and again wherever a write found
        // them changed. Read before the epoch is adopted, which goes by
        // them, and before this writer's seat is taken: the pin reads the
        // record's rows, which no seat take changes, and takes nothing
        // there. The record silent, nothing is pinned and the start waits
        // as for its seat. Where it holds no lease: here, once, in place,
        // heard if told to stop. Where it holds one: in every attempt at
        // its seat (`epoch_naming`), its Lease renewed and read first, an
        // attempt that named or read nothing tried again in place and its
        // Lease given back after one lease duration; never the end of its
        // process (the take-over review's finding 1).
        let pin = || -> Result<u64, String> {
            let mut pinned = 0;
            for store in &every_database {
                pinned += store.pin_owners().map_err(|failed| failed.to_string())?;
            }
            Ok(pinned)
        };
        // By the record's rows where one is wired, so by every group and not
        // control's alone; else by the furthest row over every database, a
        // written row before a move's pointer (the review's C4).
        let read_owners = || {
            record
                .read_owners_again()
                .map_err(|failed| failed.to_string())
        };
        if groups.several() && !holding.took_over() {
            let named = tokio::task::block_in_place(|| -> Result<Option<()>, String> {
                if groups.holds_control() {
                    let pinned = meridian_member::wait_until_unless(
                        "the lake's ranges to be named their writer groups",
                        &told,
                        || pin().map_err(Wait::NotYet),
                    )?;
                    match pinned {
                        None => return Ok(None),
                        Some(0) => {}
                        Some(pinned) => {
                            tracing::info!(pinned, "each range named its writer group")
                        }
                    }
                }
                meridian_member::wait_until_unless(
                    "where the lake's ranges are to be read",
                    &told,
                    || read_owners().map_err(Wait::NotYet),
                )
            })?;
            if named.is_none() {
                tracing::info!("stopping");
                return Ok(());
            }
        }
        if holding.mover().is_some() {
            // What it holds in a database this member does not run, its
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
                // its ranges' heads are ahead in (step 3d) -- carries a
                // record's generation.
                || {
                    for database in &every_database {
                        if database
                            .stamped()
                            .map_err(|failed| format!("the lake's database: {failed}"))?
                        {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                },
                || {
                    store
                        .adopt()
                        .map_err(|failed| format!("the lake could not adopt its epoch: {failed}"))
                },
                || {
                    store
                        .head_epoch()
                        .map(|_| ())
                        .map_err(|failed| format!("the lake's database: {failed}"))
                },
                || {
                    if !groups.several() {
                        return Ok(());
                    }
                    if groups.holds_control() {
                        let pinned = pin()
                            .map_err(|failed| format!("the lake's writer groups: {failed}"))?;
                        if pinned > 0 {
                            tracing::info!(pinned, "each range named its writer group");
                        }
                    }
                    read_owners().map_err(|failed| format!("the lake's writer groups: {failed}"))
                },
                (
                    |by| {
                        store
                            .take_over(by)
                            .map_err(|failed| format!("the lake could not take over: {failed}"))
                    },
                    || store.forget_taken(),
                ),
            )
        })?;
        let Some(epoch) = adopted else {
            tracing::info!("stopping");
            return Ok(());
        };
        tracing::info!(epoch, "the lake writes under its epoch");
        let watched = Arc::clone(&store);
        let writing = Arc::clone(&store);
        // Before its lease is let go, however it stops (M5 5.5).
        let stopping = every_database.clone();
        holding.stops_by(true, move || {
            for store in &stopping {
                store.stop_committing();
            }
        });
        holding.keep(
            move || writing.epoch(),
            move || watched.head_epoch().map_err(|failed| failed.to_string()),
        );
        // Its partitions in its report, as its record lists them, and its
        // control partition: what a standby following it names (CI
        // 44556229125: a writer named none).
        let listing = Arc::clone(&record);
        holding.report_partitions(move || {
            listing
                .heads()
                .map(|heads| {
                    heads
                        .into_keys()
                        .chain([meridian_changes::CONTROL.to_string()])
                        .collect()
                })
                .map_err(|failed| failed.to_string())
        });
        // A new database timeline raises the epoch (contract v30, stage C):
        // the hot layer let go of what the record may have lost.
        let following = Arc::clone(&store);
        holding.follow_timeline(&bus, "lake", move || {
            following
                .follow_timeline()
                .map_err(|failed| failed.to_string())
        });
        // Several writer groups (step 3d; section 6.7): each write's
        // datasets of another group handed to it, and the writes handed to
        // this group answered here; a group past the first serves its
        // writes, its ranges' splits and the change log alone, and does
        // none of the lake's own work. Before the lake's handlers.
        if groups.several() {
            hot.for_group(groups);
            // INTERIM(v32): the lake's hand-on of a write of rows, and the pre-route before it, are set up here, until A2 (v32.2) has each write's asker address its owners.
            bus.hand_writes_on(groups.mine(), meridian_lake::service::is_record_write);
            // Its owner decided from the request first (the ownership
            // pre-check decided 2026-11-13): a write wholly another group's
            // handed to it before any of its rows is checked.
            bus.route_writes_by(move |topic, envelope| {
                meridian_lake::service::owner_of_write(groups, topic, envelope)
            });
            let reading = Arc::clone(&record);
            meridian_member::background(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    let record = Arc::clone(&reading);
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Err(failed) = record.read_owners_again() {
                            tracing::debug!(%failed, "the ranges' writer groups were not read again");
                        }
                    })
                    .await;
                }
            });
            if !groups.holds_control() {
                let changes = meridian_changes::read_changes_topic("lake");
                bus.serve_only(move |topic| {
                    meridian_lake::service::is_record_write(topic)
                        || topic == meridian_lake::service::SPLIT_PARTITION
                        || topic == changes
                        // Its raise of a shard's epoch (step 3d, item 32).
                        || meridian_changes::shard_fence::is_raise_topic(topic)
                });
            }
            tracing::info!(
                group = groups.mine(),
                groups = groups.count(),
                "the lake writes its writer group's datasets, and hands every other's to their owners"
            );
        }
        // Several databases (step 3d; section 6.4): group 0's writer copies
        // what database 0 keeps about rows elsewhere into their databases
        // and relays each database's own control journal into database 0's,
        // as it starts and at each sweep, under its lease.
        if let (Some(spread), true) = (&spread, groups.holds_control()) {
            let sweeping = Arc::clone(spread);
            std::thread::spawn(move || loop {
                sweeping.reconcile_and_say();
                match sweeping.relay() {
                    Ok(0) => {}
                    Ok(relayed) => tracing::info!(
                        relayed,
                        "the lake's databases' own records relayed into database 0's"
                    ),
                    Err(failed) => {
                        tracing::warn!(%failed, "the lake's databases' own records were not relayed; again at the next sweep")
                    }
                }
                std::thread::sleep(std::time::Duration::from_secs(SWEEP_SECONDS));
            });
        }
        // The scrub, under the lease (step 3b, integrity at rest): the
        // control partition's group's, which reads every dataset, in every
        // database (each database's findings in its own journal). Its own
        // store takes its turn among this member's others on the server.
        for scrubbing in databases.urls().to_vec() {
            if !groups.holds_control() {
                break;
            }
            let lock_tables = lock_tables.clone();
            meridian_member::scrub::forever("lake", move || {
                meridian_member::scrub::run_once(
                    "lake",
                    || {
                        let store = PostgresStore::connect(&scrubbing, 1)
                            .map_err(|failed| failed.to_string())?
                            .sharing(&lock_tables);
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
        // `lake_row` partitioned online (step 3d; section 6.2): the rows
        // kept before it copied behind into their ranges' months, a page at
        // a time, by the control partition's group's writer, under its lease;
        // nothing once none is left. The rows move inside Postgres: the
        // lake holds a page's row places, never its rows.
        if groups.holds_control() {
            let converting = url.clone();
            std::thread::spawn(move || convert_forever(&converting));
        }
        // A range's move (step 3d; section 6.8): the control partition's
        // group runs each, one at a time, over every database; and, with
        // several groups, those a changed count calls for, at start and
        // each minute after.
        if groups.holds_control() {
            let mover = meridian_lake::partition_moves::Mover::new(
                every_database.clone(),
                groups,
                meridian_lake::partition_moves::Settings::from_env(),
                clock(),
            )
            .waiting_for_rollout(
                revision.clone(),
                meridian_member::member::seen_every_and_within().1,
            )
            .logging();
            // Through the ownership record where this writer took its seat
            // there (M2 4.2): each move intended, switched or aborted by
            // the holder of the lake's group-0 seat, at its token as held
            // at each ask.
            let mover = Arc::new(match holding.mover() {
                Some((open, seated)) => mover.through_record(open, seated),
                None => mover.with_no_record(),
            });
            meridian_lake::partition_moves::serve(&bus, &mover);
            // At start and each minute after, whatever the count of groups:
            // each move the record holds `moving` finished or undone from
            // the record (M2 4.2, Crashes); with several groups, then the
            // moves a changed count calls for.
            meridian_member::background(async move {
                loop {
                    let mover = Arc::clone(&mover);
                    let moved = tokio::task::spawn_blocking(move || mover.sweep().len())
                        .await
                        .unwrap_or(0);
                    if moved > 0 {
                        tracing::info!(
                            moved,
                            "ranges moved by the sweep: finished from the record, or by the \
                             changed count of writer groups"
                        );
                    }
                    // INTERIM(v32): a move cut by its mover's restart is tried again only by this minute's sweep where the first look finds the source's raise a moment late, and until then the item is refused with "ask again", until a move left standing is looked at again sooner, before v32's release
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                }
            });
        }
        // Every plugin shard's epoch, in every database this member writes,
        // raised to the highest its takes' records name before it serves: a
        // database that lost a raise, or joined later, holds it (review c5a
        // H1, L1).
        // Tried again in place while it fails as the store's `Unavailable`,
        // by its type, which every database error is: one that lasts, a
        // right its login lacks (SQLSTATE 42501) among them, is waited out
        // as one that passes is, the database's own words and SQLSTATE in
        // its log, its `waiting` and its step-down (the CTO, 2026-12-24,
        // batch h point 1). Its Lease is renewed meanwhile. A stop is
        // heard between tries, so within one try's own bound: 15 s, a
        // figure (`meridian_lake::postgres::RESEAT_TRY_AT_MOST`, and what
        // is not in it). With a Lease, one lease duration from its first
        // failed try with no try through and it steps down, its Lease
        // given back: 39 s at most by that figure. With none, it waits as
        // any start does.
        let within = holding
            .took_over()
            .then(|| meridian_member::member::seen_every_and_within().1);
        let reseated = tokio::task::block_in_place(|| {
            meridian_member::waited::settled_unless(
                "the plugin shards' epochs to be raised to their records'",
                &told,
                within,
                || {
                    store.reseat_shards().map_err(|failed| match failed {
                        StoreError::Unavailable(_) => Wait::NotYet(failed.to_string()),
                        other => Wait::Refused(format!(
                            "the plugin shards' epochs were not raised to their records': {other}"
                        )),
                    })
                },
            )
        })?;
        match reseated {
            None => {
                tracing::info!("stopping");
                holding.release().await;
                return Ok(());
            }
            Some(Settled::Done(0)) => {}
            Some(Settled::Done(raised)) => tracing::warn!(
                raised,
                "plugin shards' epochs raised to their records' as the lake starts"
            ),
            Some(Settled::OutPast(failed)) => {
                holding
                    .stepping_down()
                    .now(&format!(
                        "the plugin shards' epochs were not raised to their records' within one \
                         lease duration: {failed}"
                    ))
                    .await
            }
        }
        // Every handler and subscription in place before this returns.
        let lake =
            meridian_lake::service::serve_grouped(bus.clone(), Arc::clone(&store), clock(), groups);
        lake.build_at_most(answers_at_once);
        // The book's writer groups (`bor.writerGroups`; step 3d, checkpoint
        // 5, item 32): each raises a shard's epoch before a take is answered.
        lake.with_book_groups(book_writer_groups()?);
        // Its raises done and its handlers in place, it answers what is
        // addressed to its writer group, and what that group's readers
        // answer (M5 4.2).
        bus.serve_as_writer_of(groups.mine())?;

        // The write-ahead stream in `ha` (the resilience spec's section 4;
        // the rulings of 2026-11-08): the data plugins' writes taken from
        // it, each batch recorded with the stream's position, by this
        // member alone while it writes. The chart says so where the broker
        // keeps JetStream; `tolerant` has none.
        if let Some(client) = stream {
            // The broker's largest message, as it says it: the stream
            // holds at least 16 of them.
            let max_payload = u64::try_from(client.server_info().max_payload).unwrap_or(u64::MAX);
            let bounds = write_ahead_bounds(max_payload)?;
            // A shard's raise reads the stream's place (review c5a H2).
            lake.with_write_ahead(client.clone());
            let writing = Arc::clone(&lake);
            let stepping = holding.stepping_down();
            meridian_member::background(async move {
                if let Err(failed) =
                    meridian_lake::write_ahead::write_forever(writing, client, bounds, |why| {
                        match why {
                            Some(why) => meridian_member::member::said().set_waiting(why),
                            None => meridian_member::member::said().done_waiting(),
                        }
                    })
                    .await
                {
                    stepping.now(&failed).await;
                }
            });
        }

        // W5.20, said on the bus for the instrument store to carry outward:
        // the component's health and schema, never a row or a dataset.
        let reporting = bus.clone();
        let schema = meridian_lake::migrations::latest();
        meridian_member::background(async move {
            report_inward_forever(reporting, "lake", schema).await
        });
        // Its own hop's ages, to the monitor (W4.16; ruling 606).
        meridian_member::background(meridian_member::report_latency_forever(bus.clone()));

        tracing::info!(
            instance_id,
            answers_at_once,
            started_at_ns = now_ns(),
            "the lake is serving"
        );
        if ready.serving_on_unless(&bus, &mut told).await {
            let _ = told.wait_for(|told| *told).await;
        }
        tracing::info!("stopping");
        // No lease fences this writer's group (the tolerant default), and
        // its replacement starts beside it while it serves on: it commits
        // nothing more, from now (stage T's review, finding 3; ruled
        // 2026-11-15). What is addressed to its group is left to its
        // replacement first (M5 5.5). Every write it receives is handed on -- its own
        // group's to its group, where its replacement answers once it
        // serves -- its reads and its shared work are left to the members
        // that serve them, and every commit of its own is refused. It only
        // keeps the store's public write topics served meanwhile. With a
        // lease nothing changes: no standby writes until it is given up.
        if !holding.took_over() && groups.mine() != 0 && groups.several() {
            holding.stop_writing(&bus).await;
            tracing::info!(
                writer_group = groups.mine(),
                "told to stop with no lease: committing nothing more, every write handed on"
            );
        }
        // A rollout keeps the store's public topics served (stage T).
        // Fenced meanwhile -- the count lowered, another group's writer
        // taking its partitions over before it serves -- it commits nothing
        // more through any database, at the fence, and answers each request
        // "ask again" until its serve-on ends (ruled 2026-11-18, item 110;
        // review-c5n2 M2), one that already hands every write on, with no
        // lease, too (item 120): nothing more handed on by the owners it
        // last read.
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

/// Copy the rows kept before the lake's ranges into their months until none
/// is left (step 3d; section 6.2): a page, then a pause, so the writer's own
/// work goes first; a page that fails tried again shortly.
fn convert_forever(url: &str) {
    let store = loop {
        match PostgresStore::connect(url, 1) {
            Ok(store) => break store,
            Err(failed) => {
                tracing::warn!(%failed, "the lake's rows could not be converted yet");
                std::thread::sleep(std::time::Duration::from_secs(5));
            }
        }
    };
    let mut moved: u64 = 0;
    loop {
        match store.convert_page() {
            Ok(0) => {
                if moved > 0 {
                    tracing::info!(
                        moved,
                        "the lake's rows kept before its ranges are converted"
                    );
                }
                return;
            }
            Ok(rows) => {
                moved += rows;
                if moved % 100_000 < rows {
                    tracing::info!(moved, "the lake's rows kept before its ranges, converting");
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            Err(failed) => {
                tracing::warn!(%failed, "a page of the lake's rows was not converted; again shortly");
                std::thread::sleep(std::time::Duration::from_secs(2));
            }
        }
    }
}

/// Whether this deployment's data plugins write ahead to the stream: the
/// chart says so in `ha`, where the broker keeps JetStream at three.
fn write_ahead_on() -> bool {
    var("MERIDIAN_LAKE_WRITE_AHEAD").as_deref() == Some("jetstream")
}

/// The stream's bounds (`lake.writeAhead.maxAge`, `lake.writeAhead.maxBytes`):
/// how long it holds a write the lake has not recorded, and how much it
/// holds; refused where the chart says something that is neither, or less
/// than 16 of the broker's largest message (`max_payload` bytes). On the
/// broker's three servers, a majority holding each write before its plugin
/// is answered.
fn write_ahead_bounds(max_payload: u64) -> Result<meridian_lake::write_ahead::Bounds, String> {
    meridian_lake::write_ahead::Bounds::from_said(
        var("MERIDIAN_LAKE_WRITE_AHEAD_MAX_AGE").as_deref(),
        var("MERIDIAN_LAKE_WRITE_AHEAD_MAX_BYTES").as_deref(),
        3,
        max_payload,
    )
}

/// How often group 0's writer reconciles the lake's databases and relays
/// their own records (step 3d; section 6.4).
const SWEEP_SECONDS: u64 = 30;

/// The lake over a reader's replicas, and each one's store.
type Replicas = (Arc<dyn meridian_lake::Store>, Vec<Arc<PostgresStore>>);

/// A reader's record-read replicas (contract v30, stage B; step 3d): one
/// database's where the lake has one, else every database's, each read from
/// its own replica where the chart names one -- database 0's from
/// `MERIDIAN_LAKE_READ_DATABASE_URL`, each past it from
/// `MERIDIAN_LAKE_READ_DATABASE_URL_<d>` -- and from the database itself
/// where it names none, whose lock tables are `databases_own`. Each is waited
/// for where `waits`; else one that does not answer is left to the reads,
/// which the primary answers meanwhile.
fn lake_replica(
    databases: &meridian_changes::databases::Databases,
    groups: meridian_changes::groups::Groups,
    waits: bool,
    databases_own: &LockTables,
) -> Result<Option<Replicas>, String> {
    let verify = |store: &PostgresStore| {
        store
            .verify()
            .map_err(|failed| Wait::NotYet(failed.to_string()))
    };
    let among = lakes_connections()?;
    let replicas = LockTables::default();
    let connect = |url: &str| {
        let connect = match waits {
            true => PostgresStore::connect,
            false => PostgresStore::connect_without_waiting,
        };
        let replica = !databases.urls().iter().any(|own| own == url);
        connect(url, 4)
            .map(|store| {
                store
                    .with_groups(groups)
                    .with_databases(databases.count())
                    .among(among)
                    .sharing(if replica { &replicas } else { databases_own })
            })
            .map_err(|failed| failed.to_string())
    };
    let made = |what: &str, url: &str| match waits {
        true => wait_for_store(what, url, connect, verify),
        false => connect(url),
    };
    let named = meridian_changes::databases::read_url_var("lake", 0);
    let first = meridian_member::read_database_url(&named)
        .map(|url| made("the lake's read replica", &url))
        .transpose()?;
    if !databases.several() {
        return Ok(first.map(|store| {
            let store = Arc::new(store);
            (
                Arc::clone(&store) as Arc<dyn meridian_lake::Store>,
                vec![store],
            )
        }));
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let mut stores = vec![Arc::new(first)];
    for (d, url) in databases.urls().iter().enumerate().skip(1) {
        let replica = var(&meridian_changes::databases::read_url_var("lake", d as u32))
            .unwrap_or_else(|| url.clone());
        // Each answering the ranges its database's groups write (step 3d).
        stores.push(Arc::new(
            made(
                &format!("the lake's read replica of database {d}"),
                &replica,
            )?
            .in_database(d as u32),
        ));
    }
    let lake = meridian_lake::spread::Spread::new(stores.clone(), groups);
    Ok(Some((Arc::new(lake), stores)))
}

/// The connections the lake's members may hold to one of its databases in
/// all, as the chart counts them: 0 where unset, a member alone on it.
const LAKES_CONNECTIONS_VAR: &str = "MERIDIAN_LAKE_DATABASE_CONNECTIONS";

fn lakes_connections() -> Result<u32, String> {
    match std::env::var(LAKES_CONNECTIONS_VAR) {
        Err(_) => Ok(0),
        Ok(said) => said
            .trim()
            .parse::<u32>()
            .map_err(|_| format!("{LAKES_CONNECTIONS_VAR} is {said:?}; a whole number")),
    }
}

/// The book's count of writer groups, as the chart gives the lake
/// `bor.writerGroups` (step 3d, checkpoint 5, item 32): 1 where unset.
const BOR_WRITER_GROUPS_VAR: &str = "MERIDIAN_BOR_WRITER_GROUPS";

fn book_writer_groups() -> Result<u32, String> {
    match std::env::var(BOR_WRITER_GROUPS_VAR) {
        Err(_) => Ok(1),
        Ok(said) => said
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|count| (1..=64).contains(count))
            .ok_or_else(|| format!("{BOR_WRITER_GROUPS_VAR} is {said:?}; a whole number, 1 to 64")),
    }
}
