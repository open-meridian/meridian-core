//! The deployment's end of the link to the platform, as its own process.
//!
//! Holds the key, makes the outbound connection, carries a person's ask about
//! one of the deployment's records to the platform and the answer back onto the
//! bus (W3.3), and reports what the deployment is running. Decision 011.
//!
//! It holds the configuration store: what a deployment admin authors, which
//! nothing else can rebuild. It held no database until 2026-09-21, on the
//! argument that a control process accumulating a store becomes the one nobody
//! writes migrations for. Configuration was ruled to live here, as it did in
//! v1, so the store came with its migration history, and
//! `meridian-conductor migrate` applies it once per release. Starting verifies:
//! it waits for a schema the migration has not reached, and refuses one newer
//! than it understands.
//!
//! `conductor public-key` prints the public half of the deployment's key,
//! generating one if there is none. That moved here with the key: the process
//! that holds a private half is the process that can speak for its public one.
//!
//! `conductor settings-key` is the chart's Job making the key secret plugin
//! settings are sealed with, once (meridian_config::sealing). Only this
//! component mounts it.

use std::sync::{Arc, Mutex};

use meridian_conductor::Conductor;
use meridian_conductor_bin::{
    key_at, platform_from_env, report_forever, PlatformRegistries, PlatformUpstream,
    RegistryRelease,
};
use meridian_config::store::StoreError;
use meridian_config::PostgresStore;
use meridian_domain::v1::{EnrolWithCodeRequest, EnrolmentState};
use meridian_member::{
    bus_from_env, clock, now_ns, on_runtime, required, var, wait_for_store, Ready, Wait,
};

fn main() {
    meridian_member::answer_version();
    let telemetry = meridian_member::start_telemetry("meridian-conductor");

    if let Err(failed) = run() {
        tracing::error!("{failed}");
        telemetry.stop();
        std::process::exit(1);
    }
    telemetry.stop();
}

/// W7.2, the wizard's first question. In the config domain, which is where
/// everything the dashboard asks the conductor lives.
const ENROLMENT_STATE: &str = "platform.config.query.read-enrolment-state";
const ENROL_WITH_CODE: &str = "platform.config.command.enrol-with-code";

/// Where the chart mounts the settings key's Secret.
const SETTINGS_KEY: &str = "/run/meridian/settings-key";

fn run() -> Result<(), String> {
    // Every path this member needs, probed from inside its pod: what
    // `meridian status` and `doctor` read (step 3b).
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return meridian_member::probe::run(&meridian_member::probe::Paths {
            component: "conductor",
            domain: meridian_member::var("MERIDIAN_CONFIG_DATABASE_URL").map(|_| "config"),
            database: Some("MERIDIAN_CONFIG_DATABASE_URL"),
            record: Some("config"),
        });
    }
    let command = std::env::args().nth(1);

    // The upgrade preflight (H1; ruling 586): run from the release being
    // installed, as the chart's pre-upgrade hook, changing nothing. Its
    // report is one JSON object on stdout; blocked exits non-zero, which
    // stops the upgrade before anything changes.
    if command.as_deref() == Some("preflight") {
        use meridian_conductor_bin::preflight::{overall, report_json, run, Inputs, Verdict};
        let findings = run(&Inputs::from_env(meridian_member::now_ns()));
        for f in &findings {
            eprintln!("{:<11} {:<22} {}", f.verdict.word(), f.check, f.why);
        }
        println!("{}", report_json(meridian_member::VERSION, &findings));
        return match overall(&findings) {
            Verdict::Blocked => Err("the upgrade preflight is blocked: nothing was changed".into()),
            verdict => {
                tracing::info!(preflight = verdict.word(), "the upgrade preflight passed");
                Ok(())
            }
        };
    }

    // Before the key, because migrating needs a database and nothing else: a
    // migration job holds no key and should not need one.
    let scrub_url = var("MERIDIAN_CONFIG_DATABASE_URL").unwrap_or_default();
    // One scrub at once, from inside the pod (step 3b): what it found, as JSON.
    if command.as_deref() == Some("scrub") {
        let said = meridian_member::scrub::run_once(
            "config",
            || {
                let store =
                    PostgresStore::connect(&scrub_url, 1).map_err(|failed| failed.to_string())?;
                store.scrub().map_err(|failed| failed.to_string())
            },
            |scrubbed, member, started, finished| {
                PostgresStore::connect(&scrub_url, 1)
                    .and_then(|store| store.record_scrub(scrubbed, member, started, finished))
                    .map_err(|failed| failed.to_string())
            },
        )?;
        println!("{said}");
        return Ok(());
    }
    // The database's members compared, and a standby whose copy is bad
    // re-cloned (step 3b part 4): the chart's replica scrub Job, once.
    if command.as_deref() == Some("replicas") {
        let setup = meridian_conductor_bin::replicas::Setup::from_env()?;
        let said = meridian_conductor_bin::replicas::run(&setup)?;
        println!("{said}");
        return Ok(());
    }
    if command.as_deref() == Some("migrate") {
        // The changes the migration's own writes leave dated by the
        // deployment's clock, as a serving process's are (re-review R2).
        meridian_changes::set_clock(clock());
        let url = required("MERIDIAN_CONFIG_DATABASE_URL")?;
        // From before the ownership record: refused before anything is
        // applied to it.
        meridian_member::before_the_record::refused(
            "the configuration store's database",
            &url,
            meridian_member::before_the_record::Before::Version {
                history: "config_schema_migration",
                last: meridian_config::migrations::LAST_BEFORE_THE_RECORD,
                latest: meridian_config::migrations::latest(),
            },
        )?;
        meridian_member::migrate_once_it_answers(
            "the configuration store's database",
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
                version = meridian_config::migrations::latest(),
                "the configuration store's schema is applied"
            )
        })
        .map_err(|failed| {
            format!("the configuration store's schema could not be applied: {failed}")
        })?;
        grant_if_serving(&url)?;
        // Its seat in the ownership record, seeded last (M2 2.5): the
        // record's functions are this migration's, so it seeds before any
        // other store's migrate does.
        return meridian_member::record::seed_captured(&meridian_config::postgres::CHANGES, &url);
    }

    // The key secret settings are sealed with, made once by the chart's Job,
    // which holds nothing else: no database, no deployment key.
    if command.as_deref() == Some("settings-key") {
        let secret = required("MERIDIAN_SETTINGS_KEY_SECRET")?;
        let grant = meridian_first_run::cluster::Grant {
            binding: required("MERIDIAN_SETTINGS_KEY_BINDING")?,
            revision: required("MERIDIAN_SETTINGS_KEY_REVISION")?,
            former: required("MERIDIAN_SETTINGS_KEY_FORMER_BINDING")?,
        };
        let cluster = meridian_first_run::cluster::ApiServer::in_cluster(clock())
            .map_err(|failed| failed.0)?;
        let done = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|failed| failed.to_string())?
            .block_on(meridian_config::sealing::provision(
                &cluster, &secret, &grant,
            ))?;
        match done {
            meridian_config::sealing::Provisioned::Made => {
                tracing::info!("the settings key is made")
            }
            meridian_config::sealing::Provisioned::Kept => {
                tracing::info!("there is a settings key already; nothing was changed")
            }
        }
        return Ok(());
    }

    let key_path = var("MERIDIAN_KEY_PATH").unwrap_or_else(|| "/var/lib/meridian/key.pem".into());
    let key = key_at(&key_path)?;

    // And before the database, because printing the public half needs the key
    // and nothing else.
    if command.as_deref() == Some("public-key") {
        println!(
            "{}",
            key.public_key_pem().map_err(|failed| failed.to_string())?
        );
        return Ok(());
    }

    // The enrolment marker beside the key, as the key: one there and
    // unreadable stops the start naming it, so a rollout onto a user
    // that can't read what an earlier one wrote fails and is rolled back,
    // and a registered key is never enrolled again.
    meridian_conductor_bin::enrolled_marker(&key_path)?;

    // Not ready until it serves, whatever this pod said before.
    let ready = Ready::from_env();

    // No database is first run, not a misconfiguration: the wizard is where a
    // deployment's database is chosen, and the wizard cannot run without this
    // component, which enrols the deployment and relays its claim code. What
    // the conductor holds in the meantime is nothing anybody has authored
    // yet, so memory is the honest place for it.
    // The configuration store's change log, where it is in a database: its
    // URL and its store, for the log served and its tail (step 3a).
    let mut logged: Option<(String, Arc<PostgresStore>)> = None;
    // Its own database login and its sessions' bounds (section 10a).
    meridian_member::serve_database_as("conductor");
    let store: Arc<dyn meridian_config::Store> = match var("MERIDIAN_CONFIG_DATABASE_URL") {
        Some(url) => {
            // Verified, never applied, for the reason every store gives; and
            // waited for, because in an upgrade this starts beside the Job
            // that migrates for it. A schema a newer release made is refused.
            let store = wait_for_store(
                "the configuration store's database",
                &url,
                |url| PostgresStore::connect(url, 8).map_err(|failed| failed.to_string()),
                |store| {
                    store.verify().map_err(|failed| match failed {
                        StoreError::SchemaAhead(_) => Wait::Refused(failed.to_string()),
                        other => Wait::NotYet(other.to_string()),
                    })
                },
            )?;
            // The deployment every change is made in and its time; the
            // writer's epoch is adopted, or taken over, once this member may
            // write (step 3a; step 3b).
            meridian_changes::set_origin(&var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default());
            meridian_changes::set_clock(clock());
            let store = Arc::new(store);
            logged = Some((url, Arc::clone(&store)));
            // One snapshot shared per change (stage M; audit item 8).
            Arc::new(meridian_config::shared::Shared::new(
                store as Arc<dyn meridian_config::Store>,
            )) as Arc<dyn meridian_config::Store>
        }
        None => {
            tracing::info!(
                "no database is configured: the configuration store is in memory \
                 until first run applies one"
            );
            Arc::new(meridian_config::MemoryStore::default())
        }
    };

    // A standby conductor writes nothing and asks the platform nothing until
    // it holds the lease (decisions/011: a standby is not a second
    // conductor). With no lease, the one conductor writes at once.
    let member =
        meridian_member::member::Member::from_env("conductor", logged.as_ref().map(|_| "config"))?;

    let instance_id = var("MERIDIAN_INSTANCE_ID").unwrap_or_else(|| "conductor-1".into());
    let public_key_pem = key.public_key_pem().map_err(|failed| failed.to_string())?;
    let platform = platform_from_env(key)?;

    // The store is borrowed, never moved in, so it outlives the runtime
    // (meridian_member::on_runtime).
    meridian_member::serve_metrics();
    on_runtime(async {
        let bus = bus_from_env(&instance_id).await?;
        // Its requests' sender segment is its component's name (M5 4.1), on
        // a broker URL that names no user too.
        bus.send_as("conductor")?;
        // The owner map's read, answered by every member, one that stands by
        // too: from the record each time, and no Lease is needed to read it
        // (M5 5.1).
        meridian_config::owner_map::serve(&bus, Arc::clone(&store));
        // Its own requests' map, answered in this process; no request is
        // routed by it yet.
        let _owners = meridian_member::owner_map::follow("conductor", &bus);
        // Told to stop, heard from here on: while it stands by, while it
        // takes its seat at its start, and while it serves. Before, a
        // signal in either wait killed it where it stood (review-245-r6
        // F1). A standby, and a sole writer that has adopted nothing, hold
        // nothing and stop at once (ruled 2026-11-15).
        let mut told = meridian_member::stopping();
        let Some(holding) = member.wait_to_write_unless(&bus, &mut told).await? else {
            tracing::info!("stopping");
            return Ok(());
        };
        if let Some((_, postgres)) = logged.as_ref() {
            let adopted = tokio::task::block_in_place(|| {
                holding.epoch(
                    &told,
                    || {
                        postgres.stamped().map_err(|failed| {
                            format!("the configuration store's database: {failed}")
                        })
                    },
                    || {
                        postgres.adopt().map_err(|failed| {
                            format!("the configuration store could not adopt its epoch: {failed}")
                        })
                    },
                    || {
                        postgres.head_epoch().map(|_| ()).map_err(|failed| {
                            format!("the configuration store's database: {failed}")
                        })
                    },
                    (
                        |by| {
                            postgres.take_over(by).map_err(|failed| {
                                format!("the configuration store could not take over: {failed}")
                            })
                        },
                        || postgres.forget_taken(),
                    ),
                )
            })?;
            let Some(epoch) = adopted else {
                tracing::info!("stopping");
                return Ok(());
            };
            tracing::info!(epoch, "the configuration store writes under its epoch");
            // A group the release before defined or changed while the
            // upgrade ran, and nobody changed since, given its gap record
            // (decisions/031; review-core-3b B); tried again until it is
            // done (review-core-3c N7).
            let comparing = Arc::clone(postgres);
            meridian_member::background(meridian_member::blocking_until_it_succeeds(
                "the groups could not be compared with their records",
                move || {
                    comparing
                        .backfill_group_records(now_ns())
                        .map_err(|failed| failed.to_string())
                },
            ));
            let watched = Arc::clone(postgres);
            let writing = Arc::clone(postgres);
            // Before its lease is let go, however it stops (M5 5.5).
            let stopping = Arc::clone(postgres);
            holding.stops_by(true, move || stopping.stop_committing());
            holding.keep(
                move || writing.epoch(),
                move || watched.head_epoch().map_err(|failed| failed.to_string()),
            );
            // Its partitions in its report: its log's own and its control
            // partition (CI 44556229125: a writer named none).
            holding.report_partitions(|| {
                Ok(meridian_config::postgres::CHANGES
                    .partitions()
                    .map(String::from)
                    .to_vec())
            });
            // A new database timeline raises the epoch (contract v30, stage C).
            let following = Arc::clone(postgres);
            holding.follow_timeline(&bus, "config", move || {
                following
                    .follow_timeline()
                    .map_err(|failed| failed.to_string())
            });
            // The scrub, under the lease (step 3b, integrity at rest).
            let scrubbing = scrub_url.clone();
            meridian_member::scrub::forever("config", move || {
                meridian_member::scrub::run_once(
                    "config",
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
        // What the wizard named, written before anything is served; where
        // the store refuses, again until it is written (debug-245-r7).
        tokio::task::block_in_place(|| {
            meridian_conductor_bin::named::write_at_start(
                &store,
                meridian_conductor_bin::named::Named::from_env(),
            )
        });

        // W5.24, before anything asks the platform for anything: a fresh
        // deployment has generated a key nothing has registered, and an
        // enrolment code is what registers it. Never fatal. A deployment
        // whose code has expired or been spent keeps running and says so,
        // because the wizard is where somebody enters a new one and the
        // wizard is served by a component that has to be up.
        let enrolment = Arc::new(Mutex::new(
            enrol(&platform, &public_key_pem, &key_path).await,
        ));

        // The change log, served a page at a time and its tail published
        // after each commit (step 3a; topics.md, "Component topics").
        if let Some((url, postgres)) = logged.take() {
            meridian_changes::serve(&bus, "config", postgres);
            meridian_changes::captured::Tail::spawn(
                url,
                meridian_config::postgres::CHANGES,
                Arc::clone(&bus),
                "config",
            );
        }

        // W7.2. The wizard's first page, and everything it shows until a
        // claim code is redeemed. The conductor holds the key and is what
        // enrols, so it is what knows.
        serve_enrolment_state(&bus, Arc::clone(&enrolment));
        serve_enrol_with_code(
            &bus,
            Arc::clone(&enrolment),
            Arc::clone(&platform),
            public_key_pem.clone(),
            key_path.clone(),
        );

        // Where the deployment keeps archives, as the chart's pluginArchive
        // says (W7.1, W8.7, contract v16): none, a local path, or a bucket
        // per instance in a cloud's cold class, locking or not.
        let archive = meridian_config::ArchiveGrant::named(
            &var("MERIDIAN_ARCHIVE").unwrap_or_default(),
            &var("MERIDIAN_ARCHIVE_LOCKS").unwrap_or_default(),
        )?;

        // The licence list the conductor keeps (contract v24, W3.25), made
        // here so the config domain holds a declaration of the licensed
        // schemes to it (contract v25, W3.28); read below as before.
        let licence: meridian_conductor::reference::Licence = Arc::default();

        // INTERIM(v32): the owner map's tail (meridian_config::owner_map::spawn_tail) is not started: bundle 32.1 carries its scoped subject, and starting it is the first change after B2 and B3 land; an asker reads the map on a timer
        // The config domain: registered and subscribed before the loop
        // starts, so nothing the dashboard or a sidecar asks is missed.
        meridian_config::serve_with(
            Arc::clone(&bus),
            Arc::clone(&store),
            clock(),
            Arc::new(
                PlatformUpstream::new(Arc::clone(&platform)).with_licence(Arc::clone(&licence)),
            ),
            // Read when first needed and kept once found, so the Job
            // finishing after this starts needs no restart.
            Arc::new(meridian_config::SettingsKey::at(
                var("MERIDIAN_SETTINGS_KEY_DIR").unwrap_or_else(|| SETTINGS_KEY.into()),
            )),
            archive,
        );

        // W8: the plugin catalogue, and launching from it. Every launch
        // runs an image from the deployment's own registry as each node
        // reaches it, by digest (spec/the-local-plugin-registry).
        // From contract v25 (W8.15) it reaches the registry inside the
        // cluster too, where the chart names it, to release a retired
        // version's image.
        let local_registry: Option<Arc<dyn meridian_config::LocalRegistry>> =
            match var("MERIDIAN_REGISTRY_UPSTREAM").map(|base| RegistryRelease::new(&base)) {
                Some(Ok(release)) => Some(Arc::new(release)),
                Some(Err(failed)) => {
                    tracing::warn!(%failed, "the registry is not reached; retired images stay");
                    None
                }
                None => None,
            };
        // Contract v25 (W8.10 to W8.12, W5.19): the community and verified
        // registries, where the chart carries the platform's keys and the
        // deployment's own registry is reached: the catalogue pulled hourly,
        // installs verified against those keys, and the weekly plugin usage
        // report.
        let registries = registries_from_env(&platform, &store);
        if let Some(hold) = &registries {
            meridian_member::background(meridian_config::registries::usage::pull_hourly(
                Arc::clone(hold),
            ));
            meridian_member::background(
                Arc::new(meridian_config::registries::usage::UsageSender::new(
                    Arc::clone(hold),
                ))
                .start(Arc::clone(&bus)),
            );
        }
        meridian_config::serve_plugins_on(
            Arc::clone(&bus),
            Arc::clone(&store),
            clock(),
            var("MERIDIAN_REGISTRY_ADDRESS").unwrap_or_else(|| "localhost:5000".into()),
            archive,
            local_registry,
            registries,
            several_pods(),
        );

        // W3.3: a person's ask about a record, from the dashboard. Nothing
        // here reacts to a miss any more (contract v10, decisions/030).
        // W3.16 (contract v22): the settlement calendars and date rules the
        // deployment needs, pulled on a miss, with a currency or a venue,
        // and refreshed as the instrument store names what it holds.
        let calendars = meridian_conductor::CalendarAsker::new(
            Arc::clone(&bus),
            Arc::clone(&platform),
            clock(),
        );
        meridian_member::background(Arc::clone(&calendars).start());
        // Contract v24 (W3.24, W3.25, W3.27): the licence list, the template
        // catalogue and the replacement feed, pulled on start, daily and on
        // reconnecting, for the instrument store; the list is what every
        // ask sends by.
        meridian_member::background(
            Arc::new(meridian_conductor::reference::ReferencePuller::new(
                Arc::clone(&bus),
                Arc::clone(&platform),
                clock(),
                Arc::clone(&licence),
            ))
            .start(),
        );
        // W3.28 (contract v24): the weekly usage report, the store's counts,
        // unless the deployment admin turned it off.
        meridian_member::background(
            Arc::new(meridian_conductor::usage::UsageSender::new(
                Arc::clone(&bus),
                Arc::clone(&platform),
                clock(),
                Arc::new(UsageBook(Arc::clone(&store))),
            ))
            .start(),
        );
        Conductor::new(Arc::clone(&bus), Arc::clone(&platform), clock())
            .with_calendars(Arc::clone(&calendars))
            .with_licence(licence)
            .serve();

        // W3.15 (contract v18): a venue a plugin reported missing, asked of
        // the platform by its public codes and kept by the instrument store.
        meridian_member::background(
            meridian_conductor::VenueAsker::new(Arc::clone(&bus), Arc::clone(&platform), clock())
                .with_calendars(calendars)
                .start(),
        );

        // W5.19 outward, W5.20 inward: this component holds the key, so it
        // is the one that can tell the platform anything, and what it tells
        // it includes what the others have said about themselves.
        let reporting = Arc::clone(&platform);
        let collecting = Arc::clone(&bus);
        let schema = meridian_config::migrations::latest();
        // Every member's health, and this conductor's own, for the
        // dashboard's judge (W6.40; stage M).
        let started_at_ns = now_ns();
        let pods: meridian_member::PodRestarts = Default::default();
        if let Ok(api) = meridian_first_run::cluster::ApiServer::in_cluster(clock()) {
            meridian_member::background(meridian_member::pod_restarts_forever(
                api,
                Arc::clone(&pods),
            ));
        }
        let heard = meridian_member::members_heard(&bus);
        meridian_member::serve_component_health(
            &bus,
            Arc::clone(&heard),
            Arc::clone(&pods),
            move || meridian_member::member::member_report("conductor", schema, started_at_ns),
        );
        // What the deployment survives (W6.39; contract v30, stage D): the
        // Resilience page's read and the resilience profile, from the
        // members, the pods and Leases (its Role's reads), and each store's
        // control partition; the chart's values as the release states them
        // (MERIDIAN_RESILIENCE_VALUES), or what runs where the chart says
        // none.
        meridian_conductor_bin::resilience::serve(
            &bus,
            meridian_conductor_bin::resilience::Answering {
                heard,
                restarts: pods,
                own: Arc::new(move || {
                    meridian_member::member::member_report("conductor", schema, started_at_ns)
                }),
                cluster: meridian_first_run::cluster::ApiServer::in_cluster(clock())
                    .ok()
                    .map(Arc::new),
                values: meridian_conductor_bin::resilience::values_from_env(),
                history: Default::default(),
            },
        );
        meridian_member::background(async move {
            report_forever(reporting, collecting, "conductor", schema).await
        });

        tracing::info!(
            instance_id,
            platform = platform.address(),
            started_at_ns = now_ns(),
            "the conductor is connected"
        );
        if ready.serving_on_unless(&bus, &mut told).await {
            let _ = told.wait_for(|told| *told).await;
        }
        tracing::info!("stopping");
        holding.release().await;
        Ok(())
    })
}

/// The registries' hold, where the chart carries the platform's keys
/// (`MERIDIAN_PLATFORM_KEYS_DIR`, each `*.pem`) and the deployment's own
/// registry is reached (`MERIDIAN_REGISTRY_UPSTREAM`); none otherwise, said
/// once, and the registry rows answer that the deployment reaches none.
fn registries_from_env(
    platform: &Arc<meridian_conductor::Platform>,
    store: &Arc<dyn meridian_config::Store>,
) -> Option<Arc<meridian_config::registries::Hold>> {
    let (Some(dir), Some(upstream)) = (
        var("MERIDIAN_PLATFORM_KEYS_DIR"),
        var("MERIDIAN_REGISTRY_UPSTREAM"),
    ) else {
        tracing::info!("no platform keys or no registry: the community and verified registries are not reached");
        return None;
    };
    let keys = meridian_member::platform_keys_at(&dir)
        .and_then(|pems| meridian_config::registries::verify::PlatformKeys::from_pems(&pems));
    let keys = match keys {
        Ok(keys) if !keys.is_empty() => keys,
        Ok(_) => {
            tracing::warn!(
                dir,
                "the chart carries no platform key: the registries are not reached"
            );
            return None;
        }
        Err(failed) => {
            tracing::warn!(%failed, "the platform's keys did not read: the registries are not reached");
            return None;
        }
    };
    match PlatformRegistries::new(Arc::clone(platform), &upstream) {
        Ok(registries) => Some(Arc::new(
            meridian_config::registries::Hold::new(
                Arc::new(registries),
                keys,
                Arc::clone(store),
                clock(),
            )
            // The chart's `registries.taken` (ruling 616): the registries
            // this deployment takes, comma separated; unset, every one.
            .taking(
                var("MERIDIAN_REGISTRIES_TAKEN")
                    .map(|taken| taken.split(',').map(str::to_string).collect())
                    .unwrap_or_default(),
            ),
        )),
        Err(failed) => {
            tracing::warn!(%failed, "the registries are not reached");
            None
        }
    }
}

/// Answer what the wizard shows before anything is redeemed.
///
/// Shared rather than moved in, because enrolment is no longer only something
/// that happened at start: a code entered in the wizard changes this, and a
/// page that still showed the old answer would be telling somebody their
/// repair had failed.
fn serve_enrolment_state(bus: &Arc<meridian_bus::Bus>, state: Arc<Mutex<EnrolmentState>>) {
    use prost::Message;

    bus.serve(ENROLMENT_STATE, move |envelope| {
        if envelope.payload_type != "meridian.v1.ReadEnrolmentStateRequest" {
            return Err(format!(
                "{ENROLMENT_STATE} expects meridian.v1.ReadEnrolmentStateRequest, and this is {}",
                envelope.payload_type
            ));
        }
        let held = state.lock().expect("enrolment lock poisoned").clone();
        Ok((
            "meridian.v1.EnrolmentState".to_string(),
            held.encode_to_vec(),
        ))
    });
}

/// W7.2. Enrol with a code somebody entered in the wizard.
///
/// Requirement 9's other half: the wizard said "issue another code and give it
/// to this deployment" and had nowhere to put one, so the only way out of a
/// spent or mistyped code was a `helm upgrade`.
///
/// Unauthenticated, and it can be nothing else: a deployment with no key
/// cannot sign, so nothing it might present could be checked. The code is the
/// credential, which is what it was made to be.
fn serve_enrol_with_code(
    bus: &Arc<meridian_bus::Bus>,
    state: Arc<Mutex<EnrolmentState>>,
    platform: Arc<meridian_conductor::Platform>,
    public_key_pem: String,
    key_path: String,
) {
    use prost::Message;

    // Taken here rather than inside the handler: handlers run on a blocking
    // thread, where there is no runtime to find.
    let runtime = tokio::runtime::Handle::current();

    bus.serve(ENROL_WITH_CODE, move |envelope| {
        if envelope.payload_type != "meridian.v1.EnrolWithCodeRequest" {
            return Err(format!(
                "{ENROL_WITH_CODE} expects meridian.v1.EnrolWithCodeRequest, and this is {}",
                envelope.payload_type
            ));
        }
        let request = EnrolWithCodeRequest::decode(&envelope.payload[..])
            .map_err(|failed| format!("that is not an EnrolWithCodeRequest: {failed}"))?;

        let code = request.code.trim().to_string();
        if code.is_empty() {
            let mut held = state.lock().expect("enrolment lock poisoned").clone();
            held.refusal_reason = "no code was entered".into();
            return Ok((
                "meridian.v1.EnrolmentState".to_string(),
                held.encode_to_vec(),
            ));
        }

        let answered = runtime.block_on(enrol_with_code(
            &platform,
            &public_key_pem,
            &key_path,
            &code,
        ));
        *state.lock().expect("enrolment lock poisoned") = answered.clone();
        Ok((
            "meridian.v1.EnrolmentState".to_string(),
            answered.encode_to_vec(),
        ))
    });
}

/// Register the deployment's own key, once, with a code the install carried.
///
/// The marker beside the key is what makes it once: it is written where the
/// key lives, so a deployment that keeps its key keeps the knowledge that the
/// key is registered, and one that lost its volume enrols again with a new
/// code exactly as a new deployment would.
async fn enrol(
    platform: &Arc<meridian_conductor::Platform>,
    public_key_pem: &str,
    key_path: &str,
) -> EnrolmentState {
    let held = |enrolled, fingerprint: String, refusal_reason: String| {
        enrolment_state(public_key_pem, enrolled, fingerprint, refusal_reason)
    };

    match meridian_conductor_bin::enrolled_marker(key_path) {
        Ok(Some(fingerprint)) => return held(true, fingerprint, String::new()),
        Ok(None) => {}
        Err(unreadable) => return held(false, String::new(), unreadable),
    }

    let Some(code) = var("MERIDIAN_ENROLMENT_CODE") else {
        return held(false, String::new(), "no enrolment code".into());
    };

    enrol_with_code(platform, public_key_pem, key_path, &code).await
}

/// What the wizard is shown, built in one place so a retry and a start cannot
/// describe the same deployment differently.
fn enrolment_state(
    public_key_pem: &str,
    enrolled: bool,
    fingerprint: String,
    refusal_reason: String,
) -> EnrolmentState {
    EnrolmentState {
        deployment_id: var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default(),
        enrolled,
        fingerprint,
        refusal_reason,
        public_key_pem: public_key_pem.to_string(),
    }
}

/// W7.2. Enrol with a code, from the install or from the wizard.
///
/// Requirement 9: a code that expired or was already spent leaves a deployment
/// running and unenrolled, and a new one entered in the wizard fixes it with
/// nothing reinstalled. Both routes arrive here, so the marker is written and
/// the refusal is worded once.
async fn enrol_with_code(
    platform: &Arc<meridian_conductor::Platform>,
    public_key_pem: &str,
    key_path: &str,
    code: &str,
) -> EnrolmentState {
    let state = |enrolled, fingerprint: String, refusal_reason: String| {
        enrolment_state(public_key_pem, enrolled, fingerprint, refusal_reason)
    };
    let marker = std::path::Path::new(key_path).with_extension("enrolled");

    // A deployment that already holds a registered key does not enrol again,
    // and the platform refuses it anyway. Saying so here is the difference
    // between an answer and a round trip that ends in "already used". A
    // marker there and unreadable is not "none": no code is spent on it.
    match meridian_conductor_bin::enrolled_marker(key_path) {
        Ok(Some(fingerprint)) => return state(true, fingerprint, String::new()),
        Ok(None) => {}
        Err(unreadable) => return state(false, String::new(), unreadable),
    }

    match platform.enrol_key(code, public_key_pem, now_ns()).await {
        Ok(enrolled) => {
            // The fingerprint, so an administrator comparing it with the
            // platform's own page can see that this deployment's key is the
            // one registered, and not somebody else's spent from the same
            // code.
            tracing::info!(
                key_id = enrolled.key_id,
                fingerprint = enrolled.fingerprint,
                "this deployment enrolled its key"
            );
            // Whole and synced, as the key beside it is: a marker lost or
            // emptied by a power loss is an enrolled deployment that reads as
            // not enrolled, or as enrolled under no fingerprint.
            if let Err(failed) = meridian_conductor_bin::durable::write_whole(
                &marker,
                enrolled.fingerprint.as_bytes(),
            ) {
                tracing::warn!(
                    %failed,
                    "the key is enrolled and the marker could not be written; \
                     the next start will try to enrol again and be refused"
                );
            }
            state(true, enrolled.fingerprint, String::new())
        }
        Err(failed) => {
            tracing::error!(
                %failed,
                "this deployment could not enrol its key. Issue another enrolment \
                 code on the platform and give it to the deployment"
            );
            state(false, String::new(), failed.to_string())
        }
    }
}

/// The conductor's own store, where the usage report's setting and the
/// reports sent are kept (W3.28).
struct UsageBook(Arc<dyn meridian_config::Store>);

impl meridian_conductor::usage::UsageBook for UsageBook {
    fn reports_usage(&self) -> Result<bool, String> {
        self.0.reports_usage().map_err(|failed| failed.to_string())
    }
    fn sent(&self, limit: usize) -> Result<Vec<meridian_domain::v1::SentUsageReport>, String> {
        self.0
            .usage_reports(limit)
            .map_err(|failed| failed.to_string())
    }
    fn record(&self, sent: &meridian_domain::v1::SentUsageReport) -> Result<(), String> {
        self.0
            .record_usage_report(sent)
            .map_err(|failed| failed.to_string())
    }
    fn licensed_schemes(&self) -> Result<Vec<String>, String> {
        self.0
            .licensed_schemes()
            .map_err(|failed| failed.to_string())
    }
}

/// Grant to the serving role, when this deployment has one.
///
/// A deployment configured by its wizard holds two logins; one an
/// administrator supplied by hand may hold a single connection, and then this
/// does nothing.
fn grant_if_serving(migrating_url: &str) -> Result<(), String> {
    match var("MERIDIAN_SERVING_DATABASE_URL") {
        // Cut off by the database restarting beside the Job, both are made
        // again once it answers (meridian_member::grant_once_it_answers).
        Some(serving) => meridian_member::grant_once_it_answers(
            "the configuration store's database",
            migrating_url,
            || {
                // On the database this chart brings, each component's own
                // login made or kept by its superuser (section 10a): a
                // deployment installed before them gains them at its next
                // upgrade. Before the grant, whose narrowing grants the
                // seat holders' logins the ownership record's functions
                // (review-b1-pr2-4a F4).
                meridian_member::component_logins_on_brought(&serving)?;
                meridian_member::grant_serving(migrating_url, &serving)
            },
        ),
        None => Ok(()),
    }
}

/// What an instance of several pods may run under (step 3d), as the
/// chart's values state it -- unsaid where the chart handed none: a lease
/// right to run under, and for a plugin keeping storage, a ReadWriteMany
/// class to share it on, or one node (checkpoint 5, item 30), counted at
/// the launch from the nodes the release's pods run on, as the resilience
/// profile counts them.
fn several_pods() -> meridian_config::Several {
    let Some(values) = meridian_conductor_bin::resilience::values_from_env().filter(|v| v.stated)
    else {
        return meridian_config::Several::default();
    };
    let nodes: Arc<dyn Fn() -> Result<usize, String> + Send + Sync> = Arc::new(|| {
        let api = meridian_first_run::cluster::ApiServer::in_cluster(clock())
            .map_err(|failed| failed.0)?;
        let list = tokio::runtime::Handle::current()
            .block_on(api.pods())
            .map_err(|failed| failed.0)?;
        Ok(meridian_conductor_bin::resilience::pods_of(&list)
            .into_iter()
            .filter(|pod| !pod.node.is_empty())
            .map(|pod| pod.node)
            .collect::<std::collections::BTreeSet<_>>()
            .len())
    });
    meridian_config::Several {
        lease_right: Some(values.lease_right()),
        storage: Some((values.plugin_storage, values.shared_storage_class.clone())),
        nodes: Some(nodes),
    }
}
