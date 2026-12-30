//! The dashboard, as its own process: the one address a firm's staff use.
//!
//! Signs people in through the firm's directory and serves what they may
//! reach. It holds no deployment key: it reads the access records from the
//! conductor's configuration store over the bus, as the instance its launch
//! configuration names, with the `admin` role's grants. A browser's session
//! lives in memory, so a restart signs every browser out; a client's
//! delegation is kept in the dashboard's own tables, and so are the accounts
//! of a deployment that holds its own (decisions/018).
//!
//! `meridian-dashboard migrate` applies those tables, once per release.
//!
//! Refuses to serve until it has read the records once, and again whenever it
//! has not read them for 10 minutes (decisions/015).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use meridian_dashboard_bin::accounts::{Accounts as _, InPostgres};
use meridian_dashboard_bin::custody::Custody;
use meridian_dashboard_bin::database::{Database, Unverified};
use meridian_dashboard_bin::delegation::{self, DelegationStore, Delegations};
use meridian_dashboard_bin::directory::Directory;
use meridian_dashboard_bin::oidc::{Oidc, OidcConfig};
use meridian_dashboard_bin::plugins::Plugins;
use meridian_dashboard_bin::signing::Signer;
use meridian_dashboard_bin::{
    refresh, refresh_forever, router, App, RecordsCache, Sessions, WizardSession,
};
use meridian_member::{
    bus_from_env, clock, now_ns, on_runtime, required, shutdown, var, wait_for_store, wait_until,
    Wait,
};

/// Where the chart mounts the dashboard's signing key.
const SIGNING_KEY: &str = "/etc/meridian/dashboard-signing";

fn main() {
    meridian_member::answer_version();
    let telemetry = meridian_member::start_telemetry("meridian-dashboard");

    if let Err(failed) = run() {
        tracing::error!("{failed}");
        telemetry.stop();
        std::process::exit(1);
    }
    telemetry.stop();
}

fn run() -> Result<(), String> {
    // The dashboard's tables, once per release, as the migrating role: the
    // migrate Job's container, beside every other store's. Made in every
    // deployment whichever way it signs people in: delegations are kept on
    // every branch, and the Job cannot know which the wizard chose.
    if std::env::args().nth(1).as_deref() == Some("migrate") {
        let url = required("MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL")?;
        meridian_member::migrate_once_it_answers(
            "the dashboard's database",
            &url,
            |url| Database::connect(url, 1),
            |database, lock_waits| database.migrate_within(&*clock(), lock_waits),
        )
        .map_err(|failed| format!("the dashboard's schema could not be applied: {failed}"))?;
        tracing::info!("the dashboard's schema is applied");
        // The table belongs to the role that just made it.
        return match var("MERIDIAN_SERVING_DATABASE_URL") {
            Some(serving) => {
                meridian_member::grant_once_it_answers("the dashboard's database", &url, || {
                    meridian_member::grant_serving(&url, &serving)
                })
            }
            None => Ok(()),
        };
    }

    // The dashboard's signing key, made once by the chart's Job: the public
    // half into the ConfigMap every sidecar mounts, the private half into the
    // Secret only the dashboard mounts, and the Job's rights given up
    // (meridian_dashboard_bin::signing).
    if std::env::args().nth(1).as_deref() == Some("signing-key") {
        let secret = required("MERIDIAN_DASHBOARD_SIGNING_SECRET")?;
        let config_map = required("MERIDIAN_DASHBOARD_KEYS_CONFIG_MAP")?;
        let grant = meridian_first_run::cluster::Grant {
            binding: required("MERIDIAN_DASHBOARD_KEY_BINDING")?,
            revision: required("MERIDIAN_DASHBOARD_KEY_REVISION")?,
            former: required("MERIDIAN_DASHBOARD_KEY_FORMER_BINDING")?,
        };
        let cluster = meridian_first_run::cluster::ApiServer::in_cluster(clock())
            .map_err(|failed| failed.0)?;
        let done = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|failed| failed.to_string())?
            .block_on(meridian_dashboard_bin::signing::provision(
                &cluster,
                &secret,
                &config_map,
                &grant,
                now_ns(),
            ))?;
        match done {
            meridian_dashboard_bin::signing::Provisioned::Made(key_id) => {
                tracing::info!(key_id, "the dashboard's signing key is made")
            }
            meridian_dashboard_bin::signing::Provisioned::Kept => {
                tracing::info!("the dashboard already has a signing key; nothing was changed")
            }
        }
        return Ok(());
    }

    // Installed for development (spec/live-plugin-development, ruling 2):
    // every page says so from the first.
    let development = var("MERIDIAN_DEVELOPMENT").as_deref() == Some("true");
    if development {
        meridian_dashboard_bin::html::mark_development();
        tracing::info!("a development deployment: every page says so");
    }
    // Every session counted by one set of bounds, built here (decisions/015):
    // the default ones, or in a development deployment that asks, sessions
    // until sign-out. Asked outside development, the start is refused: the
    // chart refuses to render it, and this is the backstop.
    let bounds = meridian_dashboard_bin::session_bounds_at_start(var)?;
    if bounds != meridian_dashboard_bin::session::SessionBounds::DEFAULT {
        meridian_dashboard_bin::html::mark_sessions_until_sign_out();
        tracing::info!("sessions here last until sign-out, for up to 400 days");
    }

    let instance_id = var("MERIDIAN_INSTANCE_ID").unwrap_or_else(|| "dashboard-1".into());
    let listen: SocketAddr = var("MERIDIAN_DASHBOARD_LISTEN")
        .unwrap_or_else(|| "0.0.0.0:8080".into())
        .parse()
        .map_err(|failed| format!("MERIDIAN_DASHBOARD_LISTEN is not an address: {failed}"))?;

    // Where people reach this dashboard, which is where the directory sends
    // them back to. HTTPS everywhere but a developer's machine, and cookies
    // are marked Secure whenever it is.
    // Empty on a deployment nobody has configured yet: the wizard is what
    // asks for it. A directory is what needs it, and the dashboard refuses to
    // serve one without it rather than sending people back to a guess.
    let public_url = var("MERIDIAN_DASHBOARD_URL").unwrap_or_default();
    let secure_cookies = public_url.starts_with("https://");
    // Both, because the chart may know the provider's issuer from the
    // moment it renders and the client exists only once setup has made one.
    // An issuer with no client is a deployment part-way through first run, and
    // it signs nobody in.
    if !public_url.is_empty() && !secure_cookies {
        tracing::warn!(
            %public_url,
            "this dashboard is reached over http, so its session cookies are not marked Secure"
        );
    }
    if public_url.is_empty() && var("MERIDIAN_OIDC_ISSUER").is_some() {
        return Err(
            "MERIDIAN_DASHBOARD_URL is not set, and a directory needs it: \
                    it is where people are sent back to after signing in"
                .into(),
        );
    }
    // Plugins' pages, each on a host of its own below this dashboard's
    // (decisions/021), so both its address and where each instance's sidecar
    // listens are needed; the second names `{instance}`. Without either, the
    // dashboard serves no plugin pages and says so when one is opened.
    let plugins = match (public_url.is_empty(), var("MERIDIAN_PLUGIN_FRONT_DOOR")) {
        (false, Some(front_door)) => {
            match meridian_dashboard_bin::plugins::pages_possible(&public_url) {
                // Said and carried on: everything else a dashboard does works at
                // an IP address, and refusing to start would take it all away.
                Err(reason) => {
                    tracing::warn!("no plugin pages: {reason}");
                    None
                }
                Ok(()) => {
                    let key = var("MERIDIAN_DASHBOARD_SIGNING_KEY_DIR")
                        .unwrap_or_else(|| SIGNING_KEY.into());
                    let plugins = Plugins::new(&public_url, &front_door, Signer::at(key))?;
                    if !plugins.frames() {
                        tracing::warn!(
                            %public_url,
                            "this dashboard's host has no domain, so a browser keeps no framed \
                             plugin page's session: plugins open in a window of their own. A name \
                             like meridian.localhost frames them"
                        );
                    }
                    Some(plugins)
                }
            }
        }
        _ => {
            tracing::info!(
                "no plugin pages: they need MERIDIAN_DASHBOARD_URL and MERIDIAN_PLUGIN_FRONT_DOOR"
            );
            None
        }
    };
    // The plugin UI kit, which the image carries (spec/plugin-pages-share-
    // one-kit.md, Q2): served on every plugin host and on this one, whose
    // own pages take their tokens from it. A build outside the image has
    // none, and says so; its pages are unstyled, and nothing else changes.
    let kit = match meridian_dashboard_bin::kit::Kit::at(
        var("MERIDIAN_UI_DIR").unwrap_or_else(|| meridian_dashboard_bin::kit::IN_IMAGE.into()),
    ) {
        Ok(kit) => {
            tracing::info!(version = kit.version(), "serving the plugin UI kit");
            meridian_dashboard_bin::html::use_kit(kit.base());
            Some(Arc::new(kit))
        }
        Err(reason) => {
            tracing::warn!("no plugin UI kit to serve: {reason}");
            None
        }
    };
    // The deployment's own registry, which a plugin's image is pushed to
    // through this dashboard (W8.1).
    let registry = match var("MERIDIAN_REGISTRY_UPSTREAM") {
        Some(base) => Some(Arc::new(meridian_dashboard_bin::catalogue::Registry::new(
            base,
        )?)),
        None => None,
    };
    let provider = var("MERIDIAN_OIDC_ISSUER")
        .zip(var("MERIDIAN_OIDC_CLIENT_ID"))
        .map(|(issuer, client_id)| OidcConfig {
            issuer,
            client_id,
            client_secret: var("MERIDIAN_OIDC_CLIENT_SECRET"),
            redirect_url: format!("{}/callback", public_url.trim_end_matches('/')),
            groups_claim: var("MERIDIAN_OIDC_GROUPS_CLAIM").unwrap_or_else(|| "groups".into()),
            // Comma-separated. Some providers name a project or resource here.
            trusted_audiences: var("MERIDIAN_OIDC_TRUSTED_AUDIENCES")
                .map(|list| {
                    list.split(',')
                        .map(str::trim)
                        .filter(|a| !a.is_empty())
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default(),
        });

    // The other route (decisions/018). At most one of these is configured:
    // two ways in would mean a person's groups depending on which they used.
    let directory = var("MERIDIAN_LDAP_SERVERS").map(|servers| Directory {
        servers: servers
            .split(',')
            .map(str::trim)
            .filter(|server| !server.is_empty())
            .map(String::from)
            .collect(),
        start_tls: var("MERIDIAN_LDAP_START_TLS").as_deref() == Some("true"),
        base_dn: var("MERIDIAN_LDAP_BASE_DN").unwrap_or_default(),
        bind_dn: var("MERIDIAN_LDAP_BIND_DN").unwrap_or_default(),
        bind_password: var("MERIDIAN_LDAP_BIND_PASSWORD").unwrap_or_default(),
        // `{}` is the name somebody typed, escaped before it is put here.
        user_filter: var("MERIDIAN_LDAP_USER_FILTER").unwrap_or_else(|| "(uid={})".into()),
        group_attribute: var("MERIDIAN_LDAP_GROUP_ATTRIBUTE").unwrap_or_else(|| "memberOf".into()),
    });
    // The third branch: accounts this deployment holds itself, in tables of
    // its own in the database it already has. Chosen by first run saying so,
    // not by a database being reachable: every deployment has one, and a
    // chart hands its address to the dashboard whichever way it signs people
    // in. Deciding by the address put every deployment on this branch, and
    // deciding by its absence -- which is what this did -- left a cluster
    // with an account in a Secret and no dashboard that would read it.
    let accounts_url = match var("MERIDIAN_LOCAL_ACCOUNTS").as_deref() {
        None => None,
        Some("on") => Some(
            required("MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL").map_err(|_| {
                "this deployment holds its own accounts, and no database was given for them: \
             MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL is not set"
                    .to_string()
            })?,
        ),
        Some(other) => {
            return Err(format!(
                "MERIDIAN_LOCAL_ACCOUNTS is {other:?}, and the only value it takes is \"on\""
            ))
        }
    };

    if [
        provider.is_some(),
        directory.is_some(),
        accounts_url.is_some(),
    ]
    .iter()
    .filter(|set| **set)
    .count()
        > 1
    {
        return Err(
            "this dashboard signs people in one way, and more than one is \
                    configured: whose groups a person arrived with would depend on \
                    which they used"
                .into(),
        );
    }
    if directory.is_some() && provider.is_some() {
        return Err(
            "both MERIDIAN_OIDC_ISSUER and MERIDIAN_LDAP_SERVERS are set, and this \
                    dashboard signs people in one way: whose groups a person arrived with \
                    would depend on which they used"
                .into(),
        );
    }

    // Before the runtime starts, because this is the blocking Postgres
    // client and it makes a runtime of its own: used or dropped inside one it
    // panics, and dropping the pool's other connections while unwinding
    // aborts (meridian_member::on_runtime).
    //
    // Connected and verified here rather than at App construction, so a
    // database that is not there yet is waited for, saying so, rather than
    // failing at the first sign-in. The chart's startup probe gives the
    // dashboard as long as that takes before its liveness counts.
    //
    // Wherever somebody can sign in: delegations are kept there on every
    // branch (W6.17), and accounts on the branch that holds them. Not
    // during first run, which signs nobody in and may be the very thing
    // making the database.
    let signs_people_in = provider.is_some() || directory.is_some() || accounts_url.is_some();
    // Its own database login and its sessions' bounds (section 10a).
    meridian_member::serve_database_as("dashboard");
    let database = match var("MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL") {
        Some(url) if signs_people_in => Some(wait_for_store(
            "the dashboard's database",
            &url,
            |url| {
                Database::connect(url, 4)
                    .map_err(|failed| format!("the dashboard's database: {failed}"))
            },
            |database| {
                database.verify().map_err(|unverified| match unverified {
                    Unverified::NotYet(said) => Wait::NotYet(said),
                    Unverified::Ahead(said) => Wait::Refused(said),
                })
            },
        )?),
        _ => None,
    };
    // Delegations beside them, in the same tables' database, so a client's
    // delegation outlives a restart (decisions/029); in memory without one.
    let delegation_store: Arc<dyn DelegationStore> = match &database {
        Some(database) => Arc::new(delegation::InPostgres::on(database.clone())),
        None => Arc::new(delegation::InMemory::default()),
    };
    // Browsers' sessions beside them (ruling 811), so a restart or an
    // upgrade signs nobody out, the time it was away not counted as anyone's
    // idleness (ruling 854); in memory without one. Their latest use is read
    // before anything serves, waited for as the database is: a start that
    // could not read it would count no time away, and end everyone not
    // back yet as idle (decisions-log 2026-12-11).
    let sessions = match &database {
        Some(database) => {
            let store: Arc<dyn meridian_dashboard_bin::session::SessionStore> = Arc::new(
                meridian_dashboard_bin::session::InPostgres::on(database.clone()),
            );
            wait_until("the sessions' latest use", || {
                Sessions::keeping_by(Arc::clone(&store), now_ns(), bounds)
                    .map_err(|unavailable| Wait::NotYet(unavailable.to_string()))
            })?
        }
        None => Sessions::default().bounded_by(bounds),
    };
    // What is in flight between two requests -- a directory sign-in, a
    // plugin page's one-time code, an agent's authorisation -- beside them
    // (step 3b), so any copy of the dashboard answers a step another began;
    // in memory without one.
    let in_flight: Arc<dyn meridian_dashboard_bin::in_flight::InFlightStore> = match &database {
        Some(database) => Arc::new(meridian_dashboard_bin::in_flight::InPostgres::on(
            database.clone(),
        )),
        None => Arc::new(meridian_dashboard_bin::in_flight::InMemory::default()),
    };
    // Plugin pages' sessions beside them (ruling 855), each ending with the
    // session it came from, so a page left open works on after a restart.
    let plugins = plugins.map(|plugins| {
        let plugins = plugins.in_flight(Arc::clone(&in_flight));
        Arc::new(match &database {
            Some(database) => plugins.keeping_in(database.clone()),
            None => plugins,
        })
    });
    // Tickets beside them (contract v13), so a ticket, its notes and a
    // person's notices outlive a restart; in memory without one.
    let ticket_store: Arc<dyn meridian_dashboard_bin::tickets::TicketStore> = match &database {
        Some(database) => Arc::new(meridian_dashboard_bin::tickets::InPostgres::on(
            database.clone(),
        )),
        None => Arc::new(meridian_dashboard_bin::tickets::InMemory::default()),
    };
    // Prepared changes, the admins' levels and each person's own settings
    // beside them (contract v20); in memory without one.
    let prepared_store: Arc<dyn meridian_dashboard_bin::prepared::store::PreparedStore> =
        match &database {
            Some(database) => Arc::new(meridian_dashboard_bin::prepared::store::InPostgres::on(
                database.clone(),
            )),
            None => Arc::new(meridian_dashboard_bin::prepared::store::InMemory::default()),
        };
    // Service accounts and each role's "runs as" beside them (contract
    // v21); in memory without one.
    // A latency or backlog episode's notices beside them (contract v28;
    // W4.16, ruling 427); in memory without one.
    if let Some(database) = &database {
        meridian_dashboard_bin::latency::notices::keep_in(Arc::new(
            meridian_dashboard_bin::latency::notices::InPostgres::on(database.clone()),
        ));
        // The professional test's answers and who could use each dataset
        // each month (contract v28; W10.1, W10.13); in memory without one.
        meridian_dashboard_bin::data_use::keep_in(Arc::new(
            meridian_dashboard_bin::data_use::store::InPostgres::on(database.clone()),
        ));
    }
    let service_account_store: Arc<
        dyn meridian_dashboard_bin::service_accounts::store::ServiceAccountStore,
    > = match &database {
        Some(database) => Arc::new(
            meridian_dashboard_bin::service_accounts::store::InPostgres::on(database.clone()),
        ),
        None => Arc::new(meridian_dashboard_bin::service_accounts::store::InMemory::default()),
    };
    let accounts = match (&accounts_url, &database) {
        (Some(_), Some(database)) => {
            let store = InPostgres::on(database.clone());
            // The first administrator, as first run left it: a name
            // and a hash in a Secret. Made here at start rather than
            // written by the Job, because the Job may not reach
            // another component's store and this is the dashboard's.
            //
            // Only when absent. A restart must not put back an
            // account somebody deleted, nor undo a password they
            // changed.
            if let (Some(name), Some(hash)) = (
                var("MERIDIAN_LOCAL_ACCOUNT_NAME"),
                var("MERIDIAN_LOCAL_ACCOUNT_PASSWORD_HASH"),
            ) {
                let existing = store
                    .by_name(&name)
                    .map_err(|failed| format!("the dashboard's database: {failed}"))?;
                if existing.is_none() {
                    store
                        .put(&meridian_dashboard_bin::accounts::LocalAccount {
                            name: name.clone(),
                            display_name: var("MERIDIAN_LOCAL_ACCOUNT_DISPLAY_NAME")
                                .unwrap_or_else(|| name.clone()),
                            password_hash: hash,
                            groups: Vec::new(),
                            created_at_ns: now_ns(),
                            ..Default::default()
                        })
                        .map_err(|failed| format!("the first administrator's account: {failed}"))?;
                    tracing::info!(name, "made the first administrator's account");
                }
            }
            Some(Arc::new(store) as Arc<dyn meridian_dashboard_bin::accounts::Accounts>)
        }
        // Refused above: the branch needs the address, and has it.
        (Some(_), None) => unreachable!("accounts are on and no database was connected"),
        (None, _) => None,
    };

    // The stores are borrowed, never moved in, so they outlive the runtime
    // (meridian_member::on_runtime).
    meridian_member::serve_metrics();
    on_runtime(async {
        let bus = bus_from_env(&instance_id).await?;
        // Each request is asked of its item's owner, by the map the
        // conductor answers; of `any` until it has answered once (M5 5.1).
        let owners = meridian_member::owner_map::follow("dashboard", &bus);
        meridian_member::owner_map::route(&bus, Some(owners))?;
        let records = Arc::new(RecordsCache::default());
        let sessions = Arc::new(sessions);
        let delegations = Arc::new(
            Delegations::keeping(delegation_store.clone()).in_flight(Arc::clone(&in_flight)),
        );
        let tickets = Arc::new(meridian_dashboard_bin::tickets::Tickets::keeping(
            ticket_store.clone(),
        ));
        let prepared = Arc::new(meridian_dashboard_bin::prepared::Prepared::keeping(
            prepared_store.clone(),
        ));
        let service_accounts = Arc::new(
            meridian_dashboard_bin::service_accounts::ServiceAccounts::keeping(
                service_account_store.clone(),
            ),
        );
        let clock = clock();

        // Once before listening, so the first request finds records when
        // the conductor is up. When it is not, the dashboard still
        // listens, and says why it refuses rather than failing to start.
        if let Err(failed) = refresh(&bus, &records, clock.as_ref()).await {
            tracing::warn!("the access records could not be read yet: {failed}");
        }
        meridian_member::background(refresh_forever(
            Arc::clone(&bus),
            Arc::clone(&records),
            clock.clone(),
        ));
        // A delegation's rows recorded before access per role, rewritten once
        // to name each plugin's role, after the first records read (W6.17).
        meridian_member::background(
            meridian_dashboard_bin::delegation::rewrite_once_records_are_read(
                Arc::clone(&delegations),
                Arc::clone(&records),
                clock.clone(),
            ),
        );
        // The delegations the release before removed with no record, given
        // theirs: at start and every REMOVALS_OWED_EVERY after, while its
        // last replicas may still be removing them (review-core-3c N4,
        // review-core-3d F1).
        let owing = Arc::clone(&delegations);
        let owing_clock = clock.clone();
        meridian_member::background(meridian_member::again_every(
            "the release before's removals could not be given their records",
            meridian_dashboard_bin::delegation::REMOVALS_OWED_EVERY,
            move || {
                let owing = Arc::clone(&owing);
                let clock = owing_clock.clone();
                async move {
                    meridian_dashboard_bin::delegation::removals_owed(&owing, clock.as_ref()).await
                }
            },
        ));

        // What custody connectors say about their accounts and connections,
        // heard from now on (W2.1, W2.8, W4.8). Subscribed before anything
        // else is started, since what is said before then is not heard.
        let custody = Arc::new(Custody::default());
        meridian_dashboard_bin::custody::listen(&bus, Arc::clone(&custody));
        // And what each plugin's sidecar says of it (W4.8, W6.10).
        let health = Arc::new(meridian_dashboard_bin::health::Health::since(now_ns()));
        meridian_dashboard_bin::health::listen(&bus, Arc::clone(&health));

        let sweeping = Arc::clone(&sessions);
        let sweeping_delegations = Arc::clone(&delegations);
        let sweeping_tickets = Arc::clone(&tickets);
        let sweeping_plugins = plugins.clone();
        meridian_member::background(async move {
            let mut every = tokio::time::interval(Duration::from_secs(60));
            loop {
                every.tick().await;
                sweeping.sweep(now_ns());
                if let Err(unavailable) = sweeping_delegations.sweep(now_ns()).await {
                    tracing::warn!(%unavailable, "delegations were not swept");
                }
                // Notices past 90 days, with the call record (W6.24).
                if let Err(unavailable) = sweeping_tickets.sweep(now_ns()).await {
                    tracing::warn!(%unavailable, "notices were not swept");
                }
                if let Some(plugins) = &sweeping_plugins {
                    plugins
                        .sweep(&sweeping, &sweeping_delegations, now_ns())
                        .await;
                }
            }
        });

        let oidc = match &provider {
            Some(config) => {
                let oidc = Arc::new(discover(config).await?.in_flight(Arc::clone(&in_flight)));
                // The directory's keys, read again every 15 minutes, so a
                // rotation is picked up without a restart. A sign-in that
                // meets a key it does not know also reads them at once.
                let refreshing = Arc::clone(&oidc);
                meridian_member::background(async move {
                    let mut every = tokio::time::interval(Duration::from_secs(15 * 60));
                    every.tick().await;
                    loop {
                        every.tick().await;
                        if let Err(failed) = refreshing.refresh().await {
                            tracing::warn!(
                                "the directory's keys could not be read again: {failed}"
                            );
                        }
                    }
                });
                Some(oidc)
            }
            None => None,
        };

        // First run is the absence of a directory rather than a flag, so
        // ending it is the configuration landing and nothing anybody can
        // switch back from inside the dashboard (requirement 18).
        let first_run = oidc.is_none() && directory.is_none() && accounts.is_none();
        if first_run {
            // Not an error, and the ordinary state of a deployment nobody
            // has set up yet: no way in means the wizard, which is where
            // one is configured (W7). Said only here, where it is true --
            // it used to be said whenever there was no provider, which a
            // deployment holding its own accounts read as being in first
            // run while it was not.
            tracing::info!(
                "no way to sign in is configured: this deployment serves its first-run wizard"
            );
        }

        // Whether an instance of several pods has a lease right to run
        // under (step 3d): the Launch sheet and the launch tool offer
        // shards and a standby pod only where it has.
        meridian_dashboard_bin::registry::set_lease_right(
            meridian_member::resilience::values_from_env()
                .filter(|values| values.stated)
                .map(|values| values.lease_right()),
        );
        let app = Arc::new(App {
            admin: Arc::new(meridian_dashboard_bin::admin::Admin {
                sign_in: Arc::new(meridian_dashboard_bin::sign_in::SignIn {
                    first_run,
                    wizard: Arc::new(WizardSession::suggesting(
                        var("MERIDIAN_DASHBOARD_SUGGESTED_URL").unwrap_or_default(),
                    )),
                    records,
                    sessions,
                    delegations,
                    public_url: public_url.clone(),
                    clock,
                    bus,
                    oidc,
                    directory: directory.map(Arc::new),
                    accounts: accounts.clone(),
                    sign_in_failures: Default::default(),
                    secure_cookies,
                    deployment_id: deployment_id(),
                    custody,
                    health,
                    kit,
                }),
                plugins,
                registry,
                tickets,
                prepared,
                service_accounts,
            }),
            bounds: Arc::default(),
            turns: Arc::default(),
        });
        // A plugin's filing and its read-back, answered on the bus for the
        // instance its sidecar names (W4.12): the first topics the
        // dashboard answers.
        meridian_dashboard_bin::tickets::plugin::serve(Arc::clone(&app.admin));
        // A plugin's agent token, for the person whose page request its
        // sidecar carries (contract 31, v32 item 19).
        meridian_dashboard_bin::agent_token::serve(Arc::clone(&app.admin));
        // Core's latency monitor (contract v28; W4.16): every plugin's
        // ReportLatency, merged for the Age tab and dashboard__read_data_age.
        meridian_dashboard_bin::latency::serve(Arc::clone(&app.admin));
        // Its judge: each whole minute, each episode opened or closed a
        // notice to the people it concerns (W4.16; ruling 427).
        meridian_member::keep(meridian_dashboard_bin::latency::notices::judge_forever(
            Arc::clone(&app.admin),
        ));
        // Each component's and plugin's health, asked of the conductor each
        // minute and judged (W6.40; stage M): a restart, a crossed budget,
        // a shed, restarts again and again, memory climbing, each a notice
        // to the people who look after it.
        // A gap's notice, once per gap, to every deployment admin (W10.14;
        // contract v30, stage D; `gap_found`, ruled 2026-11-11).
        meridian_member::keep(meridian_dashboard_bin::dataset_gaps::judge_forever(
            Arc::clone(&app.admin),
        ));
        meridian_member::keep(meridian_dashboard_bin::component_health::judge_forever(
            Arc::clone(&app.admin),
        ));
        // The prepared change a page was opened from, and a person's own
        // settings (W4.14, W6.31, contract v20).
        meridian_dashboard_bin::prepared::serve(Arc::clone(&app.admin));
        // A plugin's act called as its role's service account (W4.15,
        // contract v21): made, prepared or refused naming the field.
        meridian_dashboard_bin::service_accounts::admission::serve(Arc::clone(&app.admin));
        // The service accounts read once, so whom their prepared changes are
        // shown to is known from the start.
        if let Err(failed) = app.service_accounts.accounts().await {
            tracing::warn!(%failed, "the service accounts could not be read at the start");
        }
        // The lapse sweep (W6.28): every minute, what is past the lapse
        // period, prepared through a delegation that ended, or naming an act
        // set to may not, lapses, each its own record.
        let lapsing = Arc::clone(&app);
        meridian_member::background(async move {
            let mut every = tokio::time::interval(Duration::from_secs(60));
            loop {
                every.tick().await;
                lapsing.prepared.sweep(&lapsing, now_ns()).await;
                // And what a service account no longer active left pending
                // (contract v21).
                meridian_dashboard_bin::service_accounts::sweep(&lapsing, now_ns()).await;
                // Who could use each dataset now, kept for the month
                // (contract v28; W10.13).
                meridian_dashboard_bin::data_use::sweep(&lapsing, now_ns()).await;
            }
        });
        let app = router(app);
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(|failed| format!("could not listen on {listen}: {failed}"))?;

        tracing::info!(instance_id, %listen, started_at_ns = now_ns(), "the dashboard is listening");
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                shutdown().await;
                tracing::info!("stopping");
            })
            .await
            .map_err(|failed| failed.to_string())
    })
}

/// The directory's discovery document, retried for a minute: a bundled
/// A provider may still be starting. Past that, exit with the reason, and let the
/// cluster restart this rather than serve a sign-in that cannot work.
async fn discover(config: &OidcConfig) -> Result<Oidc, String> {
    let mut last = String::new();
    for _ in 0..12 {
        match Oidc::discover(config).await {
            Ok(oidc) => return Ok(oidc),
            Err(failed) => {
                tracing::warn!("{failed}; retrying");
                last = failed;
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
    Err(format!(
        "the directory at {} could not be reached: {last}",
        config.issuer
    ))
}

/// This deployment's ID, as the chart names it. Empty only outside the
/// chart, which requires it: then no person's marker is served.
fn deployment_id() -> String {
    let id = var("MERIDIAN_DEPLOYMENT_ID").unwrap_or_default();
    if id.is_empty() {
        tracing::warn!(
            "MERIDIAN_DEPLOYMENT_ID is not set, so a session's own facts carry no person_marker"
        );
    }
    id
}
