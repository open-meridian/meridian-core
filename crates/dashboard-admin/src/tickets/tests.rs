//! The tickets' test records and a dashboard holding them, for the tickets'
//! tests and the tests of the crates above that build on them: Ada writing
//! on `ops-1` for account group A (ACC-GROWTH, linked as the external
//! `ext-77`), Ben reading on `ops-1` for group B (ACC-BETA), Cy holding
//! `custody-1` alone, and Dee, the deployment admin and the `ops-1` admin,
//! who reaches no account.

use std::sync::Arc;

use meridian_access::{person_access, AccessLevel};
use meridian_bus::{Bus, MemoryBackend};
use meridian_clock::SystemClock;
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccessRecords, AccountGroup, AccountRecord, AccountState,
    ExternalAccountLink, Permission, SignInRecord, UserGroup,
};

use crate::admin::App;
use crate::clock::Clock as _;
use crate::records::RecordsCache;
use crate::session::Sessions;
use crate::tickets::{display_name, plugin, Actor, Author, Provenance, Tickets};

pub const OPS: &str = "ops-1";
pub const ADA: &str = "local|ada";
pub const BEN: &str = "local|ben";
pub const CY: &str = "local|cy";
pub const DEE: &str = "local|dee";

fn group(id: &str, name: &str, logins: &[&str]) -> UserGroup {
    UserGroup {
        user_group_id: id.into(),
        name: name.into(),
        directory_groups: vec![],
        logins: logins.iter().map(|l| l.to_string()).collect(),
    }
}

fn access_group(id: &str, instance: &str, level: AccessLevel) -> AccessGroup {
    AccessGroup {
        access_group_id: id.into(),
        name: id.into(),
        entries: vec![AccessEntry {
            plugin_instance_id: instance.into(),
            level: level as i32,
            role: String::new(),
        }],
        built_in: false,
    }
}

pub fn permission(id: &str, users: &str, accounts: &str, access: &str) -> Permission {
    Permission {
        permission_id: id.into(),
        user_group_id: users.into(),
        account_group_id: accounts.into(),
        access_group_id: access.into(),
    }
}

fn person(subject: &str, name: &str) -> SignInRecord {
    SignInRecord {
        subject: subject.into(),
        display_name: name.into(),
        directory_groups: vec![],
        signed_in_at_ns: 1,
    }
}

pub fn records() -> AccessRecords {
    let account = |id: &str, name: &str| AccountRecord {
        account_id: id.into(),
        name: name.into(),
        state: AccountState::Open as i32,
        ..Default::default()
    };
    AccessRecords {
        accounts: vec![account("ACC-GROWTH", "Growth"), account("ACC-BETA", "Beta")],
        account_groups: vec![
            AccountGroup {
                account_group_id: "AcG-A".into(),
                name: "A".into(),
                account_ids: vec!["ACC-GROWTH".into()],
                built_in: false,
            },
            AccountGroup {
                account_group_id: "AcG-B".into(),
                name: "B".into(),
                account_ids: vec!["ACC-BETA".into()],
                built_in: false,
            },
        ],
        user_groups: vec![
            group("UG-ada", "Ada", &[ADA]),
            group("UG-ben", "Ben", &[BEN]),
            group("UG-cy", "Cy", &[CY]),
            group("UG-dee", "Dee", &[DEE]),
        ],
        access_groups: vec![
            access_group("AG-ops-write", OPS, AccessLevel::Write),
            access_group("AG-ops-read", OPS, AccessLevel::Read),
            access_group("AG-ops-admin", OPS, AccessLevel::Admin),
            access_group("AG-custody-write", "custody-1", AccessLevel::Write),
        ],
        permissions: vec![
            permission("P-1", "UG-ada", "AcG-A", "AG-ops-write"),
            permission("P-2", "UG-ben", "AcG-B", "AG-ops-read"),
            permission("P-3", "UG-cy", "AcG-A", "AG-custody-write"),
            permission("P-4", "UG-dee", "", "AG-ops-admin"),
            permission("P-5", "UG-dee", "", meridian_access::DEPLOYMENT_ADMIN),
        ],
        people: vec![
            person(ADA, "Ada Park"),
            person(BEN, "Ben Ito"),
            person(CY, "Cy Ross"),
            person(DEE, "Dee Admin"),
        ],
        links: vec![ExternalAccountLink {
            plugin_instance_id: "custody-1".into(),
            external_account_id: "ext-77".into(),
            account_id: "ACC-GROWTH".into(),
        }],
        ..Default::default()
    }
}

pub fn app() -> Arc<App> {
    app_as("dashboard-1", Arc::default())
}

/// A dashboard whose bus is on as `instance`, keeping `tickets`: what a
/// sidecar of that instance asking on the bus looks like to the rows, in
/// one process, where the in-memory bus answers only its own handlers.
pub fn app_as(instance: &str, tickets: Arc<Tickets>) -> Arc<App> {
    built(instance, tickets, Arc::default())
}

/// A dashboard that began hearing plugins' reports now: within the grace in
/// which a plugin it has not heard from may yet report.
pub fn app_started_now() -> Arc<App> {
    built(
        "dashboard-1",
        Arc::default(),
        Arc::new(crate::health::Health::since(SystemClock.now_ns())),
    )
}

fn built(instance: &str, tickets: Arc<Tickets>, health: Arc<crate::health::Health>) -> Arc<App> {
    let cache = Arc::new(RecordsCache::default());
    cache.store(records(), SystemClock.now_ns());
    let app = Arc::new(App {
        admin: Arc::new(crate::admin::Admin {
            sign_in: Arc::new(crate::sign_in::SignIn {
                first_run: false,
                wizard: Arc::new(meridian_dashboard_sign_in::first_run::WizardSession::default()),
                records: cache,
                sessions: Arc::new(Sessions::default()),
                delegations: Arc::new(crate::delegation::Delegations::default()),
                public_url: String::new(),
                clock: Arc::new(SystemClock),
                bus: Arc::new(Bus::single(
                    instance,
                    Arc::new(MemoryBackend::new()),
                    Arc::new(SystemClock),
                )),
                oidc: None,
                directory: None,
                accounts: None,
                sign_in_failures: Default::default(),
                secure_cookies: true,
                deployment_id: String::new(),
                custody: Arc::default(),
                health,
                kit: None,
            }),
            plugins: None,
            registry: None,
            tickets,
            prepared: Arc::default(),
            service_accounts: Arc::default(),
        }),
        bounds: Arc::default(),
        turns: Arc::default(),
    });
    plugin::serve(Arc::clone(&app.admin));
    app
}

/// A person at the dashboard's pages.
pub fn at_page(subject: &str) -> Actor {
    let records = records();
    Actor {
        author: Author {
            provenance: Provenance::Person,
            subject: subject.into(),
            person: display_name(&records, subject),
            ..Author::default()
        },
        access: person_access(&records, subject, &[]),
        through_delegation: false,
    }
}
