use super::*;

const TOPICS: &str = "\
topic\tkind\tpublisher\tsubscriber
platform.config.command.apply-first-run-configuration\tcommand\tdashboard\tfirst-run
platform.config.query.read-enrolment-state\tquery\tdashboard\tconductor
platform.config.query.read-plugin-catalogue\tquery\tdashboard,instrument\tconductor
platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor
platform.custody.*.event.sync-status-reported\tevent\tcustody\tdashboard
platform.reference.event.instrument-applied\tevent\tinstrument\tdashboard,custody
platform.street.command.record-holding\tcommand\tcustody\tstreet
platform.street.query.list-positions\tquery\treporting\tstreet
";

const ROLES: &str = "\
name\tkind
custody\trole
reporting\trole
oms\trole
conductor\tcomponent
dashboard\tcomponent
first-run\tcomponent
instrument\tcomponent
sidecar\tcomponent
street\tcomponent
";

fn contract() -> Contract {
    Contract::parse(TOPICS, ROLES).expect("parses")
}

fn roles(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

fn user<'a>(users: &'a [User], name: &str) -> &'a User {
    users.iter().find(|u| u.user == name).expect("is there")
}

/// A request row's publish grant (M5 3.2, 4.1): six tokens, under `sender`
/// alone, to any owner.
fn asked_as(topic: &str, sender: &str) -> String {
    format!("{topic}.{sender}.*")
}

/// A request row's subscribe grant: every sender, every owner.
fn heard(topic: &str) -> String {
    format!("{topic}.*.*")
}

/// Whether `grant` lets its holder send `topic` under any sender of its own:
/// the topic itself, or a request on its six-token subject.
fn sends(grant: &str, topic: &str) -> bool {
    grants(grant, topic)
        || grant
            .split('.')
            .nth(topic.split('.').count())
            .is_some_and(|sender| grants(grant, &format!("{topic}.{sender}.g0")))
}

#[test]
fn an_instance_may_publish_only_as_itself() {
    let (publish, _) = permissions_for(&contract(), &roles(&["custody"]), "custody-1").unwrap();

    assert!(
        publish.contains(&"platform.custody.custody-1.event.sync-status-reported".to_string()),
        "{publish:?}"
    );
    assert!(
        !publish.contains(&"platform.custody.*.event.sync-status-reported".to_string()),
        "a role-wide credential would let two plugins publish as each other"
    );
}

#[test]
fn but_may_listen_to_every_instance_of_another_role() {
    let users = users(
        &contract(),
        &[Instance::component("dashboard-1", "dashboard")],
    )
    .unwrap();

    // The dashboard hears every connector. Rewriting this to its own
    // identifier would leave it subscribed to a topic nobody publishes, which
    // is the mistake this rule exists because of.
    assert!(
        user(&users, "dashboard-1")
            .subscribe
            .contains(&"platform.custody.*.event.sync-status-reported".to_string()),
        "{users:?}"
    );
}

#[test]
fn a_plugin_holding_several_roles_holds_their_union_under_one_credential() {
    let users = users(
        &contract(),
        &[Instance::plugin("oems-1", &["custody", "reporting"])],
    )
    .unwrap();
    let oems = user(&users, "oems-1");
    assert!(oems.publish.contains(&asked_as(
        "platform.street.command.record-holding",
        "oems-1"
    )));
    assert!(oems
        .publish
        .contains(&asked_as("platform.street.query.list-positions", "oems-1")));
    assert!(oems
        .publish
        .contains(&"platform.custody.oems-1.event.sync-status-reported".to_string()));
}

#[test]
fn every_plugin_credential_carries_its_sidecars_own_traffic() {
    // Asking for its configuration is the sidecar's, whatever the plugin's
    // roles -- a plugin with none included.
    let users = users(&contract(), &[Instance::plugin("reference-1", &[])]).unwrap();
    let reference = user(&users, "reference-1");
    assert_eq!(
        reference.publish,
        vec![
            asked_as(
                "platform.config.query.read-plugin-configuration",
                "reference-1"
            ),
            "_INBOX.reference-1.>".to_string()
        ]
    );
}

#[test]
fn a_role_no_row_names_is_admitted_with_only_its_sidecars_traffic() {
    let users = users(&contract(), &[Instance::plugin("oms-1", &["oms"])]).unwrap();
    assert!(!user(&users, "oms-1")
        .publish
        .iter()
        .any(|grant| sends(grant, "platform.street.command.record-holding")));
}

#[test]
fn a_name_that_is_not_a_role_is_refused_rather_than_admitted() {
    let misspelt =
        users(&contract(), &[Instance::plugin("custody-9", &["custdy"])]).expect_err("not a role");
    assert!(
        misspelt.contains("custody-9") && misspelt.contains("not a role"),
        "{misspelt}"
    );

    let component = users(&contract(), &[Instance::plugin("sneaky-1", &["street"])])
        .expect_err("a component is not a role");
    assert!(component.contains("components"), "{component}");

    let unknown =
        users(&contract(), &[Instance::component("x-1", "ledger")]).expect_err("not a component");
    assert!(unknown.contains("does not have"), "{unknown}");
}

#[test]
fn the_dashboard_is_a_component_with_a_credential_of_its_own() {
    let users = users(
        &contract(),
        &[Instance::component("dashboard-1", "dashboard")],
    )
    .unwrap();
    let dashboard = user(&users, "dashboard-1");
    let runtime = user(&users, "runtime");
    assert!(dashboard.publish.contains(&asked_as(
        "platform.config.query.read-enrolment-state",
        "dashboard-1"
    )));
    assert!(
        !runtime
            .publish
            .iter()
            .any(|grant| sends(grant, "platform.config.query.read-enrolment-state")),
        "the dashboard's rights are not the runtime's"
    );
}

#[test]
fn a_tail_pattern_becomes_the_brokers_own() {
    assert_eq!(subject("**"), ">");
    assert_eq!(subject("platform.street.**"), "platform.street.>");
    assert_eq!(
        subject("platform.street.*.event.x"),
        "platform.street.*.event.x"
    );
}

/// M5 3.2 and 4.1 (Q2, conditions 1 and 2): every request grant is
/// exact-length, six tokens with `*` and never `>`, published under its
/// holder's own sender alone -- a plugin's instance, a component's name, and
/// for the runtime's shared credential each of its four components' -- and
/// heard from any sender. No request row is granted on its bare topic.
#[test]
fn every_request_grant_is_six_tokens_under_its_own_sender_alone() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("reference-1", &[]),
            Instance::component("dashboard-1", "dashboard"),
            Instance::component("launcher-1", "launcher"),
        ],
    )
    .expect("generates");
    let topic_of = |grant: &str| grant.split('.').take(4).collect::<Vec<_>>().join(".");
    let (mut sent, mut heard_from) = (0, 0);
    for user in &users {
        let senders: Vec<&str> = if user.user == tables::RUNTIME_CREDENTIAL {
            tables::RUNTIME_COMPONENTS.to_vec()
        } else {
            vec![user.user.as_str()]
        };
        for grant in &user.publish {
            assert!(
                !meridian_bus::routing::takes_tail(grant),
                "{} is granted the request row {grant} on its bare topic",
                user.user
            );
            let topic = topic_of(grant);
            if !meridian_bus::routing::takes_tail(&topic) || !grant.starts_with("platform.") {
                continue;
            }
            assert!(
                senders
                    .iter()
                    .any(|sender| *grant == asked_as(&topic, sender)),
                "{} may send {topic} as another: {grant}",
                user.user
            );
            sent += 1;
        }
        for grant in &user.subscribe {
            assert!(
                !meridian_bus::routing::takes_tail(grant),
                "{} hears the request row {grant} on its bare topic",
                user.user
            );
            let topic = topic_of(grant);
            if meridian_bus::routing::takes_tail(&topic) && grant.starts_with("platform.") {
                assert_eq!(*grant, heard(&topic), "{}", user.user);
                heard_from += 1;
            }
        }
    }
    assert!(
        sent > 0 && heard_from > 0,
        "{sent} sent, {heard_from} heard"
    );
}

#[test]
fn first_run_holds_its_own_credential() {
    let users = users(&contract(), &[]).expect("generates");

    assert!(user(&users, "first-run").subscribe.contains(&heard(
        "platform.config.command.apply-first-run-configuration"
    )));
    assert!(
        !user(&users, "runtime").subscribe.contains(&heard(
            "platform.config.command.apply-first-run-configuration"
        )),
        "a shared credential would let any component receive what the wizard sealed"
    );
}

/// Contract v20 (the product owner, 2026-10-11): the instrument store asks
/// for the plugin catalogue with its own credential, from its own column, and
/// the runtime's shared credential carries none of the instrument store's.
#[test]
fn the_instrument_store_reads_the_plugin_catalogue_with_its_own_credential() {
    let users = users(&contract(), &[]).expect("generates");
    let instrument = user(&users, "instrument");
    assert!(
        instrument.publish.contains(&asked_as(
            "platform.config.query.read-plugin-catalogue",
            "instrument"
        )),
        "{:?}",
        instrument.publish
    );
    assert!(instrument
        .publish
        .contains(&"platform.reference.event.instrument-applied".to_string()));
    assert!(
        !instrument
            .publish
            .iter()
            .chain(&instrument.subscribe)
            .any(|grant| sends(grant, "platform.street.command.record-holding")),
        "the instrument store holds nothing of the street's"
    );
    let runtime = user(&users, "runtime");
    assert!(
        !runtime
            .publish
            .iter()
            .any(|s| sends(s, "platform.config.query.read-plugin-catalogue")
                || sends(s, "platform.reference.event.instrument-applied")),
        "the runtime's shared credential carries the instrument store's topics: {:?}",
        runtime.publish
    );
    assert_eq!(
        instrument.password,
        Password::Env("MERIDIAN_NATS_INSTRUMENT".into())
    );
}

#[test]
fn the_runtime_takes_the_contracts_own_columns() {
    let users = users(&contract(), &[]).expect("generates");
    let runtime = user(&users, "runtime");

    assert!(runtime
        .subscribe
        .contains(&heard("platform.config.query.read-enrolment-state")));
    assert!(runtime
        .subscribe
        .contains(&heard("platform.street.command.record-holding")));
}

/// v31a, item 2 (the access audit's S1): each credential hears and answers
/// on its own inboxes, `_INBOX.<user>.`, and on no other's. With `_INBOX.>`
/// on every credential, any one of them heard every answer in the deployment
/// -- every account's data, every plugin's secret settings -- and could
/// answer in another's place.
#[test]
fn each_credential_holds_its_own_inboxes_and_no_one_holds_every_inbox() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("truefx", &["data"]),
            Instance::component("dashboard-1", "dashboard"),
        ],
    )
    .expect("generates");
    let named: Vec<&str> = users.iter().map(|u| u.user.as_str()).collect();
    for name in [
        "custody-test-1",
        "truefx",
        "dashboard-1",
        "runtime",
        "first-run",
        "instrument",
        "analytics",
    ] {
        assert!(named.contains(&name), "{name} is admitted");
    }
    for user in &users {
        let own = format!("_INBOX.{}.>", user.user);
        for (granted, side) in [(&user.publish, "publish"), (&user.subscribe, "subscribe")] {
            assert!(
                granted.contains(&own),
                "{} {side}s on its own inboxes",
                user.user
            );
            assert!(
                !granted.iter().any(|g| grants(g, "_INBOX.anybody.x")
                    || grants(g, "_INBOX.x")
                    || g == "_INBOX.>"),
                "{} may {side} on inboxes not its own: {granted:?}",
                user.user
            );
        }
        // Subscribed to its own alone: no credential hears another's answers.
        let inboxes: Vec<&String> = user
            .subscribe
            .iter()
            .filter(|g| g.starts_with("_INBOX"))
            .collect();
        assert_eq!(inboxes, vec![&own], "{}", user.user);
    }
}

/// The second review of v31a-core-2, finding 2 (option A, approved by
/// consensus 2026-11-20): the runtime's credential publishes on every other
/// credential's inboxes -- each plugin instance's, the components' with
/// credentials of their own, the chart's component instances' -- so the
/// broker keeps no reply entry on its connections for an answer it never
/// sends, and the lake answers a write-ahead write on its sender's. It
/// subscribes on its own alone, no grant holds `_INBOX.>`, and no other
/// credential publishes or subscribes on any inbox but its own.
#[test]
fn the_runtime_publishes_on_every_credentials_inboxes_and_hears_its_own_alone() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::plugin("truefx", &["data"]),
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("reference-1", &[]),
            Instance::component("dashboard-1", "dashboard"),
        ],
    )
    .expect("generates");
    let runtime = user(&users, "runtime");
    let mut inboxes: Vec<&str> = runtime
        .publish
        .iter()
        .map(String::as_str)
        .filter(|g| g.starts_with("_INBOX"))
        .collect();
    inboxes.sort_unstable();
    let mut every: Vec<String> = users
        .iter()
        .map(|user| format!("_INBOX.{}.>", user.user))
        .collect();
    every.sort_unstable();
    assert_eq!(inboxes, every);
    for named in [
        "_INBOX.truefx.>",
        "_INBOX.custody-test-1.>",
        "_INBOX.reference-1.>",
        "_INBOX.dashboard-1.>",
        "_INBOX.first-run.>",
        "_INBOX.instrument.>",
        "_INBOX.analytics.>",
    ] {
        assert!(inboxes.contains(&named), "{named}");
    }
    let heard: Vec<&str> = runtime
        .subscribe
        .iter()
        .map(String::as_str)
        .filter(|g| g.starts_with("_INBOX"))
        .collect();
    assert_eq!(heard, vec!["_INBOX.runtime.>"]);
    for user in &users {
        assert!(
            !user
                .publish
                .iter()
                .chain(&user.subscribe)
                .any(|g| g == "_INBOX.>"),
            "{} holds every inbox",
            user.user
        );
        if user.user == "runtime" {
            continue;
        }
        // Heard on its own alone; what else each publishes on is
        // `each_responder_holds_exactly_its_askers_inboxes`'s.
        let own = format!("_INBOX.{}.>", user.user);
        let heard: Vec<&String> = user
            .subscribe
            .iter()
            .filter(|g| g.starts_with("_INBOX"))
            .collect();
        assert_eq!(heard, vec![&own], "{}", user.user);
    }
}

/// A contract of request rows, and events that must grant nothing: who may
/// send each request is who its answerer may answer.
const ASKED: &str = "\
topic\tkind\tpublisher\tsubscriber
platform.config.command.apply-first-run-configuration\tcommand\tdashboard\tfirst-run
platform.config.command.file-ticket\tcommand\tsidecar\tdashboard
platform.reference.query.compute-date\tquery\tcustody,reporting\tinstrument
platform.reference.query.resolve-instrument\tquery\tstreet,dashboard\tinstrument
platform.deployment.command.create-plugin\tcommand\tconductor\tlauncher
platform.analytics.query.run-job\tquery\treporting\tanalytics
platform.street.command.record-holding\tcommand\tcustody\tstreet
platform.oms.query.read-working\tquery\toms\tcustody
platform.custody.*.event.sync-status-reported\tevent\tcustody\tdashboard
platform.reference.event.instrument-applied\tevent\tinstrument\tdashboard,launcher
";

const ASKED_ROLES: &str = "\
name\tkind
custody\trole
reporting\trole
oms\trole
analytics\tcomponent
conductor\tcomponent
dashboard\tcomponent
first-run\tcomponent
instrument\tcomponent
launcher\tcomponent
sidecar\tcomponent
street\tcomponent
";

/// Every inbox a credential may publish on, sorted.
fn published_inboxes(user: &User) -> Vec<&str> {
    let mut inboxes: Vec<&str> = user
        .publish
        .iter()
        .map(String::as_str)
        .filter(|g| g.starts_with("_INBOX"))
        .collect();
    inboxes.sort_unstable();
    inboxes
}

/// v31a, item 2 as restated 2026-11-20 (the proposal on answers refused
/// across a broker reload, option A, approved by consensus): a core
/// credential publishes into another's inboxes exactly where that one may
/// send it a request, by the request rows' publisher and subscriber columns
/// -- every plugin for a row its sidecar sends, a plugin of the role for a
/// role's, the runtime for its components' -- and an event row, which
/// nobody answers, gives nothing. The runtime answers every credential. A
/// plugin answers none, even one serving a request.
#[test]
fn each_responder_holds_exactly_its_askers_inboxes() {
    let contract = Contract::parse(ASKED, ASKED_ROLES).expect("parses");
    let users = users(
        &contract,
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("reporting-1", &["reporting"]),
            Instance::plugin("oms-1", &["oms"]),
            Instance::plugin("reference-1", &[]),
            Instance::component("dashboard-1", "dashboard"),
            Instance::component("launcher-1", "launcher"),
        ],
    )
    .expect("generates");
    let held = |name: &str| published_inboxes(user(&users, name));
    assert_eq!(
        held("first-run"),
        vec!["_INBOX.dashboard-1.>", "_INBOX.first-run.>"]
    );
    assert_eq!(
        held("dashboard-1"),
        vec![
            "_INBOX.custody-test-1.>",
            "_INBOX.dashboard-1.>",
            "_INBOX.oms-1.>",
            "_INBOX.reference-1.>",
            "_INBOX.reporting-1.>",
        ],
        "every sidecar files a ticket; the instrument store's event asks nothing"
    );
    assert_eq!(
        held("instrument"),
        vec![
            "_INBOX.custody-test-1.>",
            "_INBOX.dashboard-1.>",
            "_INBOX.instrument.>",
            "_INBOX.reporting-1.>",
            "_INBOX.runtime.>",
        ],
        "custody and reporting compute a date; the street and the dashboard resolve"
    );
    assert_eq!(
        held("launcher-1"),
        vec!["_INBOX.launcher-1.>", "_INBOX.runtime.>"],
        "the conductor creates a plugin"
    );
    assert_eq!(
        held("analytics"),
        vec!["_INBOX.analytics.>", "_INBOX.reporting-1.>"]
    );
    for plugin in ["custody-test-1", "reporting-1", "oms-1", "reference-1"] {
        assert_eq!(
            held(plugin),
            vec![format!("_INBOX.{plugin}.>").as_str()],
            "a plugin answers nobody on their inboxes"
        );
    }
    let mut every: Vec<String> = users
        .iter()
        .filter(|user| user.user != "runtime")
        .map(|user| format!("_INBOX.{}.>", user.user))
        .collect();
    every.push("_INBOX.runtime.>".to_string());
    every.sort_unstable();
    assert_eq!(held("runtime"), every);
}

/// The same rule on the contract compiled in, where a component topic is
/// granted publish and subscribe alike: the analytics component holds the
/// lake's change log as its members do, and answers none of the runtime's
/// requests, so it holds no inbox of the runtime's. The launcher answers the
/// conductor alone, first run the dashboard alone.
#[test]
fn answers_are_granted_from_the_request_rows_and_never_a_symmetric_grant() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("reference-1", &[]),
            Instance::component("dashboard-1", "dashboard"),
            Instance::component("launcher-1", "launcher"),
        ],
    )
    .expect("generates");
    let held = |name: &str| published_inboxes(user(&users, name));
    let analytics = user(&users, "analytics");
    assert!(
        analytics
            .publish
            .iter()
            .any(|g| *g == asked_as("platform.lake.internal.read-changes", "analytics")),
        "{:?}",
        analytics.publish
    );
    assert_eq!(
        held("analytics"),
        vec![
            "_INBOX.analytics.>",
            "_INBOX.custody-test-1.>",
            "_INBOX.dashboard-1.>",
            "_INBOX.reference-1.>",
        ]
    );
    assert_eq!(
        held("launcher-1"),
        vec!["_INBOX.launcher-1.>", "_INBOX.runtime.>"]
    );
    assert_eq!(
        held("first-run"),
        vec!["_INBOX.dashboard-1.>", "_INBOX.first-run.>"]
    );
    assert_eq!(
        held("instrument"),
        vec![
            "_INBOX.analytics.>",
            "_INBOX.custody-test-1.>",
            "_INBOX.dashboard-1.>",
            "_INBOX.instrument.>",
            "_INBOX.runtime.>",
        ],
        "a plugin holding no role asks the instrument store nothing"
    );
    assert_eq!(
        held("dashboard-1"),
        vec![
            "_INBOX.analytics.>",
            "_INBOX.custody-test-1.>",
            "_INBOX.dashboard-1.>",
            "_INBOX.reference-1.>",
            "_INBOX.runtime.>",
        ]
    );
}

/// v31a, item 2: no plugin credential publishes into any other's inboxes --
/// not a plugin of any role, nor one holding every role, nor one launched
/// after install -- whatever it serves.
#[test]
fn no_plugin_credential_publishes_into_another_credentials_inboxes() {
    let roles: Vec<String> = Contract::embedded().roles().map(String::from).collect();
    assert!(roles.len() > 10, "{roles:?}");
    let every: Vec<&str> = roles.iter().map(String::as_str).collect();
    let mut chart: Vec<Instance> = roles
        .iter()
        .map(|role| Instance::plugin(format!("{role}-1"), &[role.as_str()]))
        .collect();
    chart.push(Instance::plugin("every-role-1", &every));
    chart.push(Instance::plugin("reference-1", &[]));
    chart.push(Instance::component("dashboard-1", "dashboard"));
    chart.push(Instance::component("launcher-1", "launcher"));
    let launched = [crate::launched::Launched {
        instance_id: "every-role-2".into(),
        roles: roles.clone(),
        datasets: vec![],
    }];
    let hashes =
        std::collections::BTreeMap::from([("every-role-2".to_string(), "$2b$12$abc".to_string())]);
    let (written, left_out) =
        crate::launched::configuration("", Contract::embedded(), &chart, &launched, &hashes)
            .expect("generates");
    assert!(left_out.is_empty(), "{left_out:?}");
    let mut plugins: Vec<String> = chart
        .iter()
        .filter(|instance| matches!(instance, Instance::Plugin { .. }))
        .map(|instance| instance.id().to_string())
        .collect();
    plugins.push("every-role-2".to_string());
    for plugin in &plugins {
        let line = written
            .lines()
            .find(|line| line.contains(&format!("user: {plugin},")))
            .unwrap_or_else(|| panic!("{plugin} is admitted"));
        let publish = line
            .split("publish: { allow: [")
            .nth(1)
            .and_then(|rest| rest.split(']').next())
            .expect("a publish list");
        let inboxes: Vec<&str> = publish
            .split(", ")
            .map(|grant| grant.trim_matches('"'))
            .filter(|grant| grant.starts_with("_INBOX"))
            .collect();
        assert_eq!(
            inboxes,
            vec![format!("_INBOX.{plugin}.>").as_str()],
            "{plugin}"
        );
    }
}

/// The conductor's access changes (decision 47; the access audit's
/// mismatch 7): user groups, account groups, access groups, permissions,
/// and which connectivity plugins reach an `ems` and its accounts; and the
/// first admin's -- a claim code redeemed, an enrolment with a code, and the
/// first run's configuration applied (the second review of v31a-core-2,
/// finding 6).
const ACCESS_CHANGES: [&str; 10] = [
    "platform.config.command.define-user-group",
    "platform.config.command.define-account-group",
    "platform.config.command.define-access-group",
    "platform.config.command.grant-permission",
    "platform.config.command.revoke-permission",
    "platform.config.command.link-connectivity",
    "platform.config.command.set-linkable-accounts",
    "platform.config.command.redeem-claim-code",
    "platform.config.command.enrol-with-code",
    "platform.config.command.apply-first-run-configuration",
];

/// The access changes a plugin's own credential publishes (the review of
/// v31a-core-2, F3), with the role that may: a link naming a new account
/// creates it and grants it to the custody plugin sending it. The conductor
/// checks the actor's admin right on it itself (meridian-config's
/// `a_link_naming_a_new_account_is_refused_for_anybody_but_a_deployment_admin`).
const ACCESS_CHANGES_A_PLUGIN_SENDS: [(&str, &str); 1] =
    [("platform.config.command.link-external-account", "custody")];

/// v31a, item 14 (decision 47), the triage: the conductor checks an access
/// change's shape, not its actor's admin right, so the question is whether
/// any credential but the dashboard's may publish one. None may: not a
/// plugin of any role, nor one holding every role, nor a component -- but
/// for the ones a plugin sends, which only that role's credentials may, and
/// on which the conductor checks the actor's right.
#[test]
fn only_the_dashboards_credential_may_publish_an_access_change() {
    let roles: Vec<&str> = Contract::embedded().roles().collect();
    assert!(roles.len() > 10, "{roles:?}");
    let mut instances: Vec<Instance> = roles
        .iter()
        .map(|role| Instance::plugin(format!("{role}-1"), &[role]))
        .collect();
    instances.push(Instance::plugin("every-role-1", &roles));
    instances.push(Instance::component("dashboard-1", "dashboard"));
    instances.push(Instance::component("launcher-1", "launcher"));
    let users = users(Contract::embedded(), &instances).expect("generates");
    let mut credentials: Vec<String> = users.iter().map(|user| user.user.clone()).collect();
    credentials.sort_unstable();
    let mut every: Vec<String> = roles.iter().map(|role| format!("{role}-1")).collect();
    every.extend(
        [
            "first-run",
            "instrument",
            "analytics",
            "runtime",
            "every-role-1",
            "dashboard-1",
            "launcher-1",
        ]
        .map(String::from),
    );
    every.sort_unstable();
    assert_eq!(credentials, every, "every credential is here");
    for topic in ACCESS_CHANGES {
        let may: Vec<&str> = users
            .iter()
            .filter(|user| user.publish.iter().any(|grant| sends(grant, topic)))
            .map(|user| user.user.as_str())
            .collect();
        assert_eq!(may, vec!["dashboard-1"], "who may publish {topic}");
    }
    for (topic, role) in ACCESS_CHANGES_A_PLUGIN_SENDS {
        let mut may: Vec<&str> = users
            .iter()
            .filter(|user| user.publish.iter().any(|grant| sends(grant, topic)))
            .map(|user| user.user.as_str())
            .collect();
        may.sort_unstable();
        let holding = format!("{role}-1");
        assert_eq!(
            may,
            vec![holding.as_str(), "every-role-1"],
            "who may publish {topic}"
        );
    }
}

/// `allow_responses` is the fallback alone, at the broker's own two minutes
/// (v31a, item 2 as restated 2026-11-20; the Fable check's (f)): every
/// answer is granted by name ([`answer_grants`]), so none rides it, and a
/// reply entry left on a connection by a request never answered lasts no
/// longer than the broker's default. It was fifteen minutes for the longest
/// waits on the bus -- an install or an update of a plugin or a pack, waited
/// on for INSTALLING, with a registry request within it allowed the OCI
/// client's whole timeout -- which the conductor, among the runtime's
/// components, answers on the dashboard's inbox by its grant, however long
/// it takes.
#[test]
fn an_answer_no_grant_names_is_allowed_the_brokers_two_minutes_alone() {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.config.command.install-plugin\tcommand\tdashboard\tconductor\n\
         platform.config.command.update-pack\tcommand\tdashboard\tconductor\n",
        ROLES,
    )
    .expect("parses");
    let users = users(
        &contract,
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::component("dashboard-1", "dashboard"),
        ],
    )
    .expect("generates");
    assert!(
        user(&users, "runtime")
            .publish
            .contains(&"_INBOX.dashboard-1.>".to_string()),
        "the conductor answers an install on the dashboard's inbox by name"
    );
    let rendered = rendered("# test\n", &users);
    let lines: Vec<&str> = rendered
        .lines()
        .filter(|line| line.trim_start().starts_with("{ user:"))
        .collect();
    assert!(lines.len() >= 3, "{rendered}");
    for line in lines {
        let said = line
            .split_once("allow_responses: { max: 1, expires: \"")
            .and_then(|(_, rest)| rest.split_once("s\" }"))
            .map(|(secs, _)| secs.parse::<u64>().expect("seconds"))
            .unwrap_or_else(|| panic!("no expiring answer allowance in {line}"));
        assert_eq!(said, 120, "{line}");
    }
}

#[test]
fn a_password_is_named_and_never_written() {
    let rendered = rendered(
        "# test\n",
        &users(
            &contract(),
            &[Instance::plugin("custody-test-1", &["custody"])],
        )
        .expect("generates"),
    );

    assert!(
        rendered.contains("password: $MERIDIAN_NATS_CUSTODY_TEST_1"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("password: \""),
        "no password is in the file"
    );
}

#[test]
fn the_compiled_in_contract_generates() {
    // The real contract, as the chart's broker runs it: nothing in it names a
    // participant this code cannot place.
    let users = users(
        Contract::embedded(),
        &[
            Instance::component("dashboard-1", "dashboard"),
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("reference-1", &[]),
        ],
    )
    .expect("generates");
    assert!(user(&users, "custody-test-1").publish.contains(&asked_as(
        "platform.street.command.record-holdings-statement",
        "custody-test-1"
    )));
}

/// Contract v18, W10.1 (approved 2026-10-10): a reader subscribes to the
/// dataset subjects it is entitled to and no other; the lake, with the
/// runtime's credential, publishes on every dataset's.
#[test]
fn a_reader_is_granted_the_subjects_of_the_datasets_it_is_entitled_to_alone() {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.lake.{dataset}.event.prices-recorded\tevent\tlake\treporting\n\
         platform.lake.query.list-prices\tquery\treporting\tlake\n",
        "name\tkind\nreporting\trole\nlake\tcomponent\nsidecar\tcomponent\n\
         instrument\tcomponent\nstreet\tcomponent\nbor\tcomponent\nconductor\tcomponent\n",
    )
    .unwrap();
    let entitled = Instance::plugin("reporting-1", &["reporting"])
        .with_datasets(vec!["coinbase-1:daily".into(), "bad.dataset".into()]);
    let user = instance_user(&contract, &entitled, Password::Env("X".into())).unwrap();
    assert!(user
        .subscribe
        .contains(&"platform.lake.coinbase-1:daily.event.prices-recorded".to_string()));
    assert!(
        !user
            .subscribe
            .iter()
            .any(|s| s.contains("bad.dataset") || s.contains('{') || s.contains(".*.event.prices")),
        "{:?}",
        user.subscribe
    );
    let none = instance_user(
        &contract,
        &Instance::plugin("reporting-2", &["reporting"]),
        Password::Env("Y".into()),
    )
    .unwrap();
    assert!(!none.subscribe.iter().any(|s| s.contains("prices-recorded")));
    let runtime = users(&contract, &[]).unwrap();
    let runtime = runtime.iter().find(|u| u.user == "runtime").unwrap();
    assert!(runtime
        .publish
        .contains(&"platform.lake.*.event.prices-recorded".to_string()));
}

/// Contract v26 (W12; ruling 315): the analytics component holds its own
/// credential -- its rows, and its own coordinator-to-worker topic, which
/// no other credential carries.
#[test]
fn the_analytics_component_holds_its_own_credential_and_its_own_topic() {
    let users = users(Contract::embedded(), &[]).expect("generates");
    let analytics = user(&users, "analytics");
    let unit = "platform.analytics.internal.compute-unit".to_string();
    assert!(analytics.publish.contains(&unit) && analytics.subscribe.contains(&unit));
    assert!(analytics
        .subscribe
        .contains(&heard("platform.analytics.query.run-job")));
    assert!(analytics
        .publish
        .contains(&asked_as("platform.lake.query.list-prices", "analytics")));
    assert_eq!(
        analytics.password,
        Password::Env("MERIDIAN_NATS_ANALYTICS".into())
    );
    // JetStream's API and acknowledgements for the units' work queue (step
    // 3b), to the analytics component alone: its own stream's, below.
    assert!(analytics
        .publish
        .iter()
        .any(|s| s.starts_with("$JS.API.") && s.contains(".ANALYTICS_UNITS")));
    for other in users.iter().filter(|u| u.user != "analytics") {
        assert!(
            !other.publish.contains(&unit) && !other.subscribe.contains(&unit),
            "{} carries the analytics component's own topic",
            other.user
        );
        // The lake's write-ahead stream alone, by the lake's credential
        // (contract v30, stage E): never the analytics units' queue.
        let js: Vec<&String> = other
            .publish
            .iter()
            .filter(|s| s.starts_with("$JS"))
            .collect();
        assert!(
            js.iter()
                .all(|s| other.user == "runtime" && s.contains(".LAKE_WRITE_AHEAD")),
            "{} may speak to JetStream: {js:?}",
            other.user
        );
    }
}

/// Contract v30, stage E (the resilience spec's section 4): in `ha` a data
/// plugin's lake writes go by the lake's write-ahead stream, on its own
/// instance's subjects alone, and the lake's writer reaches that stream's
/// API and no other's.
#[test]
fn a_data_plugin_writes_ahead_on_its_own_subjects_and_the_lake_reads_the_stream() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::plugin("truefx", &["data"]),
            Instance::plugin("reporting-1", &["reporting"]),
        ],
    )
    .expect("generates");
    let data = user(&users, "truefx");
    assert!(data
        .publish
        .contains(&"platform.lake.internal.write-ahead.truefx.*".to_string()));
    // JetStream's API for its own datasets' last writes alone, by subject
    // (contract v30, stage C: a restarted sidecar's chain).
    let api: Vec<&String> = data
        .publish
        .iter()
        .filter(|s| s.starts_with("$JS"))
        .collect();
    assert_eq!(
        api,
        vec!["$JS.API.DIRECT.GET.LAKE_WRITE_AHEAD.platform.lake.internal.write-ahead.truefx.*"]
    );
    let reporting = user(&users, "reporting-1");
    assert!(!reporting
        .publish
        .iter()
        .any(|s| s.starts_with("platform.lake.internal.write-ahead")));
    // The lake's writer: exactly the calls `meridian_lake::write_ahead`
    // makes (review of #132, item 2), its reader's consumer named by the
    // server.
    let runtime = user(&users, "runtime");
    let jetstream: Vec<&str> = runtime
        .publish
        .iter()
        .map(String::as_str)
        .filter(|s| s.starts_with("$JS"))
        .collect();
    assert_eq!(
        jetstream,
        vec![
            "$JS.API.STREAM.INFO.LAKE_WRITE_AHEAD",
            "$JS.API.STREAM.CREATE.LAKE_WRITE_AHEAD",
            "$JS.API.STREAM.UPDATE.LAKE_WRITE_AHEAD",
            "$JS.API.CONSUMER.CREATE.LAKE_WRITE_AHEAD",
            "$JS.API.CONSUMER.INFO.LAKE_WRITE_AHEAD.*",
            "$JS.API.CONSUMER.MSG.NEXT.LAKE_WRITE_AHEAD.*",
            "$JS.API.CONSUMER.DELETE.LAKE_WRITE_AHEAD.*",
            // Its write at a place read by sequence, for its time: the age
            // a lower age bound and the guard's alarm are held to (v31a
            // item 5; merge-queue run 45506457847, where the broker
            // refused it and the stream was kept at its bounds).
            "$JS.API.DIRECT.GET.LAKE_WRITE_AHEAD",
        ]
    );
    for never in [
        "$JS.API.STREAM.DELETE.LAKE_WRITE_AHEAD",
        "$JS.API.STREAM.PURGE.LAKE_WRITE_AHEAD",
        "$JS.API.CONSUMER.PAUSE.LAKE_WRITE_AHEAD.x",
    ] {
        assert!(
            !runtime.publish.iter().any(|grant| grants(grant, never)),
            "the runtime may call {never}"
        );
    }
}

/// Step 3a: each store's change log is a component topic, held by the
/// store's own credential -- the runtime's for the lake, the book, the street
/// store and the conductor, the instrument store's own for its -- and the
/// lake's and the book's by the analytics component too; never by a plugin
/// or the dashboard.
#[test]
fn each_stores_change_log_is_held_by_its_members_and_no_plugin() {
    let contract = Contract::embedded();
    let users =
        users(contract, &[Instance::plugin("reporting-1", &["reporting"])]).expect("generates");
    // A request row is sent under its holder's own name, each of the four
    // the runtime's credential carries by its own (M5 3.2, 4.3), and heard
    // from any sender; an event as it is.
    let holds = |user: &User, topic: &str, sender: &str| {
        let (sent, heard_as) = if meridian_bus::routing::takes_tail(topic) {
            (asked_as(topic, sender), heard(topic))
        } else {
            (topic.to_string(), topic.to_string())
        };
        user.publish.contains(&sent) && user.subscribe.contains(&heard_as)
    };
    let holds_none = |user: &User, topic: &str| {
        !user
            .publish
            .iter()
            .chain(&user.subscribe)
            .any(|grant| sends(grant, topic))
    };
    let runtime = user(&users, "runtime");
    for (domain, member) in [
        ("lake", "lake"),
        ("book", "bor"),
        ("street", "street"),
        ("config", "conductor"),
    ] {
        assert!(
            holds(
                runtime,
                &format!("platform.{domain}.internal.read-changes"),
                member
            ),
            "{domain}"
        );
        assert!(
            holds(
                runtime,
                &format!("platform.{domain}.internal.changes.*"),
                member
            ),
            "{domain}"
        );
    }
    assert!(holds_none(
        runtime,
        "platform.reference.internal.read-changes"
    ));
    let instrument = user(&users, "instrument");
    assert!(holds(
        instrument,
        "platform.reference.internal.read-changes",
        "instrument"
    ));
    assert!(holds(
        instrument,
        "platform.reference.internal.changes.*",
        "instrument"
    ));
    assert!(holds_none(instrument, "platform.lake.internal.changes.*"));
    let analytics = user(&users, "analytics");
    for domain in ["lake", "book"] {
        assert!(holds(
            analytics,
            &format!("platform.{domain}.internal.read-changes"),
            "analytics"
        ));
        assert!(holds(
            analytics,
            &format!("platform.{domain}.internal.changes.*"),
            "analytics"
        ));
    }
    assert!(holds_none(analytics, "platform.street.internal.changes.*"));
    // A lake reader hands its writer a read on the lake's own topic
    // (contract v30, stage B): the lake's members alone.
    assert!(holds(
        runtime,
        "platform.lake.internal.read-from-writer",
        "lake"
    ));
    assert!(holds_none(
        analytics,
        "platform.lake.internal.read-from-writer"
    ));
    assert!(holds_none(
        instrument,
        "platform.lake.internal.read-from-writer"
    ));
    // A write handed to its owning writer group (step 3d): each store's
    // members alone, never another component.
    for (internal, member) in [
        ("platform.lake.internal.record", "lake"),
        ("platform.book.internal.command", "bor"),
    ] {
        assert!(holds(runtime, internal, member));
        assert!(holds_none(analytics, internal));
        assert!(holds_none(instrument, internal));
    }
    for other in users
        .iter()
        .filter(|u| !["runtime", "instrument", "analytics"].contains(&u.user.as_str()))
    {
        assert!(
            !other
                .publish
                .iter()
                .chain(&other.subscribe)
                .any(|s| s.contains(".internal.")),
            "{} carries a component's own topic",
            other.user
        );
    }
}

/// Step 3d (section 6.7): a write is passed to its owner on the store's
/// internal topic with its caller's own envelope and reply address, so only
/// the store's own members may publish there -- the book's
/// `internal.command`, the lake's `internal.record`. A plugin of any role,
/// the dashboard or any other component holding a credential of its own is
/// refused it, and cannot pass a write as if it were a member.
#[test]
fn only_the_stores_own_members_may_hand_a_write_on() {
    let users = users(
        &contract(),
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("reporting-test-1", &["reporting"]),
            Instance::plugin("oms-test-1", &["oms", "custody", "reporting"]),
        ],
    )
    .expect("generates");
    for internal in [
        "platform.book.internal.command",
        "platform.lake.internal.record",
    ] {
        for user in &users {
            let may = user.publish.iter().any(|pattern| sends(pattern, internal));
            assert_eq!(
                may,
                user.user == "runtime",
                "{} may publish {internal}: {may}",
                user.user
            );
        }
    }
}

/// Whether a subject the broker is asked to carry falls under a grant, in the
/// broker's grammar: `*` one token, `>` a tail of one or more.
fn grants(pattern: &str, subject: &str) -> bool {
    let mut asked = subject.split('.');
    for token in pattern.split('.') {
        match (token, asked.next()) {
            (">", Some(_)) => return true,
            (_, None) => return false,
            ("*", Some(_)) => {}
            (literal, Some(said)) if literal == said => {}
            _ => return false,
        }
    }
    asked.next().is_none()
}

#[test]
fn the_grammar_the_jetstream_tests_read_grants_with() {
    assert!(grants(
        "$JS.API.>",
        "$JS.API.STREAM.DELETE.LAKE_WRITE_AHEAD"
    ));
    assert!(grants("$JS.API.STREAM.*.S", "$JS.API.STREAM.PURGE.S"));
    assert!(!grants("$JS.API.STREAM.*.S", "$JS.API.STREAM.MSG.DELETE.S"));
    assert!(!grants("$JS.API.STREAM.*.S", "$JS.API.STREAM.INFO.T"));
    assert!(!grants("$JS.ACK.S.>", "$JS.ACK.S"));
    assert!(grants("a.b", "a.b") && !grants("a.b", "a.b.c") && !grants("a.b.c", "a.b"));
}

/// Every JetStream call that reaches `stream`, short of a data plugin
/// reading back its own writes (contract v30, stage C): what every
/// credential is refused but the stream's owner, which is granted only the
/// calls it makes ([`owners_calls`]).
fn every_call_on(stream: &str) -> Vec<String> {
    let mut calls: Vec<String> = [
        "STREAM.CREATE",
        "STREAM.UPDATE",
        "STREAM.INFO",
        "STREAM.DELETE",
        "STREAM.PURGE",
        "STREAM.SNAPSHOT",
        "STREAM.RESTORE",
        "STREAM.MSG.GET",
        "STREAM.MSG.DELETE",
        "STREAM.LEADER.STEPDOWN",
        "STREAM.PEER.REMOVE",
        "ACCOUNT.STREAM.MOVE",
        "ACCOUNT.STREAM.CANCEL_MOVE",
        "CONSUMER.CREATE",
        "CONSUMER.NAMES",
        "CONSUMER.LIST",
        "DIRECT.GET",
    ]
    .iter()
    .map(|call| format!("$JS.API.{call}.{stream}"))
    .collect();
    for call in [
        "CONSUMER.CREATE",
        "CONSUMER.DURABLE.CREATE",
        "CONSUMER.INFO",
        "CONSUMER.DELETE",
        "CONSUMER.PAUSE",
        "CONSUMER.UNPIN",
        "CONSUMER.MSG.NEXT",
        "CONSUMER.LEADER.STEPDOWN",
    ] {
        calls.push(format!("$JS.API.{call}.{stream}.someone"));
    }
    calls.push(format!(
        "$JS.API.DIRECT.GET.{stream}.{}",
        write_ahead::subject("someone-else", "key")
    ));
    calls.push(format!("$JS.ACK.{stream}.someone.1.2.3.4.5"));
    calls.push(format!("$JS.FC.{stream}.someone.1"));
    calls
}

/// Of [`every_call_on`] its stream, the calls the stream's owner makes: the
/// analytics queue asks for and makes its stream (its consumer's calls name
/// `workers`, which no probe does); the lake's writer asks for, makes and
/// updates its stream, makes, asks, pulls from and lets go of its
/// reader, a consumer the server names, and reads a write by its sequence
/// (never by a subject: that call is a data plugin's, of its own).
fn owners_calls(stream: &str) -> Vec<String> {
    let mut calls = vec![
        format!("$JS.API.STREAM.INFO.{stream}"),
        format!("$JS.API.STREAM.CREATE.{stream}"),
    ];
    if stream == write_ahead::STREAM {
        calls.extend([
            format!("$JS.API.STREAM.UPDATE.{stream}"),
            format!("$JS.API.CONSUMER.CREATE.{stream}"),
            format!("$JS.API.CONSUMER.INFO.{stream}.someone"),
            format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.someone"),
            format!("$JS.API.CONSUMER.DELETE.{stream}.someone"),
            format!("$JS.API.DIRECT.GET.{stream}"),
        ]);
    }
    calls
}

/// The calls on no one stream: every stream's names, the account's, the
/// cluster's, and the key-value and object stores' subjects.
const ACCOUNT_WIDE: [&str; 10] = [
    "$JS.API.INFO",
    "$JS.API.STREAM.NAMES",
    "$JS.API.STREAM.LIST",
    "$JS.API.ACCOUNT.PURGE.$G",
    "$JS.API.META.LEADER.STEPDOWN",
    "$JS.API.SERVER.REMOVE",
    "$JS.API.STREAM.TEMPLATE.CREATE.any",
    "$JS.FC.any.any.1",
    "$KV.bucket.key",
    "$O.bucket.C.chunk",
];

/// Review C (2026-11-20), X1: every credential is in one account, so a grant
/// over JetStream's whole API reaches every stream in the deployment. No
/// credential holds JetStream's API or acknowledgements wholesale, nor any
/// call on another component's stream or on the account's; and none
/// subscribes to a JetStream subject at all, where it would hear other
/// clients' calls and could answer for the server.
#[test]
fn no_credential_reaches_jetstream_wholesale_or_another_components_stream() {
    // An instance of every role and every component the contract names.
    let contract = Contract::embedded();
    let mut instances: Vec<Instance> = contract
        .roles()
        .map(|name| {
            Instance::plugin(format!("{name}-1"), &[name])
                .with_datasets(vec!["dataset-1".to_string()])
        })
        .collect();
    instances.extend(
        contract
            .components()
            .map(|name| Instance::component(format!("{name}-1"), name)),
    );
    assert!(instances.len() > 10, "the roles were not read");
    let users = users(Contract::embedded(), &instances).expect("generates");
    // Each stream, and the one credential that may call on it.
    let owners = [
        (meridian_analytics::queue::STREAM, "analytics"),
        (write_ahead::STREAM, "runtime"),
    ];
    for user in &users {
        for wholesale in [
            "$JS.>",
            "$JS.API.>",
            "$JS.ACK.>",
            "$JS.FC.>",
            "$KV.>",
            "$O.>",
            ">",
        ] {
            assert!(
                !user.publish.iter().any(|s| s == wholesale),
                "{} publishes {wholesale}",
                user.user
            );
        }
        let heard: Vec<&String> = user
            .subscribe
            .iter()
            .filter(|s| s.starts_with("$JS") || s.as_str() == ">")
            .collect();
        assert!(heard.is_empty(), "{} subscribes to {heard:?}", user.user);
        for call in ACCOUNT_WIDE {
            assert!(
                !user.publish.iter().any(|grant| grants(grant, call)),
                "{} may call {call}",
                user.user
            );
        }
        for (stream, owner) in owners {
            let made = owners_calls(stream);
            for call in every_call_on(stream) {
                if user.user == owner && made.contains(&call) {
                    continue;
                }
                let by: Vec<&String> = user
                    .publish
                    .iter()
                    .filter(|grant| grants(grant, &call))
                    .collect();
                assert!(
                    by.is_empty(),
                    "{} may call {call} on {owner}'s stream, by {by:?}",
                    user.user
                );
            }
        }
    }
}

/// Review C (2026-11-20), X1: the analytics component's credential reaches
/// its units' stream (`meridian_analytics::queue`) by the calls it makes and
/// no others, and nothing of the lake's write-ahead stream. The calls, as
/// async-nats 0.47 spells them: `get_or_create_stream` asks the stream's
/// info and makes it when not found; `get_stream` asks its info;
/// `get_or_create_consumer` asks the consumer's info and makes it when not
/// found, by its durable name and no filter; `messages()` pulls, and asks the
/// consumer's info again on a reconnect; a unit is acknowledged on the
/// subject it was delivered with, `$JS.ACK.<stream>.<consumer>.` and five
/// counters (the broker's v1 form).
#[test]
fn analytics_reaches_its_own_queue_and_nothing_of_the_lakes_stream() {
    use meridian_analytics::queue::{CONSUMER, STREAM};
    assert_eq!((STREAM, CONSUMER), ("ANALYTICS_UNITS", "workers"));
    let users = users(Contract::embedded(), &[]).expect("generates");
    let analytics = user(&users, "analytics");
    let jetstream: Vec<&str> = analytics
        .publish
        .iter()
        .map(String::as_str)
        .filter(|s| s.starts_with("$JS"))
        .collect();
    assert_eq!(
        jetstream,
        vec![
            "$JS.API.STREAM.INFO.ANALYTICS_UNITS",
            "$JS.API.STREAM.CREATE.ANALYTICS_UNITS",
            "$JS.API.CONSUMER.INFO.ANALYTICS_UNITS.workers",
            "$JS.API.CONSUMER.CREATE.ANALYTICS_UNITS.workers",
            "$JS.API.CONSUMER.MSG.NEXT.ANALYTICS_UNITS.workers",
            "$JS.ACK.ANALYTICS_UNITS.workers.>",
        ]
    );
    for call in [
        "$JS.API.STREAM.INFO.ANALYTICS_UNITS",
        "$JS.API.STREAM.CREATE.ANALYTICS_UNITS",
        "$JS.API.CONSUMER.INFO.ANALYTICS_UNITS.workers",
        "$JS.API.CONSUMER.CREATE.ANALYTICS_UNITS.workers",
        "$JS.API.CONSUMER.MSG.NEXT.ANALYTICS_UNITS.workers",
        "$JS.ACK.ANALYTICS_UNITS.workers.1.17.17.1763600000000000000.0",
        // A unit put on the queue: the stream's subject, the component's own
        // topic.
        "platform.analytics.internal.compute-unit",
    ] {
        assert!(
            analytics.publish.iter().any(|grant| grants(grant, call)),
            "analytics is refused {call}, which its queue makes"
        );
    }
    for call in [
        "$JS.API.STREAM.DELETE.ANALYTICS_UNITS",
        "$JS.API.STREAM.PURGE.ANALYTICS_UNITS",
        "$JS.API.STREAM.UPDATE.ANALYTICS_UNITS",
        "$JS.API.CONSUMER.DELETE.ANALYTICS_UNITS.workers",
        "$JS.API.CONSUMER.CREATE.ANALYTICS_UNITS.another",
    ] {
        assert!(
            !analytics.publish.iter().any(|grant| grants(grant, call)),
            "analytics may call {call}, which its queue never makes"
        );
    }
    for call in every_call_on(write_ahead::STREAM)
        .into_iter()
        .chain([format!(
            "$JS.API.DIRECT.GET.{}.{}",
            write_ahead::STREAM,
            write_ahead::subject("truefx", "key")
        )])
    {
        assert!(
            !analytics.publish.iter().any(|grant| grants(grant, &call)),
            "analytics may call {call} on the lake's write-ahead stream"
        );
    }
}

/// The JetStream grants above are the calls async-nats 0.47 makes, read from
/// its source (review of #132, item 3): a bump of it must look at them again,
/// and this says so rather than a broker refusing a renamed call in `ha`.
#[test]
fn the_jetstream_grants_were_read_from_async_nats_0_47() {
    let lock = include_str!("../../../../Cargo.lock");
    let versions: Vec<&str> = lock
        .split("[[package]]")
        .filter(|package| package.contains("\nname = \"async-nats\"\n"))
        .filter_map(|package| package.lines().find(|l| l.starts_with("version = ")))
        .collect();
    assert_eq!(
        versions,
        vec!["version = \"0.47.0\""],
        "async-nats changed: read its JetStream calls again (context.rs, stream.rs, \
         consumer/pull.rs) against broker_tables::JETSTREAM, then update this"
    );
}

/// Every credential class the contract bundle gives `internal-rows`
/// (credential-classes.json) is granted, by the user its components connect
/// as, each internal row naming one of them: publish where the row names it
/// publisher or also granted, subscribe where subscriber or also granted.
/// The generator keeps a component on a row only where its class takes
/// internal rows ([`tables::INTERNAL`]), so a class that gains the grant --
/// the dashboard's and the launcher's, say -- fails here until [`users`]
/// grants it, rather than its rows being generated and never granted.
#[test]
fn every_class_the_bundle_gives_internal_rows_is_granted_them() {
    use std::collections::BTreeMap;
    let rows = |file: &str| -> Vec<serde_json::Value> {
        let read: serde_json::Value = serde_json::from_str(file).expect("parses");
        read["rows"].as_array().expect("has rows").clone()
    };
    let field = |row: &serde_json::Value, name: &str| -> String {
        row[name].as_str().expect(name).to_string()
    };
    let given: BTreeSet<(String, String)> = rows(include_str!(
        "../../../../deploy/contract/credential-classes.json"
    ))
    .iter()
    .filter(|row| row["grant"] == "internal-rows")
    .map(|row| (field(row, "credential"), field(row, "direction")))
    .collect();
    // Each component's class, as the generator reads it: a component holding
    // a credential of its own takes the `component` class's grants.
    let class_of: BTreeMap<String, String> =
        rows(include_str!("../../../../deploy/contract/components.json"))
            .iter()
            .map(|row| {
                let (component, credential) = (field(row, "component"), field(row, "credential"));
                let class = if credential == component {
                    "component".to_string()
                } else {
                    credential
                };
                (component, class)
            })
            .collect();
    let own = |class: &str| class == "component" || class == tables::RUNTIME_CREDENTIAL;
    // An instance of each component of any other class given internal rows,
    // which connects as that instance.
    let instances: Vec<Instance> = class_of
        .iter()
        .filter(|(_, class)| !own(class) && given.iter().any(|(given, _)| given == *class))
        .map(|(component, _)| Instance::Component {
            instance_id: format!("{component}-test-1"),
            component: component.clone(),
        })
        .collect();
    let users = users(Contract::embedded(), &instances).expect("generates");
    let user_of = |component: &str| -> &User {
        let name = match class_of[component].as_str() {
            "component" => component.to_string(),
            class if class == tables::RUNTIME_CREDENTIAL => class.to_string(),
            _ => format!("{component}-test-1"),
        };
        users
            .iter()
            .find(|user| user.user == name)
            .unwrap_or_else(|| panic!("{component} connects as {name}, which is no user"))
    };
    let named = |row: &tables::Internal, direction: &str| -> Vec<&'static str> {
        let column = if direction == "publish" {
            row.publisher
        } else {
            row.subscriber
        };
        column.iter().chain(row.also_granted).copied().collect()
    };

    let mut checked = BTreeSet::new();
    for (class, direction) in &given {
        for component in class_of
            .iter()
            .filter(|(_, of)| *of == class)
            .map(|(component, _)| component.as_str())
        {
            for row in tables::INTERNAL
                .iter()
                .filter(|row| named(row, direction).contains(&component))
            {
                let user = user_of(component);
                // A request row under the component's own name, heard from
                // any sender (M5 3.2, 4.3); an event as it is.
                let (held, granted) = match direction.as_str() {
                    "publish" if meridian_bus::routing::takes_tail(row.topic) => {
                        (&user.publish, asked_as(row.topic, component))
                    }
                    "publish" => (&user.publish, row.topic.to_string()),
                    _ if meridian_bus::routing::takes_tail(row.topic) => {
                        (&user.subscribe, heard(row.topic))
                    }
                    _ => (&user.subscribe, row.topic.to_string()),
                };
                assert!(
                    held.contains(&granted),
                    "{component}, of the class `{class}`, which the bundle gives internal \
                     rows, is not granted {direction} on {}, an internal row naming it, as \
                     the user {}",
                    row.topic,
                    user.user
                );
                checked.insert((component.to_string(), row.topic, direction.clone()));
            }
        }
    }
    // Every holder the generated rows name was checked: none is of a class
    // the bundle does not give internal rows.
    let holders: BTreeSet<(String, &str, String)> = tables::INTERNAL
        .iter()
        .flat_map(|row| {
            ["publish", "subscribe"]
                .into_iter()
                .flat_map(move |direction| {
                    named(row, direction).into_iter().map(move |component| {
                        (component.to_string(), row.topic, direction.to_string())
                    })
                })
        })
        .collect();
    assert_eq!(
        checked, holders,
        "the internal rows' holders, checked by class"
    );
}
