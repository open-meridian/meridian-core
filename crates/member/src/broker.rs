//! The broker's permissions, from the contract.
//!
//! Decision 010: a broker carries the bus, and what it enforces has to be the
//! same policy the sidecars enforce. Decision 020: that policy is the
//! contract's -- a role holds a topic exactly when the matrix names it, and a
//! component likewise -- compiled into this image as the sidecar's is, so the
//! two cannot disagree and nobody writes either down.
//!
//! It lives in the runtime image rather than in a script beside the chart
//! because a bundled broker has to generate its own configuration at start,
//! from the instances it was configured with. A chart that computed the same
//! thing in templates would be a second policy.
//!
//! One credential per plugin instance, never per role. Two plugins sharing a
//! role would otherwise publish as each other: the contract writes
//! `platform.custody.*.event.sync-status-reported`, and that `*` is the instance
//! segment, so a role-wide credential carries the right to speak as every
//! instance of it.

use std::collections::BTreeSet;

use meridian_bus::{inbox, sender::RUNTIME_COMPONENTS, write_ahead};
use meridian_grants::broker_tables as tables;
use meridian_grants::Contract;

/// Where a reply lands: each user's own inboxes, `_INBOX.<user>.`, which its
/// client makes its inboxes under (v31a, item 2; [`inbox`]). A caller hears
/// its own answers and no other's. Who else may publish into them, to answer
/// it, is [`answer_grants`]'s to say.
fn own_inbox(user: &str) -> String {
    inbox::grant(user)
}

/// Whether a component's own credential has an inbox: where it serves or
/// sends a request, or uses JetStream, whose answers land there. The broker's
/// alone does none (P-1 amendment 2), so it hears nothing and nobody
/// publishes into an inbox of its name.
fn has_inbox(contract: &Contract, component: &str) -> bool {
    contract.requests().any(|(asking, serving)| {
        asking
            .iter()
            .chain(serving)
            .any(|name| name.as_str() == component)
    }) || !jetstream_subjects(&[component]).is_empty()
}

/// What a credential is, for the inboxes it answers on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Answering {
    /// The runtime's credential, which answers every other.
    Runtime,
    /// A component's own credential, or a component instance's.
    Core,
    /// A plugin instance's, which answers none.
    Plugin,
}

/// Each request row's askers and answerers: the contract's own rows, and the
/// internal ones ([`tables::INTERNAL`]), where a component also granted the
/// row asks and never answers.
fn request_rows(contract: &Contract) -> impl Iterator<Item = (Vec<&str>, Vec<&str>)> {
    fn named(column: &[String]) -> Vec<&str> {
        column.iter().map(String::as_str).collect()
    }
    let public = contract
        .requests()
        .map(|(asking, serving)| (named(asking), named(serving)));
    let internal = tables::INTERNAL
        .iter()
        .filter(|row| meridian_bus::routing::request_row(row.topic).is_some())
        .map(|row| {
            (
                [row.publisher, row.also_granted].concat(),
                row.subscriber.to_vec(),
            )
        });
    public.chain(internal)
}

/// Each credential's publish, never subscribe, on the inboxes of those it
/// answers (v31a, item 2, as restated 2026-11-20; the proposal on answers
/// refused across a broker reload, option A, approved by consensus).
///
/// - A non-runtime core credential -- an own-credential component
///   (first-run, instrument, analytics) or a component instance (the
///   dashboard's, the launcher's) -- gets `_INBOX.<asker>.>` for every
///   credential the contract allows to send a request it serves: each
///   command or query row whose subscriber column names it, every
///   credential its publisher column names, the internal rows' among them
///   (the lake's shard raise at the book, say). From those columns alone,
///   never from the rendered grants: a component topic is granted publish
///   and subscribe alike, which would read every holder as answering every
///   other.
/// - The runtime's credential answers every one of them already, so it gets
///   every other credential's that has one: the lake's writer also answers a write it
///   took from the write-ahead stream on the inbox the write named (W10.4),
///   carried there by no request, and answers only an inbox of the instance
///   whose subject the write came on (`meridian_lake::write_ahead`).
/// - A plugin credential gets none: no plugin publishes into another's
///   inboxes.
///
/// So an answer never needs the broker's `allow_responses`, the one answer
/// it admits on a request's reply subject whatever the grants: a
/// configuration reload -- every plugin launch, removal and entitlement
/// change makes one -- registers each client's user again and forgets the
/// replies it was owed, and an answer it would admit leaves a reply entry
/// on the answering connection until it expires when it is never sent.
/// `allow_responses` stays, as the fallback ([`tables::ANSWERED_WITHIN`]): `ha`'s
/// brokers reload one after another. A standing rule, not an interim;
/// reply rights across a reload are an input to v32's accounts spike
/// (decision 12).
///
/// Subscribe stays each credential's own: only X hears `_INBOX.X.>`, and no
/// grant holds `_INBOX.>`. Called once every user is made, with the
/// instances they were made for, and again whenever one is added.
pub fn answer_grants(contract: &Contract, instances: &[Instance], users: &mut [User]) {
    // Each user's kind, and the contract's names it holds: the runtime its
    // components, a component its own name, a plugin instance its roles and
    // its sidecar's traffic. A user made for none of these answers nobody.
    let held: Vec<Option<(Answering, Vec<String>)>> = users
        .iter()
        .map(|user| {
            let user = user.user.as_str();
            if user == tables::RUNTIME_CREDENTIAL {
                return Some((
                    Answering::Runtime,
                    RUNTIME_COMPONENTS.map(String::from).to_vec(),
                ));
            }
            if tables::OWN_CREDENTIAL.contains(&user) {
                return Some((Answering::Core, vec![user.to_string()]));
            }
            match instances.iter().find(|instance| instance.id() == user)? {
                Instance::Plugin { roles, .. } => {
                    let mut names = roles.clone();
                    names.push("sidecar".to_string());
                    Some((Answering::Plugin, names))
                }
                Instance::Component { component, .. } => {
                    Some((Answering::Core, vec![component.clone()]))
                }
            }
        })
        .collect();
    let named = |index: usize, column: &[&str]| {
        held[index]
            .as_ref()
            .is_some_and(|(_, names)| names.iter().any(|name| column.contains(&name.as_str())))
    };
    let kind = |index: usize| held[index].as_ref().map(|(kind, _)| *kind);
    // Whom each core credential answers: by index into `users`.
    let mut askers: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); users.len()];
    for (asking, serving) in request_rows(contract) {
        let sending: Vec<usize> = (0..users.len())
            .filter(|&index| named(index, &asking))
            .collect();
        for responder in (0..users.len()).filter(|&index| named(index, &serving)) {
            if kind(responder) == Some(Answering::Core) {
                askers[responder].extend(&sending);
            }
        }
    }
    // None for a credential that hears no inbox ([`has_inbox`]).
    let inboxes: Vec<Option<String>> = users
        .iter()
        .map(|user| Some(own_inbox(&user.user)).filter(|own| user.subscribe.contains(own)))
        .collect();
    for (index, user) in users.iter_mut().enumerate() {
        let theirs = (0..inboxes.len()).filter(|&other| {
            other != index
                && match kind(index) {
                    Some(Answering::Runtime) => true,
                    Some(Answering::Core) => askers[index].contains(&other),
                    Some(Answering::Plugin) | None => false,
                }
        });
        // Each inbox once; [`rendered`] sorts every allow list.
        for inbox in theirs.filter_map(|other| inboxes[other].as_ref()) {
            if !user.publish.contains(inbox) {
                user.publish.push(inbox.clone());
            }
        }
    }
}

/// The segment a lake row's subject names its dataset by (W10.5; topics.md,
/// "Pattern"): the lake publishes on every dataset's, and a plugin subscribes
/// to the datasets it is entitled to alone (contract v18, W10.1).
const DATASET: &str = "{dataset}";

/// The segment an owner map entry's announcement names its scope by (bundle
/// 32.1): the entry's dataset, or its store where it is of none.
const SCOPE: &str = "{scope}";

/// A request row's grant in the six-token form (M5 4.1, 4.2): published
/// under `sender` alone -- the credential's own name, or for the runtime's
/// shared credential each of its components' (Q2, condition 1) -- to any
/// owner; heard from any sender, to any owner. Exact-length with `*`, never
/// `>`. A row whose own last token addressed its writer group is granted
/// without it, the owner segment carrying the group (4.3,
/// [`meridian_bus::routing::request_row`]). Every other row as it is.
fn sent_as(topic: String, sender: &str) -> String {
    match meridian_bus::routing::request_row(&topic) {
        Some(asked) => format!("{asked}.{sender}.*"),
        None => topic,
    }
}

/// [`sent_as`]'s subscribe side: every sender, every owner.
fn heard_from_any(topic: String) -> String {
    match meridian_bus::routing::request_row(&topic) {
        Some(asked) => format!("{asked}.*.*"),
        None => topic,
    }
}

/// The internal rows a credential holding `components` takes
/// ([`tables::INTERNAL`]): published where its rows name one of them as
/// publisher or also granted, subscribed where as subscriber or also
/// granted; a request row sent under `sender`, else each component's own
/// name. A component's own subjects -- its change log, a write handed to
/// its writer group, the analytics component's units -- which no plugin
/// holds, a plugin's credential and a sidecar's taking no internal row.
fn internal_subjects(components: &[&str], sender: Option<&str>) -> (Vec<String>, Vec<String>) {
    let holds = |names: &[&str]| names.iter().any(|name| components.contains(name));
    let (mut publish, mut subscribe) = (Vec::new(), Vec::new());
    for row in &tables::INTERNAL {
        for name in components
            .iter()
            .filter(|name| row.publisher.contains(name) || row.also_granted.contains(name))
        {
            let granted = sent_as(row.topic.to_string(), sender.unwrap_or(name));
            if !publish.contains(&granted) {
                publish.push(granted);
            }
        }
        if holds(row.subscriber) || holds(row.also_granted) {
            subscribe.push(heard_from_any(row.topic.to_string()));
        }
    }
    (publish, subscribe)
}

/// JetStream's API and acknowledgements a credential holding `components`
/// is granted ([`tables::JETSTREAM`]): each component's own stream's, and
/// only the calls it makes. Published alone, never subscribed: the server
/// answers each call on the caller's inbox and delivers a consumer's
/// messages there, so no client hears these subjects, and one that could
/// would hear other clients' calls and could answer for the server.
///
/// Every credential is in one account, so a grant over JetStream's whole API
/// is a grant over every stream in the deployment: the analytics component
/// holding `$JS.API.>` could delete or purge the lake's write-ahead stream
/// (review C, 2026-11-20, X1). So each grant names its stream. A data
/// plugin's credential publishes to the lake's stream's subjects of its own
/// instance alone ([`write_ahead::instance_subjects`]), in
/// [`permissions_entitled`].
fn jetstream_subjects(components: &[&str]) -> Vec<String> {
    tables::JETSTREAM
        .iter()
        .filter(|(component, _)| components.contains(component))
        .flat_map(|(_, subjects)| subjects.iter().map(|subject| subject.to_string()))
        .collect()
}

/// Why a component holds a credential of its own, as its user's note says.
fn own_credential_note(component: &str) -> String {
    match component {
        "first-run" => format!(
            "{component}, its own credential: \
             what the wizard seals reaches it and nothing else."
        ),
        _ => format!(
            "{component}, its own credential: \
             its own column in the contract, and nothing another component's holds."
        ),
    }
}

/// Something the broker admits by instance: a plugin's sidecar, holding a
/// set of roles, or a component with a credential of its own under an
/// instance name -- the dashboard, which is one (decisions/020).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Instance {
    Plugin {
        instance_id: String,
        roles: Vec<String>,
        /// The datasets it is entitled to (contract v18): the only dataset
        /// subjects it may subscribe to.
        datasets: Vec<String>,
        /// The datasets it declares and writes, whose owners it asks: with
        /// `datasets` and its roles' stores, the scopes of the owner map it
        /// may hear change (bundle 32.1). No right on a dataset's own rows.
        declared: Vec<String>,
    },
    Component {
        instance_id: String,
        component: String,
    },
}

impl Instance {
    pub fn plugin(instance_id: impl Into<String>, roles: &[&str]) -> Self {
        Instance::Plugin {
            instance_id: instance_id.into(),
            roles: roles.iter().map(|role| role.to_string()).collect(),
            datasets: Vec::new(),
            declared: Vec::new(),
        }
    }

    /// The same plugin, entitled to these datasets.
    pub fn with_datasets(mut self, entitled: Vec<String>) -> Self {
        if let Instance::Plugin { datasets, .. } = &mut self {
            *datasets = entitled;
        }
        self
    }

    /// The same plugin, declaring these datasets.
    pub fn with_declared(mut self, its_own: Vec<String>) -> Self {
        if let Instance::Plugin { declared, .. } = &mut self {
            *declared = its_own;
        }
        self
    }

    pub fn component(instance_id: impl Into<String>, component: impl Into<String>) -> Self {
        Instance::Component {
            instance_id: instance_id.into(),
            component: component.into(),
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Instance::Plugin { instance_id, .. } | Instance::Component { instance_id, .. } => {
                instance_id
            }
        }
    }
}

/// Where the broker finds a user's password. Neither puts one in the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Password {
    /// An environment variable the broker reads at start: the components and
    /// the plugins the chart runs, whose passwords the chart made.
    Env(String),
    /// A bcrypt hash of it, which the broker checks a password against: a
    /// plugin launched after the broker started, whose password reached the
    /// broker's environment too late to be read from there
    /// (spec/the-local-plugin-registry, decision 3).
    Bcrypt(String),
}

/// One user the broker admits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct User {
    pub user: String,
    pub password: Password,
    pub publish: Vec<String>,
    pub subscribe: Vec<String>,
    pub note: String,
}

/// Our pattern in the broker's grammar.
///
/// `*` is one segment in both. `**` is a tail of one or more, which is `>`,
/// and the grammar already restricts it to the tail, so this cannot produce a
/// subject meaning something else.
///
/// A placeholder still in it is refused: the broker reads `{...}` as the
/// segment's own letters, so the grant would be of a subject nobody sends.
fn subject(pattern: &str) -> Result<String, String> {
    if pattern.contains(['{', '}']) {
        return Err(format!(
            "`{pattern}` holds a placeholder no value is known for here"
        ));
    }
    if pattern == "**" {
        return Ok(">".to_string());
    }
    Ok(match pattern.strip_suffix(".**") {
        Some(head) => format!("{head}.>"),
        None => pattern.to_string(),
    })
}

/// [`subject`], on every dataset's and every scope's: a component's.
fn on_every(pattern: &str) -> Result<String, String> {
    subject(&pattern.replace(DATASET, "*").replace(SCOPE, "*"))
}

/// The subjects of a row a plugin hears: a row naming a dataset on each it is
/// entitled to, one naming a scope on each scope it asks by, and on no other.
fn on_its_own(
    pattern: &str,
    datasets: &[String],
    scopes: &BTreeSet<&str>,
) -> Result<Vec<String>, String> {
    let on = |placeholder: &str, values: &mut dyn Iterator<Item = &str>| {
        values
            .filter(|value| dataset_reads(value))
            .map(|value| subject(&pattern.replace(placeholder, value)))
            .collect()
    };
    if pattern.contains(DATASET) {
        return on(DATASET, &mut datasets.iter().map(String::as_str));
    }
    if pattern.contains(SCOPE) {
        return on(SCOPE, &mut scopes.iter().copied());
    }
    Ok(vec![subject(pattern)?])
}

/// The instance's own version of a topic it publishes.
///
/// Two conditions, the second learned by getting it wrong: the domain must be
/// one of the instance's own roles. A dashboard subscribes to
/// `platform.custody.*.event.sync-status-reported` to hear every connector, and
/// rewriting that to its own identifier leaves it subscribed to a topic nobody
/// publishes. You may speak only as yourself; you may listen to everyone your
/// grants allow.
fn scoped(pattern: &str, instance_id: &str, roles: &[String]) -> String {
    let segments: Vec<&str> = pattern.split('.').collect();
    if segments.len() == 5 && segments[2] == "*" && roles.iter().any(|role| role == segments[1]) {
        return format!(
            "{}.{}.{}.{}.{}",
            segments[0], segments[1], instance_id, segments[3], segments[4]
        );
    }
    pattern.to_string()
}

/// A component's topics, in the broker's grammar: each request it sends
/// under its own name, or `sender` where its credential is an instance's.
fn component_subjects(
    contract: &Contract,
    names: &[&str],
    sender: Option<&str>,
) -> Result<(Vec<String>, Vec<String>), String> {
    let mut publish = BTreeSet::new();
    let mut subscribe = BTreeSet::new();
    for name in names {
        let grants = contract.component(name);
        let named = sender.unwrap_or(name);
        for topic in &grants.publish {
            publish.insert(sent_as(on_every(topic)?, named));
        }
        for topic in &grants.subscribe {
            subscribe.insert(heard_from_any(on_every(topic)?));
        }
    }
    Ok((
        publish.into_iter().collect(),
        subscribe.into_iter().collect(),
    ))
}

/// What one plugin instance may publish and subscribe to: its roles' topics,
/// with what it publishes in its own domains narrowed to itself, and every
/// sidecar's own traffic -- asking for its configuration and access,
/// reporting its plugin -- which is the sidecar's rather than the plugin's
/// and which every plugin credential carries (topics.md, Config).
pub fn permissions_for(
    contract: &Contract,
    roles: &[String],
    instance_id: &str,
) -> Result<(Vec<String>, Vec<String>), String> {
    permissions_entitled(contract, roles, instance_id, &[], &[])
}

/// [`permissions_for`], with the datasets the instance is entitled to
/// (contract v18, W10.1): a row naming a dataset in its topic is granted on
/// each of those datasets' subjects, and on no other. And with those it
/// declares: a row naming a scope is granted on each scope the conductor
/// answers it the owner map for -- the stores its roles ask, the lake always,
/// and both kinds of dataset -- and on no other.
pub fn permissions_entitled(
    contract: &Contract,
    roles: &[String],
    instance_id: &str,
    datasets: &[String],
    declared: &[String],
) -> Result<(Vec<String>, Vec<String>), String> {
    let granted = contract.grants_for(roles)?;
    let sidecar = contract.component("sidecar");
    let mut publish = BTreeSet::new();
    let mut subscribe = BTreeSet::new();
    for topic in granted.publish.iter().chain(&sidecar.publish) {
        publish.insert(sent_as(
            subject(&scoped(topic, instance_id, roles))?,
            instance_id,
        ));
    }
    // A data plugin's rows go by the lake's write-ahead stream in `ha`: on
    // its own instance's subjects alone, so it writes no other's datasets.
    if roles.iter().any(|role| role == "data") && dataset_reads(instance_id) {
        publish.insert(write_ahead::instance_subjects(instance_id));
        // And the last write of each of its own datasets read back from the
        // stream, by subject, as a restarted sidecar goes on with its chain
        // (contract v30, stage C): its own instance's subjects alone.
        publish.insert(format!(
            "$JS.API.DIRECT.GET.{}.{}",
            write_ahead::STREAM,
            write_ahead::instance_subjects(instance_id)
        ));
    }
    let mut scopes: BTreeSet<&str> = meridian_grants::role_stores(roles);
    scopes.extend(datasets.iter().chain(declared).map(String::as_str));
    for topic in granted.subscribe.iter().chain(&sidecar.subscribe) {
        subscribe.extend(
            on_its_own(topic, datasets, &scopes)?
                .into_iter()
                .map(heard_from_any),
        );
    }
    Ok((
        publish.into_iter().collect(),
        subscribe.into_iter().collect(),
    ))
}

/// Whether a dataset's ID can stand in a subject: one segment, no wildcard
/// and no space.
fn dataset_reads(dataset: &str) -> bool {
    !dataset.is_empty()
        && dataset
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'.' | b'*' | b'>'))
}

fn variable(user: &str) -> String {
    format!("MERIDIAN_NATS_{}", user.to_uppercase().replace('-', "_"))
}

/// Every user this deployment's broker admits; [`rendered`] writes them by
/// name.
///
/// Refuses an instance launched with a name that is not a role, or as a name
/// that is not one of the deployment's components: said here, where the
/// broker is configured, rather than as a connector that connects and is
/// refused every topic.
pub fn users(contract: &Contract, instances: &[Instance]) -> Result<Vec<User>, String> {
    let mut users = Vec::new();

    for component in tables::OWN_CREDENTIAL {
        let (mut publish, mut subscribe) = component_subjects(contract, &[component], None)?;
        if publish.is_empty() && subscribe.is_empty() {
            continue;
        }
        let (internal_published, internal_subscribed) = internal_subjects(&[component], None);
        publish.extend(internal_published);
        subscribe.extend(internal_subscribed);
        publish.extend(jetstream_subjects(&[component]));
        if has_inbox(contract, component) {
            publish.push(own_inbox(component));
            subscribe.push(own_inbox(component));
        }
        users.push(User {
            user: component.to_string(),
            password: Password::Env(variable(component)),
            publish,
            subscribe,
            note: own_credential_note(component),
        });
    }

    // INTERIM(v32): the runtime's shared credential may send a request under any of its four components' sender segments (lake, bor, conductor, street), so a store's sender check does not hold between those four, and it may name any client and scope on the analytics relay, until v32.8 splits the credential (M5 3.2)
    let runtime = tables::RUNTIME_CREDENTIAL;
    let (mut publish, mut subscribe) = component_subjects(contract, &RUNTIME_COMPONENTS, None)?;
    let (internal_published, internal_subscribed) = internal_subjects(&RUNTIME_COMPONENTS, None);
    publish.extend(internal_published);
    subscribe.extend(internal_subscribed);
    publish.extend(jetstream_subjects(&RUNTIME_COMPONENTS));
    publish.push(own_inbox(runtime));
    subscribe.push(own_inbox(runtime));
    users.push(User {
        user: runtime.to_string(),
        password: Password::Env(variable(runtime)),
        publish,
        subscribe,
        note: "The runtime's components, from the contract's own columns.".to_string(),
    });

    for instance in instances {
        users.push(instance_user(
            contract,
            instance,
            Password::Env(variable(instance.id())),
        )?);
    }
    answer_grants(contract, instances, &mut users);

    Ok(users)
}

/// One instance's user: a plugin's roles' topics, or a component's own.
pub fn instance_user(
    contract: &Contract,
    instance: &Instance,
    password: Password,
) -> Result<User, String> {
    let (mut publish, mut subscribe, note) = match instance {
        Instance::Plugin {
            instance_id,
            roles,
            datasets,
            declared,
        } => {
            let (publish, subscribe) =
                permissions_entitled(contract, roles, instance_id, datasets, declared)
                    .map_err(|refusal| format!("{instance_id} is launched with {refusal}"))?;
            let held = if roles.is_empty() {
                "no role, so no topics but its sidecar's own".to_string()
            } else {
                roles.join(", ")
            };
            (
                publish,
                subscribe,
                format!("{instance_id}, launched as {held}"),
            )
        }
        Instance::Component {
            instance_id,
            component,
        } => {
            if !contract.is_component(component) {
                return Err(format!(
                    "{instance_id} is configured as the component `{component}`, which the \
                     contract does not have"
                ));
            }
            let (mut publish, mut subscribe) =
                component_subjects(contract, &[component], Some(instance_id))?;
            // Its component's internal rows, as the `component-instance`
            // class's internal-rows rule says (contract 32, row 28): a
            // dashboard replica's own row; the launcher has none. A request
            // row among them is sent under the instance's own name.
            let (internal_published, internal_subscribed) =
                internal_subjects(&[component.as_str()], Some(instance_id));
            publish.extend(internal_published);
            subscribe.extend(internal_subscribed);
            (
                publish,
                subscribe,
                format!("{instance_id}, the {component} component, with its own credential"),
            )
        }
    };
    publish.push(own_inbox(instance.id()));
    subscribe.push(own_inbox(instance.id()));
    Ok(User {
        user: instance.id().to_string(),
        password,
        publish,
        subscribe,
        note,
    })
}

/// The users, as the broker's own configuration, in one order: users by
/// name, and each allow list sorted with each subject once. The broker reads
/// an allow list as a set, so the order says nothing; it is the one a file
/// built from the contract alone can have, with no order of anybody's kept
/// beside it.
pub fn rendered(header: &str, users: &[User]) -> String {
    let mut users: Vec<&User> = users.iter().collect();
    users.sort_by(|a, b| a.user.cmp(&b.user));
    let mut out = String::from(header);
    out.push_str("\nauthorization {\n  users = [\n");
    for user in users {
        out.push_str(&format!("    # {}\n", user.note));
        out.push_str(&format!(
            "    {{ user: {}, password: {}, permissions: {{ publish: {}, \
             subscribe: {}, allow_responses: {{ max: 1, expires: \"{}s\" }} }} }}\n",
            user.user,
            match &user.password {
                Password::Env(variable) => format!("${variable}"),
                // Quoted, so the `$` a hash begins with is not read as a
                // variable.
                Password::Bcrypt(hash) => format!("\"{hash}\""),
            },
            side(&user.publish),
            side(&user.subscribe),
            tables::ANSWERED_WITHIN.as_secs(),
        ));
    }
    out.push_str("  ]\n}\n");
    out
}

/// One side of a user's permissions. Nothing granted is written as
/// everything denied: the server reads an empty allow list as no limit at
/// all, so `allow: []` would grant every subject.
fn side(subjects: &[String]) -> String {
    if subjects.is_empty() {
        return "{ deny: [\">\"] }".to_string();
    }
    format!("{{ allow: {} }}", list(subjects))
}

/// A subject list, spelled as the broker's own examples do: sorted, each
/// subject once.
fn list(subjects: &[String]) -> String {
    let quoted: Vec<String> = subjects
        .iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|subject| format!("\"{subject}\""))
        .collect();
    format!("[{}]", quoted.join(", "))
}

#[cfg(test)]
#[path = "broker/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "broker/scopes.rs"]
mod scopes;

#[cfg(test)]
#[path = "broker/stores.rs"]
mod stores;

#[cfg(test)]
#[path = "broker/rows_32.rs"]
mod rows_32;

#[cfg(test)]
#[path = "broker/internal_rows.rs"]
mod internal_rows;
