//! What a plugin is allowed to do, from the contract (decisions/020).
//!
//! Grants are patterns, not topics, because a connector publishing on its own
//! instance-scoped topic would otherwise need a grant minted per instance.
//!
//! A plugin's grants are never written by anybody. It holds one or more roles
//! from a fixed list, and a role holds a topic exactly when the contract
//! names it as that topic's publisher or subscriber. The contract is
//! meridian-schema's published bundle at the workspace's pin, vendored into
//! `deploy/contract/` (`make codegen`, held there by `make check-contract`):
//! its topics, who publishes and subscribes to what; its components; and,
//! beside it from boundaries/, each operation's kind and the role list. They
//! are compiled in here, so the grants a sidecar enforces are the ones the
//! runtime was built against, with no file a deployment could forget to
//! mount or edit to disagree.
//!
//! People are not here. What a person may do through a plugin is their access
//! groups', at a level on each of its roles (W6.7, decisions/026, 033), and
//! grants nothing on the bus: the sidecar admits a person's command by the
//! role whose grants hold its topic ([`Contract::roles_granting`]).

use std::collections::BTreeSet;
use std::sync::OnceLock;

use meridian_bus::topic;
use serde::{Deserialize, Serialize};

/// The patterns one role may publish on and subscribe to.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Grants {
    #[serde(default)]
    pub publish: Vec<String>,
    #[serde(default)]
    pub subscribe: Vec<String>,
}

impl Grants {
    /// May this plugin publish on `topic`?
    ///
    /// Any matching pattern is enough. Grants are additive by
    /// construction, so there is no deny pattern to check afterwards.
    pub fn may_publish(&self, topic: &str) -> bool {
        self.publish.iter().any(|p| topic::matches(p, topic))
    }

    /// May this plugin subscribe to `pattern`?
    ///
    /// The grant is the widest pattern allowed, so the request must be no wider
    /// than it. Narrowing is always fine; widening never is. Checking the
    /// request by simply matching it against the grant would be wrong in one
    /// direction: a plugin granted one instance's topics could ask for every
    /// instance's, and each concrete topic the wildcard later delivered would
    /// still match the grant.
    pub fn may_subscribe(&self, pattern: &str) -> bool {
        self.subscribe
            .iter()
            .any(|granted| covers(granted, pattern))
    }
}

/// Does `grant` permit everything `request` would deliver?
///
/// Three cases, and the third is the one that matters:
///
/// - identical patterns permit each other
/// - a concrete request is permitted when the grant matches it
/// - a wildcard request is permitted only by a grant at least as wide, which in
///   this grammar means a grant ending in `**` whose literal prefix the request
///   shares
fn covers(grant: &str, request: &str) -> bool {
    if grant == request {
        return true;
    }
    if !request.contains('*') {
        return topic::matches(grant, request);
    }
    match grant.strip_suffix(".**") {
        // The trailing dot matters: without it `platform.street.**` would
        // appear to cover `platform.streetish.*`.
        Some(prefix) => request.starts_with(&format!("{prefix}.")),
        None => false,
    }
}

/// The contract's topic rows and role list.
#[derive(Debug, Clone, Default)]
pub struct Contract {
    rows: Vec<Row>,
    roles: BTreeSet<String>,
    components: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    /// With `*` for an instance segment, as the grant grammar has it.
    topic: String,
    /// `command`, `query` or `event`. A command or a query is a request,
    /// which its subscriber answers on the asker's inbox; an event is
    /// answered by nobody.
    kind: String,
    publishers: Vec<String>,
    subscribers: Vec<String>,
}

impl Row {
    fn request(&self) -> bool {
        matches!(self.kind.as_str(), "command" | "query")
    }
}

const TOPICS: &str = include_str!("../../../deploy/contract/topics.json");
const COMPONENTS: &str = include_str!("../../../deploy/contract/components.json");
const OPERATIONS: &str = include_str!("../../../deploy/contract/boundaries/operations.json");
const ROLES: &str = include_str!("../../../deploy/contract/boundaries/roles.json");

/// The published files' fields the grants are read from; the rest of each
/// is left unread.
#[derive(Deserialize)]
struct Published<T> {
    rows: Vec<T>,
}

#[derive(Deserialize)]
struct PublishedTopic {
    topic: String,
    subject_form: String,
    /// On a topic no operation is on; an operation's topic takes its kind.
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    publisher: Vec<String>,
    #[serde(default)]
    subscriber: Vec<String>,
}

#[derive(Deserialize)]
struct PublishedComponent {
    component: String,
}

#[derive(Deserialize)]
struct PublishedOperations {
    operations: Vec<PublishedOperation>,
}

#[derive(Deserialize)]
struct PublishedOperation {
    #[serde(default)]
    topic: Option<String>,
    kind: String,
}

#[derive(Deserialize)]
struct PublishedRoles {
    roles: Vec<PublishedRole>,
}

#[derive(Deserialize)]
struct PublishedRole {
    name: String,
}

fn lines(file: &str) -> impl Iterator<Item = Vec<&str>> {
    file.lines()
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
        .skip(1)
        .map(|line| line.split('\t').collect())
}

impl Contract {
    /// The contract this runtime was built against.
    pub fn embedded() -> &'static Contract {
        static EMBEDDED: OnceLock<Contract> = OnceLock::new();
        EMBEDDED.get_or_init(|| {
            Contract::from_published(TOPICS, COMPONENTS, OPERATIONS, ROLES)
                .expect("the contract compiled into this runtime reads")
        })
    }

    /// A contract from meridian-schema's published files: the bundle's
    /// `topics.json` and `components.json`, and boundaries/
    /// `operations.json` and `roles.json`. A topic's row is every row but
    /// an internal one, its `{instance}` segment written `*`; its kind is
    /// the row's own or else its operation's. Rows are kept in topic order.
    pub fn from_published(
        topics: &str,
        components: &str,
        operations: &str,
        roles: &str,
    ) -> Result<Contract, String> {
        let topics: Published<PublishedTopic> =
            serde_json::from_str(topics).map_err(|e| format!("topics.json: {e}"))?;
        let components: Published<PublishedComponent> =
            serde_json::from_str(components).map_err(|e| format!("components.json: {e}"))?;
        let operations: PublishedOperations =
            serde_json::from_str(operations).map_err(|e| format!("operations.json: {e}"))?;
        let roles: PublishedRoles =
            serde_json::from_str(roles).map_err(|e| format!("roles.json: {e}"))?;
        let mut kinds = std::collections::BTreeMap::new();
        for operation in operations.operations {
            let Some(topic) = operation.topic.filter(|topic| !topic.is_empty()) else {
                continue;
            };
            if let Some(other) = kinds.insert(topic.clone(), operation.kind.clone()) {
                if other != operation.kind {
                    return Err(format!(
                        "operations.json: {topic} is a {other} and a {}",
                        operation.kind
                    ));
                }
            }
        }
        let mut contract = Contract {
            roles: roles.roles.into_iter().map(|role| role.name).collect(),
            components: components
                .rows
                .into_iter()
                .map(|row| row.component)
                .collect(),
            ..Contract::default()
        };
        for row in topics.rows {
            if row.subject_form == "internal" {
                continue;
            }
            let Some(kind) = row.kind.or_else(|| kinds.get(&row.topic).cloned()) else {
                return Err(format!(
                    "topics.json: {} has no kind, and no operation is on it",
                    row.topic
                ));
            };
            contract.rows.push(Row {
                topic: row.topic.replace("{instance}", "*"),
                kind,
                publishers: row.publisher,
                subscribers: row.subscriber,
            });
        }
        contract.rows.sort_by(|a, b| a.topic.cmp(&b.topic));
        Ok(contract)
    }

    /// For tests: a contract from literal rows, a topic table
    /// (`topic`, `kind`, `publisher`, `subscriber`, tab-separated, names
    /// comma-separated) and a name list (`name`, `role` or `component`).
    /// The runtime reads only the published contract ([`Self::embedded`]).
    #[doc(hidden)]
    pub fn parse(topics: &str, roles: &str) -> Result<Contract, String> {
        let mut contract = Contract::default();
        for columns in lines(roles) {
            match columns[..] {
                [name, "role"] => contract.roles.insert(name.to_string()),
                [name, "component"] => contract.components.insert(name.to_string()),
                _ => {
                    return Err(format!(
                        "a role list line is not a name and a kind: {columns:?}"
                    ))
                }
            };
        }
        for columns in lines(topics) {
            let [topic, kind, publishers, subscribers] = columns[..] else {
                return Err(format!("a topic line is not four columns: {columns:?}"));
            };
            let names = |column: &str| -> Vec<String> {
                column
                    .split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(String::from)
                    .collect()
            };
            contract.rows.push(Row {
                topic: topic.to_string(),
                kind: kind.to_string(),
                publishers: names(publishers),
                subscribers: names(subscribers),
            });
        }
        Ok(contract)
    }

    /// The names a plugin may hold as roles.
    pub fn roles(&self) -> impl Iterator<Item = &str> {
        self.roles.iter().map(String::as_str)
    }

    /// The deployment's own components' names.
    pub fn components(&self) -> impl Iterator<Item = &str> {
        self.components.iter().map(String::as_str)
    }

    /// Every row's topic, in order, with `*` for an instance segment.
    pub fn topics(&self) -> impl Iterator<Item = &str> {
        self.rows.iter().map(|row| row.topic.as_str())
    }

    /// A row's kind -- `command`, `query` or `event` -- by its topic as
    /// [`Self::topics`] gives it.
    pub fn kind(&self, topic: &str) -> Option<&str> {
        self.rows
            .iter()
            .find(|row| row.topic == topic)
            .map(|row| row.kind.as_str())
    }

    pub fn is_role(&self, name: &str) -> bool {
        self.roles.contains(name)
    }

    pub fn is_component(&self, name: &str) -> bool {
        self.components.contains(name)
    }

    /// Everything the rows naming any of `names` give them.
    fn named(&self, names: &[&str]) -> Grants {
        let mut publish = BTreeSet::new();
        let mut subscribe = BTreeSet::new();
        for row in &self.rows {
            if row
                .publishers
                .iter()
                .any(|name| names.contains(&name.as_str()))
            {
                publish.insert(row.topic.clone());
            }
            if row
                .subscribers
                .iter()
                .any(|name| names.contains(&name.as_str()))
            {
                subscribe.insert(row.topic.clone());
            }
        }
        Grants {
            publish: publish.into_iter().collect(),
            subscribe: subscribe.into_iter().collect(),
        }
    }

    /// A plugin's grants: the union of its roles'. Refused for a name that is
    /// not a role -- a component's, or one misspelt -- rather than granted
    /// nothing, which would admit it quietly with no bus and nobody the wiser.
    /// No roles at all is a plugin admitted with no topics.
    pub fn grants_for(&self, roles: &[String]) -> Result<Grants, String> {
        // A role renamed at contract v20 is read by its new name for one
        // revision: a launch or a version recorded before the rename.
        let roles = &meridian_domain::roles_now(roles);
        if let Some(stranger) = roles.iter().find(|role| !self.is_role(role)) {
            return Err(if self.is_component(stranger) {
                format!("`{stranger}` is one of the deployment's own components, not a role a plugin may hold")
            } else {
                format!(
                    "`{stranger}` is not a role; the roles are {}",
                    self.roles.iter().cloned().collect::<Vec<_>>().join(", ")
                )
            });
        }
        let names: Vec<&str> = roles.iter().map(String::as_str).collect();
        Ok(self.named(&names))
    }

    /// Each request row's askers and answerers, as its publisher and
    /// subscriber columns name them: who may send a command or a query, and
    /// who serves it. Events are left out, as nobody answers one.
    pub fn requests(&self) -> impl Iterator<Item = (&[String], &[String])> {
        self.rows
            .iter()
            .filter(|row| row.request())
            .map(|row| (row.publishers.as_slice(), row.subscribers.as_slice()))
    }

    /// A component's own rows. `sidecar` is every sidecar's. Given a role's
    /// name, the rows naming that role as written: no renamed role read and
    /// none refused, as [`Self::grants_for`] does.
    pub fn component(&self, name: &str) -> Grants {
        self.named(&[name])
    }

    /// Which of a plugin's `roles` hold `topic` to publish among their
    /// generated grants (decisions/033, point 3; W4.9): the roles a command
    /// sent for a person is admitted by, as the plugin names none. A row
    /// several roles hold returns each of them, in the plugin's order.
    pub fn roles_granting(&self, roles: &[String], topic: &str) -> Vec<String> {
        roles
            .iter()
            .filter(|role| self.named(&[role.as_str()]).may_publish(topic))
            .cloned()
            .collect()
    }

    /// Which of a plugin's `roles` hear `topic` among their generated grants:
    /// what a directed row is held to (contract v22, matrix/directed.tsv),
    /// each role that hears it by its own rule.
    pub fn roles_hearing(&self, roles: &[String], topic: &str) -> Vec<String> {
        roles
            .iter()
            .filter(|role| self.named(&[role.as_str()]).may_subscribe(topic))
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOPICS: &str = "\
# a header comment
topic\tkind\tpublisher\tsubscriber
platform.street.command.record-holding\tcommand\tcustody\tstreet
platform.custody.*.event.sync-status\tevent\tcustody\tdashboard
platform.street.query.list-positions\tquery\treporting,dashboard\tstreet
platform.street.event.position-updated\tevent\tstreet\treporting
platform.config.query.plugin-configuration\tquery\tsidecar\tconductor
";
    const ROLES: &str = "name\tkind\ncustody\trole\noms\trole\nreporting\trole\nstreet\tcomponent\nsidecar\tcomponent\n";

    fn contract() -> Contract {
        Contract::parse(TOPICS, ROLES).unwrap()
    }

    fn roles(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn a_role_holds_exactly_the_rows_naming_it() {
        let g = contract().grants_for(&roles(&["custody"])).unwrap();
        assert!(g.may_publish("platform.street.command.record-holding"));
        assert!(g.may_publish("platform.custody.snaptrade-1.event.sync-status"));
        assert!(!g.may_publish("platform.street.query.list-positions"));
        assert!(!g.may_subscribe("platform.street.event.position-updated"));
    }

    #[test]
    fn several_roles_hold_the_union_of_theirs() {
        let g = contract()
            .grants_for(&roles(&["custody", "reporting"]))
            .unwrap();
        assert!(g.may_publish("platform.street.command.record-holding"));
        assert!(g.may_publish("platform.street.query.list-positions"));
        assert!(g.may_subscribe("platform.street.event.position-updated"));
    }

    #[test]
    fn a_role_no_row_names_holds_nothing_and_so_does_no_role() {
        let oms = contract().grants_for(&roles(&["oms"])).unwrap();
        assert!(oms.publish.is_empty() && oms.subscribe.is_empty());
        let none = contract().grants_for(&[]).unwrap();
        assert!(none.publish.is_empty() && none.subscribe.is_empty());
    }

    #[test]
    fn a_name_that_is_not_a_role_is_refused_not_granted_nothing() {
        let misspelt = contract().grants_for(&roles(&["custdy"])).unwrap_err();
        assert!(misspelt.contains("not a role"), "{misspelt}");
        let component = contract()
            .grants_for(&roles(&["custody", "street"]))
            .unwrap_err();
        assert!(component.contains("components"), "{component}");
    }

    #[test]
    fn a_component_holds_its_own_rows() {
        let street = contract().component("street");
        assert!(street.may_publish("platform.street.event.position-updated"));
        assert!(street.may_subscribe("platform.street.command.record-holding"));
        let sidecar = contract().component("sidecar");
        assert_eq!(
            sidecar.publish,
            vec!["platform.config.query.plugin-configuration"]
        );
    }

    #[test]
    fn the_compiled_in_contract_gives_custody_what_w2_names() {
        // Against the contract this runtime was built with, so a revision of
        // it that took custody's holdings rows away fails here first.
        let custody = Contract::embedded()
            .grants_for(&roles(&["custody"]))
            .unwrap();
        assert!(custody.may_publish("platform.street.command.record-holding"));
        assert!(custody.may_publish("platform.street.command.record-statement"));
        assert!(Contract::embedded().is_component("dashboard"));
        assert!(
            !Contract::embedded().is_role("admin"),
            "decisions/020: admin is no role"
        );
    }

    #[test]
    fn the_eight_roles_that_read_the_lake_read_the_source_priorities_and_data_does_not() {
        // Contract v30 (W10.2; ruling 454; step 3c's question 7): reporting,
        // portfolio, compliance, signal, ems, oms, operations and
        // servicing ask ListSourcePriorities, not data; setting one stays
        // the dashboard's.
        let topic = "platform.lake.query.list-source-priorities";
        for role in [
            "reporting",
            "portfolio",
            "compliance",
            "signal",
            "ems",
            "oms",
            "operations",
            "servicing",
        ] {
            let grants = Contract::embedded().grants_for(&roles(&[role])).unwrap();
            assert!(grants.may_publish(topic), "{role}");
            assert!(
                !grants.may_publish("platform.lake.command.set-source-priority"),
                "{role}"
            );
        }
        let data = Contract::embedded().grants_for(&roles(&["data"])).unwrap();
        assert!(!data.may_publish(topic));
    }

    #[test]
    fn the_compiled_in_contract_admits_a_re_resolution_from_custody_heard_by_operations() {
        // Contract v15 (W2.15, W2.16): custody re-resolves a recorded
        // activity, the street keeps it, and operations hears it; a plugin
        // holding both is admitted it by custody alone.
        let contract = Contract::embedded();
        let custody = contract.grants_for(&roles(&["custody"])).unwrap();
        let operations = contract.grants_for(&roles(&["operations"])).unwrap();
        assert!(custody.may_publish("platform.street.command.re-resolve-activity"));
        assert!(!operations.may_publish("platform.street.command.re-resolve-activity"));
        assert!(operations.may_subscribe("platform.street.event.activity-re-resolved"));
        assert!(!custody.may_subscribe("platform.street.event.activity-re-resolved"));
        assert_eq!(
            contract.roles_granting(
                &roles(&["custody", "operations"]),
                "platform.street.command.re-resolve-activity"
            ),
            ["custody"]
        );
        let street = contract.component("street");
        assert!(street.may_subscribe("platform.street.command.re-resolve-activity"));
        assert!(street.may_publish("platform.street.event.activity-re-resolved"));
    }

    #[test]
    fn the_roles_granting_a_topic_are_each_role_holding_it() {
        const TWO: &str = "\
topic\tkind\tpublisher\tsubscriber
platform.street.command.record-holding\tcommand\tcustody\tstreet
platform.book.command.record-break\tcommand\toperations\tbook
platform.config.command.file-ticket\tcommand\tcustody,operations\tdashboard
";
        let contract =
            Contract::parse(TWO, "name\tkind\ncustody\trole\noperations\trole\n").unwrap();
        let both = roles(&["custody", "operations"]);
        assert_eq!(
            contract.roles_granting(&both, "platform.street.command.record-holding"),
            ["custody"]
        );
        assert_eq!(
            contract.roles_granting(&both, "platform.book.command.record-break"),
            ["operations"]
        );
        assert_eq!(
            contract.roles_granting(&both, "platform.config.command.file-ticket"),
            ["custody", "operations"],
            "a row two roles hold returns both"
        );
        assert!(contract
            .roles_granting(&roles(&["custody"]), "platform.book.command.record-break")
            .is_empty());
    }

    const PUBLISHED_TOPICS: &str = r#"{"rows": [
        {"topic": "platform.street.query.list-positions", "subject_form": "request",
         "publisher": ["reporting"], "subscriber": ["street"]},
        {"topic": "platform.custody.{instance}.event.sync-status", "subject_form": "publisher-scoped-event",
         "kind": "event", "publisher": ["custody"], "subscriber": ["dashboard"]},
        {"topic": "platform.book.internal.read-changes", "subject_form": "internal", "kind": "query",
         "publisher": ["bor"], "subscriber": ["bor"]},
        {"topic": "platform.street.command.record-holding", "subject_form": "request",
         "publisher": ["custody"], "subscriber": ["street"]}]}"#;
    const PUBLISHED_COMPONENTS: &str =
        r#"{"rows": [{"component": "street"}, {"component": "dashboard"}]}"#;
    const PUBLISHED_OPERATIONS: &str = r#"{"operations": [
        {"name": "ListPositions", "kind": "query", "topic": "platform.street.query.list-positions"},
        {"name": "RecordHolding", "kind": "command", "topic": "platform.street.command.record-holding"},
        {"name": "Local", "kind": "query", "topic": ""}]}"#;
    const PUBLISHED_ROLES: &str = r#"{"roles": [{"name": "custody"}, {"name": "reporting"}]}"#;

    #[test]
    fn the_published_files_give_the_rows_roles_and_components() {
        let contract = Contract::from_published(
            PUBLISHED_TOPICS,
            PUBLISHED_COMPONENTS,
            PUBLISHED_OPERATIONS,
            PUBLISHED_ROLES,
        )
        .unwrap();
        assert_eq!(
            contract.topics().collect::<Vec<_>>(),
            [
                "platform.custody.*.event.sync-status",
                "platform.street.command.record-holding",
                "platform.street.query.list-positions",
            ],
            "every row but an internal one, in topic order, an instance written *"
        );
        assert_eq!(
            contract.kind("platform.street.query.list-positions"),
            Some("query"),
            "an operation's topic takes its kind"
        );
        assert_eq!(
            contract.kind("platform.custody.*.event.sync-status"),
            Some("event")
        );
        assert_eq!(contract.kind("platform.book.internal.read-changes"), None);
        assert_eq!(
            contract.roles().collect::<Vec<_>>(),
            ["custody", "reporting"]
        );
        assert_eq!(
            contract.components().collect::<Vec<_>>(),
            ["dashboard", "street"]
        );
        let custody = contract.grants_for(&roles(&["custody"])).unwrap();
        assert!(custody.may_publish("platform.street.command.record-holding"));
        assert!(custody.may_publish("platform.custody.custody-1.event.sync-status"));
        assert_eq!(contract.requests().count(), 2);
    }

    #[test]
    fn a_published_topic_with_no_kind_or_two_is_refused() {
        let no_kind = PUBLISHED_TOPICS.replace("list-positions", "list-holdings");
        let refused = Contract::from_published(
            &no_kind,
            PUBLISHED_COMPONENTS,
            PUBLISHED_OPERATIONS,
            PUBLISHED_ROLES,
        )
        .unwrap_err();
        assert!(refused.contains("list-holdings has no kind"), "{refused}");
        let two = PUBLISHED_OPERATIONS.replace(
            r#""kind": "command", "topic": "platform.street.command.record-holding""#,
            r#""kind": "command", "topic": "platform.street.query.list-positions""#,
        );
        let refused = Contract::from_published(
            PUBLISHED_TOPICS,
            PUBLISHED_COMPONENTS,
            &two,
            PUBLISHED_ROLES,
        )
        .unwrap_err();
        assert!(refused.contains("is a query and a command"), "{refused}");
    }

    /// The published contract gives every row, role and component the two
    /// generated TSV files gave, in their order, so every grant, request,
    /// broker permission and Reference row derived from them is the same.
    #[test]
    fn the_published_contract_grants_what_the_tsv_granted() {
        let tsv = Contract::parse(
            include_str!("../../../deploy/topics.tsv"),
            include_str!("../../../deploy/roles.tsv"),
        )
        .unwrap();
        let published = Contract::embedded();
        assert_eq!(published.rows.len(), 275);
        assert_eq!(published.rows, tsv.rows, "the rows, in order");
        assert_eq!(published.roles, tsv.roles);
        assert_eq!(published.components, tsv.components);
        assert_eq!(published.roles.len(), 15);
        assert_eq!(published.components.len(), 10);
        let requests = |c: &Contract| -> Vec<(Vec<String>, Vec<String>)> {
            c.requests()
                .map(|(a, b)| (a.to_vec(), b.to_vec()))
                .collect()
        };
        assert_eq!(requests(published), requests(&tsv));
        let every: Vec<String> = tsv.roles.iter().cloned().collect();
        for role in &every {
            let one = roles(&[role]);
            assert_eq!(published.grants_for(&one), tsv.grants_for(&one), "{role}");
        }
        for name in tsv.components.iter().chain(&tsv.roles) {
            assert_eq!(published.component(name), tsv.component(name), "{name}");
        }
        for row in &tsv.rows {
            assert_eq!(published.kind(&row.topic), Some(row.kind.as_str()));
            assert_eq!(
                published.roles_granting(&every, &row.topic),
                tsv.roles_granting(&every, &row.topic)
            );
            assert_eq!(
                published.roles_hearing(&every, &row.topic),
                tsv.roles_hearing(&every, &row.topic)
            );
        }
    }

    #[test]
    fn a_subscription_may_not_be_widened_past_its_grant() {
        // Granted one instance's status topics; asking for every instance's
        // must be refused, or the grant means nothing.
        let g = Grants {
            publish: vec![],
            subscribe: vec!["platform.custody.snaptrade-1.event.sync-status".into()],
        };
        assert!(g.may_subscribe("platform.custody.snaptrade-1.event.sync-status"));
        assert!(!g.may_subscribe("platform.custody.*.event.sync-status"));
        assert!(!g.may_subscribe("platform.custody.**"));
    }

    #[test]
    fn a_subscription_may_be_narrowed_inside_its_grant() {
        let g = Grants {
            publish: vec![],
            subscribe: vec!["platform.street.**".into()],
        };
        assert!(g.may_subscribe("platform.street.**"));
        // Narrower than the grant, in both concrete and wildcard form.
        assert!(g.may_subscribe("platform.street.event.position-updated"));
        assert!(g.may_subscribe("platform.street.event.*"));
    }

    /// The request rows, with who asks and who answers each, as the columns
    /// name them; an event, answered by nobody, is not one.
    #[test]
    fn the_request_rows_are_the_commands_and_queries_with_their_columns() {
        let contract = contract();
        let requests: Vec<(Vec<&str>, Vec<&str>)> = contract
            .requests()
            .map(|(asking, answering)| {
                (
                    asking.iter().map(String::as_str).collect(),
                    answering.iter().map(String::as_str).collect(),
                )
            })
            .collect();
        assert_eq!(
            requests,
            vec![
                (vec!["custody"], vec!["street"]),
                (vec!["reporting", "dashboard"], vec!["street"]),
                (vec!["sidecar"], vec!["conductor"]),
            ]
        );
    }

    #[test]
    fn a_wildcard_grant_does_not_leak_into_a_neighbouring_prefix() {
        let g = Grants {
            publish: vec![],
            subscribe: vec!["platform.street.**".into()],
        };
        // Sharing a string prefix is not sharing a topic prefix.
        assert!(!g.may_subscribe("platform.streetish.*"));
        assert!(!g.may_subscribe("platform.reference.**"));
    }
}
