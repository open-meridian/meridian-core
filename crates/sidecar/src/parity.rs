//! G5's parity (the contract registry's pass 1, "as it is"): the sidecar's
//! grants and each refusal reason's status, as the hand-kept readers give
//! them today against what the generated tables give, at one commit where
//! both are present. Each difference is one of pass 1's lines, named.

use meridian_bus::BusError;
use meridian_pb::v1::RefusalReason;
use tonic::Code;

use crate::broker_tables;
use crate::grants::Contract;

const REFUSALS: &str = include_str!("../../../deploy/contract/refusals.json");

/// The contract the generated tables give, read by the same accessors.
fn from_broker_tables() -> Contract {
    let mut topics = String::from("topic\tkind\tpublisher\tsubscriber\n");
    for row in &broker_tables::TOPICS {
        topics.push_str(&format!(
            "{}\t{}\t{}\t{}\n",
            row.topic,
            row.kind,
            row.publisher.join(","),
            row.subscriber.join(",")
        ));
    }
    let mut names = String::from("name\tkind\n");
    for role in broker_tables::ROLES {
        names.push_str(&format!("{role}\trole\n"));
    }
    for component in broker_tables::COMPONENTS {
        names.push_str(&format!("{component}\tcomponent\n"));
    }
    Contract::parse(&topics, &names).expect("the generated tables read")
}

/// The sidecar's grants (spec 6.2, unit (role, publish or subscribe,
/// topic)): every accessor the sidecar and the broker read gives the same
/// from the generated tables as from the published files, for every role,
/// every component, all roles at once, and every topic. Pass 1 has no line
/// here.
#[test]
fn the_broker_tables_grant_every_role_and_component_what_the_published_files_grant() {
    let published = Contract::embedded();
    let generated = from_broker_tables();

    let topics: Vec<&str> = published.topics().collect();
    assert_eq!(topics, generated.topics().collect::<Vec<_>>());
    for topic in &topics {
        assert_eq!(published.kind(topic), generated.kind(topic), "{topic}");
    }
    let roles: Vec<String> = published.roles().map(String::from).collect();
    assert_eq!(roles, generated.roles().collect::<Vec<_>>());
    let components: Vec<&str> = published.components().collect();
    assert_eq!(components, generated.components().collect::<Vec<_>>());

    for role in &roles {
        let one = [role.clone()];
        assert_eq!(
            published.grants_for(&one),
            generated.grants_for(&one),
            "{role}"
        );
    }
    assert_eq!(published.grants_for(&roles), generated.grants_for(&roles));
    for refused in ["street", "sidecar", "admin"] {
        let one = [refused.to_string()];
        assert_eq!(
            published.grants_for(&one),
            generated.grants_for(&one),
            "{refused}"
        );
    }
    for name in roles
        .iter()
        .map(String::as_str)
        .chain(components.iter().copied())
    {
        assert_eq!(
            published.component(name),
            generated.component(name),
            "{name}"
        );
    }

    // The askers and answerers of each request row, in row order; each
    // column as a set, since the generated tables sort it.
    let requests = |contract: &Contract| -> Vec<(Vec<String>, Vec<String>)> {
        contract
            .requests()
            .map(|(asking, serving)| {
                let mut asking = asking.to_vec();
                let mut serving = serving.to_vec();
                asking.sort();
                serving.sort();
                (asking, serving)
            })
            .collect()
    };
    assert_eq!(requests(published), requests(&generated));

    for topic in &topics {
        assert_eq!(
            published.roles_granting(&roles, topic),
            generated.roles_granting(&roles, topic),
            "{topic}"
        );
        assert_eq!(
            published.roles_hearing(&roles, topic),
            generated.roles_hearing(&roles, topic),
            "{topic}"
        );
    }
}

/// A component's refusal of a plugin's request, carrying `reason`, as the
/// sidecar answers it today: through `refused`, on the detail the bus
/// carries.
fn answered(detail: String) -> Code {
    let code = crate::typed::refused(BusError::HandlerFailed {
        topic: "platform.street.command.record-holding".into(),
        detail,
    })
    .code();
    // A shard-fenced refusal also tells the process it is fenced.
    crate::shards::clear_fenced();
    code
}

/// What the generated table answers: `status_of`'s status, or for a
/// refusal with no reason code -- reason 0, which the bus reads as none
/// (`meridian_bus::read_refusal`), and any detail carrying none -- typed.rs's
/// hand rule, ABORTED, which stays.
fn generated(reason: Option<RefusalReason>) -> Code {
    reason
        .and_then(crate::refusals::status_of)
        .unwrap_or(Code::Aborted)
}

/// The refusal status (spec 6.2, unit (reason, status)): for every reason
/// the contract lists, a component's refusal answers the plugin with the
/// status the generated table gives, apart from exactly pass 1's S-4 and
/// S-5; reason 0 and an uncoded refusal answer ABORTED by the hand rule,
/// which S-6 entered in the registry.
#[test]
fn each_refusal_reason_answers_the_generated_status_apart_from_s4_and_s5() {
    // (line, reason, today, generated).
    let pass_one = [
        // S-4: WITHIN_HOLD's only producer is the conductor's, on a move,
        // which the sidecar answers FAILED_PRECONDITION itself; a
        // component's refusal with it reaches the default arm.
        (
            "S-4",
            RefusalReason::WithinHold,
            Code::Aborted,
            Code::FailedPrecondition,
        ),
        // S-5: no component produces EXTERNAL_ACCOUNT_NOT_LINKED; the
        // sidecar's own refusal with it is FAILED_PRECONDITION.
        (
            "S-5",
            RefusalReason::ExternalAccountNotLinked,
            Code::Aborted,
            Code::FailedPrecondition,
        ),
    ];

    let rows: serde_json::Value = serde_json::from_str(REFUSALS).expect("refusals.json reads");
    let rows = rows["rows"].as_array().expect("refusals.json has rows");
    let mut listed = Vec::new();
    let mut differ = Vec::new();
    for row in rows {
        let name = row["reason"].as_str().expect("a row names its reason");
        let reason = RefusalReason::from_str_name(name)
            .unwrap_or_else(|| panic!("{name} is a value of RefusalReason"));
        listed.push(reason);
        let today = answered(meridian_bus::refusal(reason as i32, "refused"));
        let coded = (reason != RefusalReason::Unspecified).then_some(reason);
        if today != generated(coded) {
            differ.push((reason, today, generated(coded)));
        }
    }
    // By reason's name, as refusals.json lists them.
    let mut expected: Vec<_> = pass_one
        .iter()
        .map(|(_, reason, today, then)| (*reason, *today, *then))
        .collect();
    expected.sort_by_key(|(reason, _, _)| reason.as_str_name());
    assert_eq!(differ, expected, "pass 1's lines are S-4 and S-5 alone");

    // Every value of the enum has a row, so none is left out above.
    for number in 0..=i32::from(u8::MAX) {
        if let Ok(reason) = RefusalReason::try_from(number) {
            assert!(
                listed.contains(&reason),
                "{} has no row",
                reason.as_str_name()
            );
        }
    }

    // S-6: reason 0 is read as no code and answers ABORTED by the hand
    // rule, as an uncoded refusal does; status_of gives none for it, and
    // the registry lists ABORTED among UNSPECIFIED's statuses.
    assert_eq!(answered(meridian_bus::refusal(0, "refused")), Code::Aborted);
    assert_eq!(answered("refused, with no code".to_string()), Code::Aborted);
    assert_eq!(crate::refusals::status_of(RefusalReason::Unspecified), None);
    assert_eq!(generated(None), Code::Aborted);
    let unspecified = rows
        .iter()
        .find(|row| row["reason"] == "REFUSAL_REASON_UNSPECIFIED")
        .expect("UNSPECIFIED has a row");
    assert!(
        unspecified["status"]
            .as_array()
            .is_some_and(|statuses| statuses.iter().any(|status| status == "ABORTED")),
        "S-6: UNSPECIFIED lists ABORTED"
    );
}
