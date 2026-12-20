//! The internal rows the contract bundle gives a credential class, held by
//! each user of the class both ways: every row naming one of its components
//! granted, and nothing internal granted that no row names.

use super::*;

/// Every credential class the contract bundle gives `internal-rows`
/// (credential-classes.json) is granted, by the user its components connect
/// as, each internal row naming one of them: publish where the row names it
/// publisher or also granted, subscribe where subscriber or also granted.
/// The generator keeps a component on a row only where its class takes
/// internal rows ([`tables::INTERNAL`]), so a class that gains the grant --
/// the dashboard's and the launcher's, say -- fails here until [`users`]
/// grants it, rather than its rows being generated and never granted. And
/// each of those users holds no internal subject that no row names one of
/// its components for (the contract-32 grants review's F2).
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
    // The sender a component's requests go under (M5 3.2, 4.1): the
    // credential's user, or for the runtime's shared credential each of its
    // components' own name.
    let sender_of = |component: &str| -> String {
        if class_of[component] == tables::RUNTIME_CREDENTIAL {
            component.to_string()
        } else {
            user_of(component).user.clone()
        }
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
                let (held, granted) = if direction == "publish" {
                    (
                        &user.publish,
                        granted_on(row, direction, &sender_of(component)),
                    )
                } else {
                    (&user.subscribe, granted_on(row, direction, ""))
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
    // And the converse, held implies named: each of those users holds no
    // internal subject but the rows naming one of its components in that
    // direction, so a hand rule granting a dashboard replica the book's rows,
    // say, fails here and not only in the generated file's diff.
    let mut components_of: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
    for (component, class) in &class_of {
        if given.iter().any(|(given, _)| given == class) {
            components_of
                .entry(user_of(component).user.clone())
                .or_default()
                .insert(component.as_str());
        }
    }
    for (name, components) in &components_of {
        let user = users
            .iter()
            .find(|user| &user.user == name)
            .expect("found above");
        for (direction, held) in [("publish", &user.publish), ("subscribe", &user.subscribe)] {
            for subject in held.iter().filter(|subject| subject.contains(".internal.")) {
                assert!(
                    tables::INTERNAL.iter().any(|row| named(row, direction)
                        .iter()
                        .any(|holder| components.contains(holder)
                            && granted_on(row, direction, &sender_of(holder)) == *subject)),
                    "{name} holds {direction} on {subject}, which no internal row names \
                     one of its components ({components:?}) for"
                );
            }
        }
    }
}

/// What a row grants in `direction`: a request row on its six tokens (M5
/// 4.1, 4.3), published under `sender` to any owner and heard from any
/// sender to any owner; every other row as it is.
fn granted_on(row: &tables::Internal, direction: &str, sender: &str) -> String {
    match direction {
        "publish" if meridian_bus::routing::takes_tail(row.topic) => {
            format!("{}.{sender}.*", row.topic)
        }
        _ if meridian_bus::routing::takes_tail(row.topic) => format!("{}.*.*", row.topic),
        _ => row.topic.to_string(),
    }
}
