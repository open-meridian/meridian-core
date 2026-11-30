//! G5's parity (the contract registry's pass 1, "as it is"), the broker:
//! the hand-kept tables this module reads today against the ones
//! meridian-schema's codegen/broker_tables.py generates, at one commit
//! where both are present. Each place pass 1 has a line is named.

use std::collections::{BTreeMap, BTreeSet};

use meridian_sidecar::broker_tables as tables;

use super::*;

const PERMISSIONS: &str = include_str!("../../../../deploy/nats/permissions.conf");
const DEV_INSTANCES: &str = include_str!("../../../../deploy/nats/dev-instances.json");
const DEV_USERS: &str = include_str!("../../../../deploy/nats/dev-users.json");

const COMPUTE_UNIT: &str = "platform.analytics.internal.compute-unit";
const WRITE_AHEAD: &str = "platform.lake.internal.write-ahead.";
const BOOK_RAISE_SHARD: &str = "platform.book.internal.raise-shard.*";

/// The contract the generated tables give.
fn from_broker_tables() -> Contract {
    let mut topics = String::from("topic\tkind\tpublisher\tsubscriber\n");
    for row in &tables::TOPICS {
        topics.push_str(&format!(
            "{}\t{}\t{}\t{}\n",
            row.topic,
            row.kind,
            row.publisher.join(","),
            row.subscriber.join(",")
        ));
    }
    let mut names = String::from("name\tkind\n");
    for role in tables::ROLES {
        names.push_str(&format!("{role}\trole\n"));
    }
    for component in tables::COMPONENTS {
        names.push_str(&format!("{component}\tcomponent\n"));
    }
    Contract::parse(&topics, &names).expect("the generated tables read")
}

/// The internal rows a credential holding `components` takes, from the
/// generated table: published as a publisher or also granted, subscribed
/// as a subscriber or also granted.
fn internal(components: &[&str]) -> (Vec<String>, Vec<String>) {
    let holds = |names: &[&str]| names.iter().any(|name| components.contains(name));
    let (mut publish, mut subscribe) = (Vec::new(), Vec::new());
    for row in &tables::INTERNAL {
        if holds(row.publisher) || holds(row.also_granted) {
            publish.push(row.topic.to_string());
        }
        if holds(row.subscriber) || holds(row.also_granted) {
            subscribe.push(row.topic.to_string());
        }
    }
    (publish, subscribe)
}

/// The JetStream subjects of a credential holding `components`, from the
/// generated table.
fn jetstream(components: &[&str]) -> Vec<String> {
    tables::JETSTREAM
        .iter()
        .filter(|(component, _)| components.contains(component))
        .flat_map(|(_, subjects)| subjects.iter().map(|subject| subject.to_string()))
        .collect()
}

/// [`users`], its tables the generated ones: the contract's rows, the
/// holders of each credential, the internal rows and the JetStream
/// subjects. [`answer_grants`] reads the hand holders, which the first test
/// below shows equal to the generated ones.
fn generated_users(contract: &Contract, instances: &[Instance]) -> Result<Vec<User>, String> {
    let mut users = Vec::new();
    for component in tables::OWN_CREDENTIAL {
        let (mut publish, mut subscribe) = component_subjects(contract, &[component]);
        if publish.is_empty() && subscribe.is_empty() {
            continue;
        }
        let (rows_published, rows_subscribed) = internal(&[component]);
        publish.extend(rows_published);
        subscribe.extend(rows_subscribed);
        publish.extend(jetstream(&[component]));
        publish.push(own_inbox(component));
        subscribe.push(own_inbox(component));
        users.push(User {
            user: component.to_string(),
            password: Password::Env(variable(component)),
            publish,
            subscribe,
            note: own_credential_note(component),
        });
    }
    let runtime = tables::RUNTIME_CREDENTIAL;
    let (mut publish, mut subscribe) = component_subjects(contract, &tables::RUNTIME_COMPONENTS);
    let (rows_published, rows_subscribed) = internal(&tables::RUNTIME_COMPONENTS);
    publish.extend(rows_published);
    subscribe.extend(rows_subscribed);
    publish.extend(jetstream(&tables::RUNTIME_COMPONENTS));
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

/// The harness's instances (deploy/nats/dev-instances.json), as
/// meridian-broker-config reads them.
fn dev_instances() -> Vec<Instance> {
    let listed: serde_json::Value = serde_json::from_str(DEV_INSTANCES).expect("reads");
    listed["instances"]
        .as_array()
        .expect("an instance list")
        .iter()
        .map(|instance| {
            let id = instance["instance_id"].as_str().expect("an instance_id");
            match instance["component"].as_str() {
                Some(component) => Instance::component(id, component),
                None => {
                    let roles: Vec<&str> = instance["roles"]
                        .as_array()
                        .expect("roles")
                        .iter()
                        .map(|role| role.as_str().expect("a role"))
                        .collect();
                    Instance::plugin(id, &roles)
                }
            }
        })
        .collect()
}

/// The fixed instance set (spec 6.2, "a fixed instance set"; T-N's): the
/// harness's -- every component instance, two plugins sharing a role, a
/// plugin with no role -- and a data plugin with one dataset entitlement, a
/// plugin of each role and one holding every role. A sharded plugin's
/// credential is its instance's: the broker grants nothing by shard.
fn fixed_instances() -> Vec<Instance> {
    let mut instances = dev_instances();
    instances.push(
        Instance::plugin("data-test-1", &["data"]).with_datasets(vec!["data-test-1:daily".into()]),
    );
    for role in tables::ROLES {
        instances.push(Instance::plugin(format!("{role}-each-1"), &[role]));
    }
    instances.push(Instance::plugin("every-role-1", &tables::ROLES));
    instances
}

/// Spec 6.2's unit for the broker: (credential, publish or subscribe,
/// subject). No queue group is pinned on any subject (bundle 30.2's
/// `queue_group` is `n/a` on every internal row).
fn normalised(users: &[User]) -> BTreeSet<(String, &'static str, String)> {
    let mut out = BTreeSet::new();
    for user in users {
        for subject in &user.publish {
            out.insert((user.user.clone(), "publish", subject.clone()));
        }
        for subject in &user.subscribe {
            out.insert((user.user.clone(), "subscribe", subject.clone()));
        }
    }
    out
}

/// Each user's password variable and note.
fn identities(users: &[User]) -> BTreeMap<String, (Password, String)> {
    users
        .iter()
        .map(|user| {
            (
                user.user.clone(),
                (user.password.clone(), user.note.clone()),
            )
        })
        .collect()
}

/// Each hand-kept table against its generated one: the runtime's
/// components and credential, the own-credential components, each
/// component topic's holders, each component's JetStream subjects, and
/// how long an answer may take.
#[test]
fn each_hand_table_of_the_brokers_is_the_generated_one() {
    let set = |names: &[&'static str]| names.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(set(&RUNTIME_COMPONENTS), set(&tables::RUNTIME_COMPONENTS));
    assert_eq!(set(&OWN_CREDENTIAL), set(&tables::OWN_CREDENTIAL));
    assert_eq!(tables::RUNTIME_CREDENTIAL, "runtime");
    assert_eq!(ANSWERED_WITHIN, tables::ANSWERED_WITHIN);

    let hand: BTreeSet<(&str, &str)> = COMPONENT_TOPICS
        .iter()
        .chain(COMPONENT_TOPICS_ALSO.iter())
        .copied()
        .collect();
    let generated: BTreeSet<(&str, &str)> = tables::INTERNAL
        .iter()
        .flat_map(|row| {
            row.publisher
                .iter()
                .chain(row.subscriber)
                .chain(row.also_granted)
                .map(move |holder| (*holder, row.topic))
        })
        .collect();
    assert_eq!(hand, generated);
    // Every component topic is held both ways by its holders, today and
    // generated alike.
    for row in &tables::INTERNAL {
        assert_eq!(row.publisher, row.subscriber, "{}", row.topic);
    }
    // S-1: the analytics component's compute-unit, a hand grant and now a
    // row, held by analytics alone.
    for holders in [&hand, &generated] {
        let held: Vec<&str> = holders
            .iter()
            .filter(|(_, topic)| *topic == COMPUTE_UNIT)
            .map(|(holder, _)| *holder)
            .collect();
        assert_eq!(held, ["analytics"], "S-1");
    }
    // S-2: no component holds the lake's write-ahead subjects; the row's
    // publisher is the sidecar, whose credential takes no internal row.
    assert!(
        !hand
            .iter()
            .chain(&generated)
            .any(|(_, topic)| topic.starts_with(WRITE_AHEAD)),
        "S-2"
    );
    // S-3: the lake also holds the book's raise-shard, beside the book.
    for holders in [&hand, &generated] {
        assert!(holders.contains(&("lake", BOOK_RAISE_SHARD)), "S-3");
        assert!(holders.contains(&("bor", BOOK_RAISE_SHARD)), "S-3");
    }

    for component in tables::COMPONENTS {
        assert_eq!(
            jetstream_grants(&[component]),
            jetstream(&[component]),
            "{component}"
        );
    }
    assert_eq!(
        jetstream_grants(&RUNTIME_COMPONENTS),
        jetstream(&tables::RUNTIME_COMPONENTS)
    );
}

/// D1's proof, (a): over the fixed instance set, every credential's
/// (publish or subscribe, subject) is the same from the generated tables as
/// from the hand ones, and so is each user's password variable and note.
/// Pass 1's S-1, S-2 and S-3 show here as no difference.
#[test]
fn the_generated_tables_give_every_credential_what_the_hand_ones_give() {
    let instances = fixed_instances();
    let hand = users(Contract::embedded(), &instances).expect("the hand tables generate");
    let generated =
        generated_users(&from_broker_tables(), &instances).expect("the generated tables do");
    let (today, then) = (normalised(&hand), normalised(&generated));
    assert_eq!(
        today.difference(&then).collect::<Vec<_>>(),
        Vec::<&(String, &str, String)>::new(),
        "granted today and not by the generated tables"
    );
    assert_eq!(
        then.difference(&today).collect::<Vec<_>>(),
        Vec::<&(String, &str, String)>::new(),
        "granted by the generated tables and not today"
    );
    assert_eq!(identities(&hand), identities(&generated));

    for users in [&hand, &generated] {
        // S-1: the analytics credential publishes and subscribes
        // compute-unit, and no other credential does.
        for user in users.iter() {
            let holds = user.publish.iter().any(|s| s == COMPUTE_UNIT)
                || user.subscribe.iter().any(|s| s == COMPUTE_UNIT);
            assert_eq!(holds, user.user == "analytics", "S-1: {}", user.user);
        }
        // S-2: only a data plugin publishes on the write-ahead subjects,
        // its own instance's alone, and nobody subscribes to them.
        for user in users.iter() {
            assert!(
                !user.subscribe.iter().any(|s| s.starts_with(WRITE_AHEAD)),
                "S-2: {}",
                user.user
            );
            let published: Vec<&String> = user
                .publish
                .iter()
                .filter(|s| s.starts_with(WRITE_AHEAD))
                .collect();
            let own = write_ahead::instance_subjects(&user.user);
            assert!(published.iter().all(|s| **s == own), "S-2: {}", user.user);
        }
        for data in ["data-test-1", "data-each-1", "every-role-1"] {
            let own = write_ahead::instance_subjects(data);
            assert!(user(users, data).publish.contains(&own), "S-2: {data}");
        }
        // S-3: the runtime's credential, the book's and the lake's, holds
        // the book's raise-shard both ways.
        let runtime = user(users, "runtime");
        assert!(runtime.publish.iter().any(|s| s == BOOK_RAISE_SHARD), "S-3");
        assert!(
            runtime.subscribe.iter().any(|s| s == BOOK_RAISE_SHARD),
            "S-3"
        );
    }
}

fn user<'a>(users: &'a [User], name: &str) -> &'a User {
    users.iter().find(|u| u.user == name).expect("is there")
}

/// The development identity `make test-broker` and `make up` merge into
/// dev.conf after the generated users, as meridian-broker-config does.
fn dev_user() -> User {
    let listed: serde_json::Value = serde_json::from_str(DEV_USERS).expect("reads");
    let user = &listed["users"][0];
    let names = |key: &str| -> Vec<String> {
        user[key]
            .as_array()
            .expect("a list")
            .iter()
            .map(|item| item.as_str().expect("a subject").to_string())
            .collect()
    };
    let name = user["user"].as_str().expect("a user").to_string();
    User {
        note: format!("{name}: a development identity, from deploy/nats/dev-users.json"),
        password: Password::Env(user["password_env"].as_str().expect("a variable").into()),
        user: name,
        publish: names("publish"),
        subscribe: names("subscribe"),
    }
}

/// The users sorted by name, and each allow list sorted.
fn sorted(mut users: Vec<User>) -> Vec<User> {
    users.sort_by(|a, b| a.user.cmp(&b.user));
    for user in &mut users {
        user.publish.sort();
        user.subscribe.sort();
    }
    users
}

/// The lines pass 1 lists in the file: the runtime's credential names the
/// book's raise-shard twice in each allow list today, once from the book's
/// row and once from the lake's holding it too (S-3), and once from the
/// generated tables, which give each credential a subject once.
const LISTED: [(&str, &str); 2] = [
    ("publish", BOOK_RAISE_SHARD),
    ("subscribe", BOOK_RAISE_SHARD),
];

/// The hand rendering and the generated one, byte-identical once users
/// are sorted by name and each allow list is sorted, apart from
/// [`LISTED`].
fn same_apart_from_the_listed_lines(header: &str, hand: Vec<User>, generated: Vec<User>) {
    let mut hand = sorted(hand);
    let generated = sorted(generated);
    let runtime = hand
        .iter_mut()
        .find(|user| user.user == "runtime")
        .expect("the runtime's credential");
    for (direction, subject) in LISTED {
        let list = match direction {
            "publish" => &mut runtime.publish,
            _ => &mut runtime.subscribe,
        };
        let at: Vec<usize> = (0..list.len()).filter(|&i| list[i] == subject).collect();
        assert_eq!(
            at.len(),
            2,
            "S-3: the runtime's {direction} names {subject} twice today"
        );
        list.remove(at[0]);
        let then = user(&generated, "runtime");
        let then = if direction == "publish" {
            &then.publish
        } else {
            &then.subscribe
        };
        assert_eq!(
            then.iter().filter(|s| *s == subject).count(),
            1,
            "S-3: once generated"
        );
    }
    assert_eq!(rendered(header, &hand), rendered(header, &generated));
}

/// D1's proof, (b): today's deploy/nats/permissions.conf, which is the
/// hand tables' rendering of the harness's instances, and dev.conf's
/// generated part -- the same users, the development identity after them --
/// against what the generated tables render: byte-identical once users are
/// sorted by name and each allow list is sorted, apart from S-3's listed
/// lines.
#[test]
fn permissions_conf_sorted_is_what_the_generated_tables_render_sorted() {
    let header = &PERMISSIONS[..PERMISSIONS
        .find("\nauthorization {")
        .expect("the file's users")];
    let instances = dev_instances();
    let hand = users(Contract::embedded(), &instances).expect("the hand tables generate");
    assert_eq!(
        rendered(header, &hand),
        PERMISSIONS,
        "today's file is the hand tables' rendering"
    );
    let generated =
        generated_users(&from_broker_tables(), &instances).expect("the generated tables do");
    same_apart_from_the_listed_lines(header, hand.clone(), generated.clone());

    let with_dev = |mut users: Vec<User>| {
        users.push(dev_user());
        users
    };
    same_apart_from_the_listed_lines(header, with_dev(hand), with_dev(generated));
}
