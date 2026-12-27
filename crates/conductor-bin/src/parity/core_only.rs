//! The fields a sidecar always clears (the `empty` rows of the stamped
//! table; M5 3.5), asked of every store as it serves: the contract's
//! descriptors say which plugin's requests carry one and where, and each is
//! sent with that one set.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use meridian_bus::bus_tables::{REQUESTS, STAMPED};
use meridian_bus::{Bus, MemoryBackend};
use meridian_pb::v1::RefusalReason;
use prost::Message;

/// The contract's descriptors, the parts of each this walk reads.
#[derive(Clone, PartialEq, Message)]
struct Files {
    #[prost(message, repeated, tag = "1")]
    file: Vec<File>,
}

#[derive(Clone, PartialEq, Message)]
struct File {
    #[prost(string, tag = "2")]
    package: String,
    #[prost(message, repeated, tag = "4")]
    messages: Vec<Described>,
}

#[derive(Clone, PartialEq, Message)]
struct Described {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "2")]
    fields: Vec<FieldOf>,
    #[prost(message, repeated, tag = "3")]
    nested: Vec<Described>,
}

#[derive(Clone, PartialEq, Message)]
struct FieldOf {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint32, tag = "3")]
    number: u32,
    /// 3 is repeated.
    #[prost(int32, tag = "4")]
    label: i32,
    /// 9 is a string, 11 a message.
    #[prost(int32, tag = "5")]
    kind: i32,
    #[prost(string, tag = "6")]
    type_name: String,
}

type Messages = BTreeMap<String, Vec<FieldOf>>;

fn add(into: &mut Messages, within: &str, message: Described) {
    let name = format!("{within}.{}", message.name);
    for nested in message.nested {
        add(into, &name, nested);
    }
    into.insert(name, message.fields);
}

fn messages() -> Messages {
    let bytes = include_bytes!("../../../../deploy/contract/descriptors.binpb");
    let mut held = Messages::new();
    for file in Files::decode(&bytes[..]).unwrap().file {
        for message in file.messages {
            add(&mut held, &file.package, message);
        }
    }
    held
}

/// Each `empty` row reached from the message `of`, as its fields from the
/// top, a message met again within itself not gone into twice.
fn reached(
    held: &Messages,
    of: &str,
    on: &mut Vec<FieldOf>,
    within: &mut Vec<String>,
) -> Vec<Vec<FieldOf>> {
    let mut found = Vec::new();
    if within.iter().any(|name| name == of) {
        return found;
    }
    within.push(of.to_string());
    for field in held.get(of).into_iter().flatten() {
        on.push(field.clone());
        let row = |row: &&meridian_bus::bus_tables::Stamped| {
            row.from == "empty" && row.message == of && row.field == field.name
        };
        if STAMPED.iter().any(|stamp| row(&stamp)) {
            found.push(on.clone());
        }
        if field.kind == 11 {
            found.extend(reached(
                held,
                field.type_name.trim_start_matches('.'),
                on,
                within,
            ));
        }
        on.pop();
    }
    within.pop();
    found
}

/// A message holding the last of `fields` set and nothing beside it.
fn holding(fields: &[FieldOf]) -> Vec<u8> {
    let (last, above) = fields.split_last().unwrap();
    let keyed = |number: u32, kind: u32, rest: &[u8]| {
        let mut out = Vec::new();
        prost::encoding::encode_varint(u64::from(number << 3 | kind), &mut out);
        if kind == 2 {
            prost::encoding::encode_varint(rest.len() as u64, &mut out);
        }
        out.extend_from_slice(rest);
        out
    };
    let leaf = match last.kind {
        9 => keyed(last.number, 2, b"9.9.9"),
        _ => keyed(last.number, 0, &[7]),
    };
    above
        .iter()
        .rev()
        .fold(leaf, |inner, field| keyed(field.number, 2, &inner))
}

/// The path a refusal names `fields` by.
fn named(fields: &[FieldOf]) -> String {
    let one = |field: &FieldOf| match field.label {
        3 => format!("{}[0]", field.name),
        _ => field.name.clone(),
    };
    fields.iter().map(one).collect::<Vec<_>>().join(".")
}

/// The requests whose message is not named after them.
const NAMED_OTHERWISE: [(&str, &str); 6] = [
    ("AcknowledgeFlag", "AcknowledgeOrderConditionRequest"),
    ("PluginCallsAsServiceAccount", "CallAsServiceAccountRequest"),
    ("PluginFilesTicket", "FileTicketRequest"),
    ("PluginRecordsMove", "RecordMoveRequest"),
    ("PluginRequestsAgentToken", "IssueAgentTokenRequest"),
    ("PluginSetsOwnSettings", "SetOwnSettingsRequest"),
];

/// T3: each of the four rows, wherever a request a plugin's credential sends
/// carries it, is refused by the store that serves it, CORE_ONLY_FIELD
/// naming its path: a new request that carries one fails here until its
/// handler asks `meridian_bus::sender::emptied`. One not served yet is
/// listed, and leaves the list as it is.
#[tokio::test(flavor = "multi_thread")]
async fn every_store_refuses_a_field_core_alone_says_from_a_plugin() {
    let clock: Arc<dyn meridian_clock::Clock> =
        Arc::new(meridian_clock::ManualClock::at(1_790_000_000_000_000_000));
    let bus = Arc::new(Bus::single(
        "parity-plugin-1",
        Arc::new(MemoryBackend::new()),
        clock.clone(),
    ));
    let book = Arc::new(meridian_bor::MemoryStore::new());
    meridian_bor::service::serve(bus.clone(), book, clock.clone());
    let lake = Arc::new(meridian_lake::MemoryStore::new());
    let _lake = meridian_lake::service::serve(bus.clone(), lake, clock.clone());
    let street = Arc::new(meridian_street::MemoryStore::new());
    meridian_street::service::serve(bus.clone(), street, clock.clone());
    let instruments = Arc::new(meridian_instrument::MemoryStore::new());
    meridian_instrument::service::serve_queries(&bus, instruments, clock.clone());
    let coordinator = meridian_analytics::service::Coordinator::new(
        bus.clone(),
        tokio::runtime::Handle::current(),
        clock,
        Default::default(),
        meridian_analytics::service::local(),
    );
    meridian_analytics::service::serve(&bus, &coordinator);

    let held = messages();
    let (mut rows, mut unserved, mut passed) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    // A sidecar's own requests go on its plugin's credential.
    let of_a_plugin = |sender: &str| ["instance", "sidecar"].contains(&sender);
    for request in REQUESTS
        .iter()
        .filter(|r| r.sender.iter().any(|s| of_a_plugin(s)))
    {
        let message = NAMED_OTHERWISE
            .iter()
            .find(|(name, _)| *name == request.name)
            .map_or(format!("{}Request", request.name), |(_, m)| m.to_string());
        let message = format!("meridian.v1.{message}");
        assert!(
            held.contains_key(&message),
            "{}: no {message}",
            request.name
        );
        for fields in reached(&held, &message, &mut Vec::new(), &mut Vec::new()) {
            rows.insert(fields.last().unwrap().name.clone());
            let path = named(&fields);
            let asked = bus.call(request.topic, &message, holding(&fields), None, None);
            let refused = match asked.await {
                Ok(_) => String::new(),
                Err(refused) => refused.to_string(),
            };
            let said = &refused[refused.find("[refusal-").unwrap_or(refused.len())..];
            if meridian_bus::read_refusal_status(said).map(|(status, ..)| status)
                == Some(meridian_bus::RefusalStatus::Unimplemented)
            {
                unserved.insert(request.name);
                continue;
            }
            let reason = meridian_bus::read_refusal(said).map(|(reason, _)| reason);
            if reason != Some(RefusalReason::CoreOnlyField as i32)
                || meridian_bus::refusal_fields(said) != [path.clone()]
            {
                passed.push(format!("{} {path}: {refused}", request.name));
            }
        }
    }
    assert_eq!(
        passed,
        Vec::<String>::new(),
        "taken, or refused for another cause"
    );
    assert_eq!(rows.len(), 4, "each of the four rows is met: {rows:?}");
    assert_eq!(
        Vec::from_iter(unserved),
        ["RecordMissingInstrument", "RegisterWants"],
        "requests carrying one that no store serves yet"
    );
}
