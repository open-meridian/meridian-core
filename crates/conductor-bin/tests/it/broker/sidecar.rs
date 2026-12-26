//! Where a plugin's sidecar, by its plugin's own credential, sends what it
//! asks of the book and of the lake, by the owner map the conductor answers
//! it (M5 5.1, 5.2).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use meridian_bus::routing::asked;
use meridian_bus::{Bus, NatsBackend};
use meridian_domain::v1::{
    OwnerMapEntry, PluginConfiguration, ReadOwnerMapReply, ReadOwnerMapRequest, StoreShape,
};
use meridian_pb::plugin::v1::plugin_operations_server::PluginOperations as _;
use meridian_pb::plugin::v1::RecordBreakParams;
use meridian_pb::v1::sidecar_service_server::SidecarService as _;
use meridian_pb::v1::RegisterRequest;
use meridian_sidecar::{owner_map, Identity, Sidecar};
use prost::Message;

use super::as_the_runtime::{held, runtime_bus};
use super::asks_the_lake::{answers, lake_member, the_record, the_writer_with_no_reader_left};
use super::by_the_conductor::once_the_conductor_answers;

const RECORD_BREAK: &str = "platform.book.command.record-break";
const LIST_WANTS: &str = "platform.lake.query.list-wants";
const LIST_KEPT_STATE: &str = "platform.lake.query.list-kept-state";
const READ_CONFIGURATION: &str = "platform.config.query.read-plugin-configuration";

/// What the conductor answers: the map, which names no account, or the
/// partition of the one account the record places.
fn answer(request: &ReadOwnerMapRequest) -> ReadOwnerMapReply {
    let mut reply = the_record();
    match request.account_id.as_str() {
        "" => reply.shapes.push(StoreShape {
            store: "bor".into(),
            shape_number: 1,
        }),
        "ACC-1" => {
            reply.entries = vec![OwnerMapEntry {
                store: "bor".into(),
                item: "p2".into(),
                owner_segment: "g1".into(),
                read_segment: "r1".into(),
                generation: 1,
                epoch: 1,
                map_position: 1,
                ..Default::default()
            }]
        }
        _ => reply.entries.clear(),
    }
    reply
}

/// The sidecar of `instance`, holding `roles`, on a bus of its plugin's own
/// credential, routed as its serving routes it.
async fn sidecar_of(url: &str, instance: &str, roles: &[&str]) -> (Arc<Bus>, Arc<Sidecar>) {
    let url = std::env::var(url).unwrap_or_else(|_| panic!("{url} is not set"));
    let backend = NatsBackend::connect(&url).await.unwrap();
    let bus = Bus::single(instance, Arc::new(backend), meridian_member::clock());
    let bus = Arc::new(bus);
    let roles = roles.iter().map(|role| role.to_string()).collect();
    let identity = Identity::new(instance, roles);
    let sidecar = Arc::new(Sidecar::new(Arc::clone(&bus), "d-1", identity));
    owner_map::follow(&sidecar).unwrap();
    (bus, sidecar)
}

/// Whether the book's count of writer groups was lowered to 1, its
/// partition p2 still naming group 1 in the record.
static LOWERED: AtomicBool = AtomicBool::new(false);

/// [`answer`], and past the lowering what the map answers of p2 (CTO batch
/// 1226d): the group the count places it in, group 0, under that group's
/// seat's token, above the one it was told under, at a later position.
fn answer_past_a_lowering(request: &ReadOwnerMapRequest) -> ReadOwnerMapReply {
    let mut reply = answer(request);
    if !LOWERED.load(Ordering::SeqCst) {
        return reply;
    }
    reply.map_position = 2;
    match request.account_id.as_str() {
        "" if request.after_map_position >= 2 => reply.entries.clear(),
        "" | "ACC-1" => {
            reply.entries.retain(|entry| entry.store != "bor");
            reply.entries.push(OwnerMapEntry {
                store: "bor".into(),
                item: "p2".into(),
                owner_segment: "g0".into(),
                read_segment: "r0".into(),
                generation: 1,
                epoch: 2,
                map_position: 2,
                ..Default::default()
            });
        }
        _ => {}
    }
    reply
}

/// What a plugin may write, which its sidecar holds it to.
async fn configured() -> Bus {
    let configuring = runtime_bus("configuring", "conductor").await;
    configuring.serve(READ_CONFIGURATION, |_| {
        let configuration = PluginConfiguration {
            plugin_instance_id: "operations-test-1".into(),
            read_account_ids: vec!["ACC-1".into(), "ACC-2".into()],
            write_account_ids: vec!["ACC-1".into(), "ACC-2".into()],
            ..Default::default()
        };
        let named = "meridian.v1.PluginConfiguration".to_string();
        Ok((named, configuration.encode_to_vec()))
    });
    held(&configuring).await;
    configuring
}

/// The book's writer of `group`, a stand-in, and where it was asked to
/// record each break.
async fn the_book(name: &str, group: u32) -> (Bus, Arc<Mutex<Vec<String>>>) {
    let book = runtime_bus(name, "bor").await;
    let heard = Arc::new(Mutex::new(Vec::new()));
    let hearing = Arc::clone(&heard);
    book.serve(RECORD_BREAK, move |_| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        hearing.lock().unwrap().push(owner);
        // An answer with nothing set.
        Ok(("said".to_string(), Vec::new()))
    });
    book.serve_as_writer_of(group).unwrap();
    held(&book).await;
    (book, heard)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plugins_account_write_is_asked_of_its_owner_and_its_lake_read_at_r0_and_each_of_any_until_the_conductor_answers(
) {
    let reader = lake_member("reader", LIST_WANTS).await;
    reader.serve(LIST_KEPT_STATE, |_| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        Ok(("said".to_string(), format!("kept at {owner}").into_bytes()))
    });
    reader.serve_as_reader_of(0).unwrap();
    held(&reader).await;
    let (_book, heard) = the_book("book", 1).await;
    let _configuring = configured().await;

    let url = "MERIDIAN_TEST_BROKER_URL_OPERATIONS";
    let (bus, sidecar) = sidecar_of(url, "operations-test-1", &["operations"]).await;
    let registering = tonic::Request::new(RegisterRequest {
        schema_version: "v31".into(),
        ..Default::default()
    });
    let registered = sidecar.register(registering).await.unwrap().into_inner();
    assert!(registered.admitted, "{}", registered.refusal_reason);
    let asked_at = async |account: &str| {
        let params = RecordBreakParams {
            account_id: account.into(),
            ..Default::default()
        };
        let recorded = sidecar.record_break(tonic::Request::new(params)).await;
        recorded.expect("the book's answer");
        heard.lock().unwrap().pop().unwrap()
    };

    // The conductor not there yet.
    assert_eq!(answers(&bus, LIST_WANTS).await, "reader at any");
    assert_eq!(asked_at("ACC-1").await, "any");

    let mut conductors = vec![once_the_conductor_answers(&bus, LIST_WANTS, answer).await];
    assert_eq!(answers(&bus, LIST_WANTS).await, "reader at r0");
    assert_eq!(asked_at("ACC-1").await, "g1");
    assert_eq!(asked_at("ACC-2").await, "any", "placed nowhere");
    // Kept state's range is served by no store yet.
    assert_eq!(answers(&bus, LIST_KEPT_STATE).await, "kept at any");

    // Whatever its roles, or with none.
    for (url, instance, roles) in [
        ("CUSTODY", "custody-test-1", &["custody"][..]),
        ("DATA", "data-test-1", &["data"]),
        ("REFERENCE", "reference-1", &[]),
    ] {
        let url = format!("MERIDIAN_TEST_BROKER_URL_{url}");
        let (bus, _sidecar) = sidecar_of(&url, instance, roles).await;
        conductors.push(once_the_conductor_answers(&bus, LIST_WANTS, answer).await);
        assert_eq!(answers(&bus, LIST_WANTS).await, "reader at r0");
    }

    the_writer_with_no_reader_left(&bus, LIST_WANTS, &reader).await;
}

/// CTO batch 1226d: the book's count lowered to 1, a partition whose row
/// names group 1 is written by group 0, and nobody answers group 1's owner
/// value. An asker that holds the map from before, the account in a
/// partition of group 1's, is told the row again for group 0 under a token
/// above the one it holds, and its write is answered there on the one
/// attempt after: it is not held for group 1 to its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_routed_by_the_map_from_before_a_lowering_is_answered_by_the_group_left() {
    let reader = lake_member("reader", LIST_WANTS).await;
    reader.serve_as_reader_of(0).unwrap();
    held(&reader).await;
    let (going, heard_going) = the_book("book-1", 1).await;
    let (_left, heard_left) = the_book("book-0", 0).await;
    let _configuring = configured().await;

    let url = "MERIDIAN_TEST_BROKER_URL_OPERATIONS";
    let (bus, sidecar) = sidecar_of(url, "operations-test-1", &["operations"]).await;
    let registering = tonic::Request::new(RegisterRequest {
        schema_version: "v31".into(),
        ..Default::default()
    });
    let registered = sidecar.register(registering).await.unwrap().into_inner();
    assert!(registered.admitted, "{}", registered.refusal_reason);
    let record_break = async || {
        let params = RecordBreakParams {
            account_id: "ACC-1".into(),
            ..Default::default()
        };
        let recorded = sidecar.record_break(tonic::Request::new(params)).await;
        recorded.expect("the book's answer");
    };
    let heard = || {
        let going = heard_going.lock().unwrap().clone();
        (going, heard_left.lock().unwrap().clone())
    };

    let _conductor = once_the_conductor_answers(&bus, LIST_WANTS, answer_past_a_lowering).await;
    record_break().await;
    assert_eq!(
        heard(),
        (vec!["g1".to_string()], Vec::new()),
        "the map before"
    );

    // The lowering: group 1's writer gone, the record's row unchanged, the
    // map naming the group left.
    going.leave_owners();
    held(&going).await;
    LOWERED.store(true, Ordering::SeqCst);
    record_break().await;
    let left = vec!["g0".to_string()];
    assert_eq!(heard(), (vec!["g1".to_string()], left), "the group left");
}
