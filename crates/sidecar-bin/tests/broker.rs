//! A plugin's sidecar on a real broker, by its plugin's own credential: where
//! it sends what it asks of the book and of the lake, by the owner map the
//! conductor answers it (M5 5.1, 5.2). Run by `make test-broker`, which
//! starts the broker; no database.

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

#[path = "../../member/tests/at_a_broker/as_the_runtime.rs"]
mod as_the_runtime;
#[path = "../../member/tests/at_a_broker/asks_the_lake.rs"]
mod asks_the_lake;
#[path = "../../member/tests/at_a_broker/by_the_conductor.rs"]
mod by_the_conductor;

use as_the_runtime::{held, runtime_bus};
use asks_the_lake::{answers, lake_member, the_record, the_writer_with_no_reader_left};
use by_the_conductor::once_the_conductor_answers;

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

/// The book, a stand-in, and where it was asked to record each break.
async fn the_book() -> (Bus, Arc<Mutex<Vec<String>>>) {
    let book = runtime_bus("book", "bor").await;
    let heard = Arc::new(Mutex::new(Vec::new()));
    let hearing = Arc::clone(&heard);
    book.serve(RECORD_BREAK, move |_| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        hearing.lock().unwrap().push(owner);
        // An answer with nothing set.
        Ok(("said".to_string(), Vec::new()))
    });
    book.serve_as_writer_of(1).unwrap();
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
    let (_book, heard) = the_book().await;
    // What the plugin may write, which its sidecar holds it to.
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
