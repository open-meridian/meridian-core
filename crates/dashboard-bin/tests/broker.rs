//! The dashboard's process on a real broker, by its own credential: where it
//! sends what it asks of the book and of the lake, by the owner map the
//! conductor answers it (M5 5.1, 5.2). Run by `make test-broker`, which
//! starts the broker; no database.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::routing::asked;
use meridian_bus::{Bus, NatsBackend};
use meridian_dashboard_bin::admin::books::{self, SET_ACCOUNT_ATTRIBUTE};
use meridian_dashboard_bin::admin::data_sources::LIST_DATASETS;
use meridian_dashboard_bin::tools::resilience::SPLIT_PARTITION;
use meridian_domain::v1::{
    AccountAttributeReply, OwnerMapEntry, ReadOwnerMapReply, ReadOwnerMapRequest,
    SetAccountAttributeRequest, SplitPartitionRequest, StoreShape,
};
use meridian_member::owner_map;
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

fn of_group_one(store: &str, item: &str) -> OwnerMapEntry {
    OwnerMapEntry {
        store: store.into(),
        item: item.into(),
        owner_segment: "g1".into(),
        read_segment: "r1".into(),
        generation: 1,
        epoch: 1,
        map_position: 1,
        ..Default::default()
    }
}

/// What the conductor answers: the map, which names no account, or the
/// partition of the one account the record places.
fn answer(request: &ReadOwnerMapRequest) -> ReadOwnerMapReply {
    let mut reply = the_record();
    match request.account_id.as_str() {
        "" => {
            reply.entries.push(of_group_one("lake", "p3"));
            reply.shapes.push(StoreShape {
                store: "bor".into(),
                shape_number: 1,
            });
        }
        "ACC-1" => reply.entries = vec![of_group_one("bor", "p2")],
        _ => reply.entries.clear(),
    }
    reply
}

/// The book, a stand-in, and where it was asked each change of an account's
/// attribute, and for whom.
async fn the_book() -> (Bus, Arc<Mutex<Vec<String>>>) {
    let book = runtime_bus("book", "bor").await;
    let heard = Arc::new(Mutex::new(Vec::new()));
    let hearing = Arc::clone(&heard);
    book.serve(SET_ACCOUNT_ATTRIBUTE, move |envelope| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        let person = &envelope.meta.as_ref().unwrap().acting_for_subject;
        let said = format!("{owner} for {person:?}");
        hearing.lock().unwrap().push(said);
        let reply = AccountAttributeReply::default().encode_to_vec();
        Ok(("meridian.v1.AccountAttributeReply".to_string(), reply))
    });
    book.serve_as_writer_of(1).unwrap();
    held(&book).await;
    (book, heard)
}

fn of_account(account: &str) -> SetAccountAttributeRequest {
    SetAccountAttributeRequest {
        account_id: account.into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accounts_change_is_asked_of_its_owner_and_a_listing_at_r0_and_each_of_any_until_the_conductor_answers(
) {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_DASHBOARD")
        .expect("MERIDIAN_TEST_BROKER_URL_DASHBOARD is not set; run `make test-broker`.");
    let backend = NatsBackend::connect(&url).await.unwrap();
    let asking = Bus::single("dashboard-1", Arc::new(backend), meridian_member::clock());
    let asking = Arc::new(asking);
    let reader = lake_member("reader", LIST_DATASETS).await;
    reader.serve_as_reader_of(0).unwrap();
    held(&reader).await;
    let (_book, heard) = the_book().await;
    let change = |account| books::set(&asking, "person-1", of_account(account));

    // As its main routes it, the conductor not there yet.
    let owners = owner_map::follow("dashboard", &asking);
    owner_map::route(&asking, Some(owners)).unwrap();
    assert_eq!(answers(&asking, LIST_DATASETS).await, "reader at any");
    change("ACC-1").await.unwrap();
    assert_eq!(heard.lock().unwrap().pop().unwrap(), "any for \"person-1\"");

    let _conductor = once_the_conductor_answers(&asking, LIST_DATASETS, answer).await;
    assert_eq!(answers(&asking, LIST_DATASETS).await, "reader at r0");

    // The account's partition is looked up, and its owner asked, for a
    // person as for nobody; one the record places nowhere is asked of any.
    change("ACC-1").await.unwrap();
    assert_eq!(heard.lock().unwrap().pop().unwrap(), "g1 for \"person-1\"");
    let nobodys = of_account("ACC-1").encode_to_vec();
    let kind = "meridian.v1.SetAccountAttributeRequest";
    let within = Some(Duration::from_secs(5));
    let answered = asking.call(SET_ACCOUNT_ATTRIBUTE, kind, nobodys, None, within);
    answered.await.unwrap();
    assert_eq!(heard.lock().unwrap().pop().unwrap(), "g1 for \"\"");
    change("ACC-2").await.unwrap();
    assert_eq!(heard.lock().unwrap().pop().unwrap(), "any for \"person-1\"");

    // A split is asked of the partition's own owner, whatever group holds
    // the lake's control partition.
    let writer = the_writer_with_no_reader_left(&asking, LIST_DATASETS, &reader).await;
    writer.serve(SPLIT_PARTITION, |_| {
        let owner = asked::now().map_or("any".to_string(), |asked| asked.owner);
        Ok(("said".to_string(), format!("split at {owner}").into_bytes()))
    });
    writer.serve_as_writer_of(1).unwrap();
    held(&writer).await;
    let split = SplitPartitionRequest {
        partition: "p3".into(),
        ..Default::default()
    };
    let kind = "meridian.v1.SplitPartitionRequest";
    let answered = asking.call_for(
        SPLIT_PARTITION,
        kind,
        split.encode_to_vec(),
        None,
        within,
        "person-1",
    );
    let said = String::from_utf8(answered.await.unwrap().1).unwrap();
    assert_eq!(said, "split at g1");
}
