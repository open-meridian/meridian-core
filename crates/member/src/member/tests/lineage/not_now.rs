//! A writer that answers a read-back "not now" has said nothing of the
//! lineage (CTO 1228f, F5): it is asked again at the next look, and what
//! this member holds stays as it was.

use meridian_pb::v1::RefusalReason;

use super::*;

/// What a read-back of P0 came to.
struct ReadBack {
    /// What each ask of the writer was after.
    asked: Vec<u64>,
    /// Whether P0 is asked again at the next look.
    unchecked: bool,
    struck: bool,
    resets: usize,
    stands: u64,
}

/// P0, held to 90 under its owner's token, read back once from a writer that
/// answers the record's head, 95, and refuses any other read as `refused`.
async fn read_back_refused(refused: String) -> ReadBack {
    let bus = a_bus();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let asks = asked.clone();
    let topic = meridian_changes::read_changes_topic("book");
    bus.serve(&topic, move |envelope| {
        let request =
            meridian_changes::ReadChangesRequest::decode(envelope.payload.as_slice()).unwrap();
        asks.lock().unwrap().push(request.after_sequence);
        if request.after_sequence != i64::MAX as u64 {
            return Err(refused.clone());
        }
        let reply = ReadChangesReply {
            head: 95,
            ..Default::default()
        };
        Ok((
            "meridian.v1.ReadChangesReply".to_string(),
            reply.encode_to_vec(),
        ))
    });
    read_back(&bus, &asked).await
}

fn a_bus() -> Arc<Bus> {
    Arc::new(Bus::single(
        "member-test-not-now",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ))
}

/// A store's change log whose read of changes fails as its database left it,
/// and whose head alone answers, 95: what it was asked is kept.
struct Unread(Arc<Mutex<Vec<u64>>>, ReadError);

impl meridian_changes::ChangeLog for Unread {
    fn read_changes(&self, _: &str, after: u64, _: usize) -> Result<ReadChangesReply, ReadError> {
        self.0.lock().unwrap().push(after);
        if after != i64::MAX as u64 {
            return Err(self.1.clone());
        }
        Ok(ReadChangesReply {
            head: 95,
            ..Default::default()
        })
    }
}

/// [`read_back_refused`], of a writer serving its log as every store does
/// (`meridian_changes::serve`), its read of changes failed as `words`.
async fn read_back_unread(words: &str) -> ReadBack {
    let bus = a_bus();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let log = Unread(asked.clone(), ReadError::Unavailable(words.into()));
    meridian_changes::serve(&bus, "book", Arc::new(log));
    read_back(&bus, &asked).await
}

async fn read_back(bus: &Arc<Bus>, asked: &Mutex<Vec<u64>>) -> ReadBack {
    let record = Record::of(&[("P0", 95)]);
    let apply = Arc::new(Applied::default());
    let following = Following {
        followed: Followed::from_heads([("P0".to_string(), at(1, 5, 90))]),
        apply: apply.clone(),
        primary: record.primary(),
    };
    let mut unchecked = BTreeSet::from(["P0".to_string()]);
    let mut stands = HashMap::from([("P0".to_string(), 90)]);
    let last = applied_of(&written(&record, 90, 5));
    let struck = Lineage {
        bus,
        domain: "book",
        following: Some(&following),
    }
    .read_back(
        &mut unchecked,
        &mut stands,
        &mut HashMap::from([("P0".to_string(), last)]),
        &mut HashMap::new(),
        &mut HashMap::new(),
    )
    .await;
    let asked = asked.lock().unwrap().clone();
    let resets = apply.resets.lock().unwrap().len();
    ReadBack {
        asked,
        unchecked: unchecked.contains("P0"),
        struck: struck.contains("P0"),
        resets,
        stands: stands["P0"],
    }
}

fn asked_again_at_the_next_look(read: &ReadBack) {
    assert_eq!(read.asked, [89], "the head is not asked for");
    assert!(read.unchecked, "P0 is asked again");
    assert!(!read.struck, "its mark keeps its token");
    assert_eq!((read.resets, read.stands), (0, 90), "what it holds stays");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_refused_past_its_deadline_is_asked_again_and_nothing_is_dropped() {
    let refused = meridian_bus::refusal(RefusalReason::DeadlinePassed as i32, "sent 6 s ago");
    asked_again_at_the_next_look(&read_back_refused(refused).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_refused_for_load_is_asked_again_and_nothing_is_dropped() {
    let overloaded = RefusalReason::Overloaded as i32;
    let refused = meridian_bus::refusal_retrying(overloaded, 1, "no room");
    asked_again_at_the_next_look(&read_back_refused(refused).await);
    let unavailable = meridian_bus::RefusalStatus::Unavailable;
    let refused = meridian_bus::refusal_status_retrying(unavailable, 1, "its database is silent");
    asked_again_at_the_next_look(&read_back_refused(refused).await);
}

/// A refusal asking again does not end, its words naming the reasons above:
/// held from the record's head, never asked for ever (CI 42965355676).
#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_refused_by_a_digest_is_held_from_the_records_head() {
    let refused = "change 90 of P0 does not match its digest; not DEADLINE_PASSED or OVERLOADED";
    let read = read_back_refused(refused.into()).await;
    assert_eq!(read.asked, [89, i64::MAX as u64]);
    assert!(!read.unchecked && read.struck);
    assert_eq!((read.resets, read.stands), (1, 95));
}

/// Its writer's database silent at the read-back, or the read cancelled, and
/// answering by the time the head would be asked: P0 is not struck. Each in
/// the words a store's own read fails with (`conformance::refused_reads`).
#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_its_writers_database_did_not_answer_is_asked_again() {
    let ended = "db error: FATAL: terminating connection [sqlstate 57P01]";
    asked_again_at_the_next_look(&read_back_unread(ended).await);
    let cancelled = "db error: ERROR: canceling statement [sqlstate 57014]";
    asked_again_at_the_next_look(&read_back_unread(cancelled).await);
}

/// A digest refused by the writer's store is an answer: no time to ask again
/// is said, and P0 is held from the record's head.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_its_writers_store_refuses_by_a_digest_is_held_from_the_head() {
    let read = read_back_unread("change 90 of partition P0 does not match its digest").await;
    assert_eq!(read.asked, [89, i64::MAX as u64]);
}
