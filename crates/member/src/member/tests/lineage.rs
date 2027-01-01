//! A reader of a store whose heads say their owner's token (M2 section 5),
//! through a restore, a raise, and a deposed writer.

use meridian_bus::read_after::{Head, Position};

use super::*;

mod deposed;
mod marked;
mod not_now;
mod prompted;

fn at(generation: u32, epoch: u64, sequence: u64) -> Head {
    Head {
        generation,
        epoch,
        sequence,
        ..Head::default()
    }
}

/// The primary's rows of P0: its record's head under `token`, or, with none,
/// as a store whose heads say none. Those of `others` under theirs.
struct Rows {
    record: Arc<Record>,
    token: Mutex<Option<(u32, u64)>>,
    others: HashMap<String, (u32, u64)>,
    /// Where another database let P0 go, under no token; 0 where none did.
    let_go: AtomicU64,
    /// Whether its owner's is let go too: from its move's close to its open.
    closed: AtomicBool,
    asked: AtomicU64,
    refused: AtomicBool,
    /// Whether a read of the rows named alone is refused.
    named_refused: AtomicBool,
    /// Done once, as the rows are read and before the reader has them.
    then: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Position for Rows {
    fn heads(&self, partitions: &[String]) -> Result<HashMap<String, u64>, String> {
        let heads = self.heads_under_tokens(partitions)?;
        Ok(heads.into_iter().map(|(p, at)| (p, at.sequence)).collect())
    }

    /// Those named, each of the database the record places it in alone, as
    /// the book reads them; with none named, every one over its databases.
    fn heads_under_tokens(&self, named: &[String]) -> Result<HashMap<String, Head>, String> {
        let alone = !named.is_empty() && self.named_refused.load(Ordering::SeqCst);
        if alone || self.refused.load(Ordering::SeqCst) {
            return Err("the database does not answer".into());
        }
        let first = self.token.lock().unwrap().unwrap_or_default();
        let others = self.others.clone().into_iter();
        let heads = &self.record.shape.lock().unwrap().heads;
        let row = |(partition, token): (String, (u32, u64))| {
            let row = at(token.0, token.1, heads[&partition]);
            (partition, row)
        };
        let mut owned: HashMap<_, _> = others.chain([("P0".to_string(), first)]).map(row).collect();
        if let Some(head) = owned.get_mut("P0") {
            head.let_go = self.closed.load(Ordering::SeqCst);
        }
        if !named.is_empty() {
            owned.retain(|partition, _| named.contains(partition));
            return Ok(owned);
        }
        let copy = Head {
            let_go: true,
            ..self.let_go.load(Ordering::SeqCst).into()
        };
        let copies = (copy.sequence > 0).then(|| ("P0".to_string(), copy));
        let copies = copies.into_iter().collect();
        Ok(Head::over([(0, owned), (1, copies)], |_| Some(0)))
    }

    fn all_heads(&self) -> Option<Result<HashMap<String, u64>, String>> {
        Some(self.heads(&[]))
    }

    fn all_heads_under_tokens(&self) -> Option<Result<HashMap<String, Head>, String>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let rows = self.heads_under_tokens(&[]);
        if let Some(then) = self.then.lock().unwrap().take() {
            then();
        }
        Some(rows)
    }
}

struct Reader {
    bus: Arc<Bus>,
    rows: Arc<Rows>,
    followed: Arc<Followed>,
    applied: Arc<Applied>,
}

impl Reader {
    /// A reader that stands at `start`, its writer not asked yet; `then` is
    /// done as it first reads the rows, given its bus.
    async fn of(
        record: &Arc<Record>,
        token: Option<(u32, u64)>,
        start: Head,
        then: impl FnOnce(&Bus) + Send + 'static,
    ) -> Self {
        Self::beside(record, token, start, &[], then).await
    }

    /// The same, standing in `others` too at their rows' own heads. One that
    /// starts at a let-go row has that row beside it from then on; its
    /// owner's is let go too where that row says a token, its move's source.
    async fn beside(
        record: &Arc<Record>,
        token: Option<(u32, u64)>,
        start: Head,
        others: &[(&str, Head)],
        then: impl FnOnce(&Bus) + Send + 'static,
    ) -> Self {
        let bus = Arc::new(Bus::single(
            "member-test-tokens",
            Arc::new(meridian_bus::MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        let domain = record.domain();
        let publishes = bus.clone();
        let rows = Arc::new(Rows {
            record: record.clone(),
            token: Mutex::new(token),
            others: (others.iter())
                .map(|(p, at)| (p.to_string(), (at.generation, at.epoch)))
                .collect(),
            let_go: AtomicU64::new(start.sequence * u64::from(start.let_go)),
            closed: AtomicBool::new(start.let_go && start.epoch != 0),
            asked: AtomicU64::new(0),
            refused: AtomicBool::new(false),
            named_refused: AtomicBool::new(false),
            then: Mutex::new(Some(Box::new(move || then(&publishes)))),
        });
        let applied = Arc::new(Applied::default());
        let others = others.iter().map(|(p, at)| (p.to_string(), *at));
        let followed = Followed::from_heads(others.chain([("P0".to_string(), start)]));
        meridian_changes::serve(&bus, domain, record.clone());
        Member::reader_of("bor", domain, Duration::from_secs(5))
            .read(&bus, followed.clone(), applied.clone(), rows.clone())
            .unwrap();
        let reader = Self {
            bus,
            rows,
            followed,
            applied,
        };
        until("the rows read once", || reader.asked() > 0).await;
        reader
    }

    fn asked(&self) -> u64 {
        self.rows.asked.load(Ordering::SeqCst)
    }

    fn stands(&self) -> Head {
        self.stands_in("P0")
    }

    fn stands_in(&self, partition: &str) -> Head {
        let at = self.followed.heads_under_tokens(&[partition.into()]);
        Head {
            let_go: false,
            ..at.unwrap()[partition]
        }
    }

    fn resets(&self) -> usize {
        self.applied.resets.lock().unwrap().len()
    }

    /// Each catch-up asked of the writer.
    fn read(&self) -> Vec<(String, u64)> {
        self.rows.record.shape.lock().unwrap().asked.clone()
    }

    fn changes(&self) -> Vec<u64> {
        self.applied.changes.lock().unwrap().clone()
    }

    async fn stands_at(&self, head: Head) {
        until(&format!("P0 at {head}"), || self.stands() == head).await;
    }
}

/// `sequence` of P0 as an owner at `epoch` wrote it.
fn written(record: &Record, sequence: u64, epoch: u64) -> Change {
    Change {
        epoch,
        ..record.change("P0", sequence)
    }
}

/// CTO 1226v, break 1: a restore lost 91 and 92, and the new take minted the
/// lost epoch again and took 91; the old pages were still in the reader's
/// buffer, the second following on from the restored 91.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_buffered_before_a_restore_is_never_followed_under_its_generation() {
    let record = Record::of(&[("P0", 90)]);
    let old = [written(&record, 91, 5), written(&record, 92, 5)];
    let restored = record.clone();
    let buffered = move |bus: &Bus| {
        for (after, change) in (90..).zip(old) {
            meridian_changes::publish(bus, "book", after, &[change]);
        }
        restored.lose("P0", 91, 5);
        restored.head("P0", 91);
    };
    let reader = Reader::of(&record, Some((2, 5)), at(1, 5, 90), buffered).await;
    reader.stands_at(at(2, 5, 91)).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(reader.stands(), at(2, 5, 91));
    assert_eq!(reader.resets(), 1);
    assert!(reader.read().is_empty(), "no old page was handled");

    // What the restored record takes next is heard on the new subscription.
    record.head("P0", 92);
    meridian_changes::publish(&reader.bus, "book", 91, &[written(&record, 92, 5)]);
    reader.stands_at(at(2, 5, 92)).await;
}

/// A writer frozen between its commit and its publish, through a restore
/// that lost the commit and minted its epoch again: its page comes on the
/// new subscription, under the token the reader says, and follows on from
/// the row it was held from.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_the_record_lost_is_never_applied_as_the_first_since_a_reset() {
    let record = Record::of(&[("P0", 90)]);
    let lost = written(&record, 91, 5);
    record.lose("P0", 91, 5);
    let reader = Reader::of(&record, Some((2, 5)), at(1, 5, 90), |_| {}).await;
    reader.stands_at(at(2, 5, 90)).await;
    meridian_changes::publish(&reader.bus, "book", 90, &[lost]);
    until("the lost page read from the writer", || {
        assert_eq!(reader.stands(), at(2, 5, 90));
        !reader.read().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(reader.stands(), at(2, 5, 90));
    assert!(reader.changes().is_empty());
    until("ready, the gap ended at the record's head", || {
        said().lag_ms() == 0
    })
    .await;

    record.head("P0", 91);
    meridian_changes::publish(&reader.bus, "book", 90, &[written(&record, 91, 5)]);
    reader.stands_at(at(2, 5, 91)).await;
    assert_eq!(reader.changes(), [91]);
}

/// A quiet partition's first page after a start costs one read of the
/// writer, and those after it none; the rows are not asked for it.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_page_after_a_start_costs_one_read() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 6);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    let asked = reader.asked();
    for sequence in 91..=93 {
        record.head("P0", sequence);
        let page = [written(&record, sequence, 6)];
        meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
        reader.stands_at(at(1, 6, sequence)).await;
    }
    assert_eq!(reader.read(), [("P0".to_string(), 90)]);
    assert_eq!(
        (reader.changes(), reader.asked()),
        (vec![91, 92, 93], asked)
    );
}

/// The reader, behind the record's 100 under an older token, says it reached
/// `session` only once it holds 100, from the row.
async fn is_reached_only_from_the_row(token: (u32, u64), session: Head) {
    let record = Record::of(&[("P0", 100)]);
    let reader = Reader::of(&record, Some(token), at(1, 5, 85), |_| {}).await;
    until("the session's place reached", || {
        let stands = reader.stands();
        assert!(!stands.reached(&session) || stands.sequence >= 100);
        stands.reached(&session)
    })
    .await;
    assert_eq!(reader.stands(), at(token.0, token.1, 100));
    assert_eq!(
        reader.resets(),
        1,
        "what it held under the old token is dropped"
    );
}

/// CTO 1226v, break 2: a restore that lost nothing, the epoch minted again.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_lost_nothing_is_said_only_with_all_the_record_holds() {
    is_reached_only_from_the_row((2, 5), at(1, 5, 100)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raise_that_lost_nothing_is_said_only_with_all_the_record_holds() {
    is_reached_only_from_the_row((1, 6), at(1, 5, 100)).await;
}

/// A deposed writer publishes, after the look, a page the record lost, once
/// a change was applied that it follows on from.
#[tokio::test(flavor = "multi_thread")]
async fn a_deposed_writers_page_after_the_look_is_never_applied() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 6);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 5, 90), |_| {}).await;
    reader.stands_at(at(1, 6, 90)).await;
    record.head("P0", 91);
    meridian_changes::publish(&reader.bus, "book", 90, &[written(&record, 91, 6)]);
    reader.stands_at(at(1, 6, 91)).await;
    meridian_changes::publish(&reader.bus, "book", 91, &[written(&record, 92, 5)]);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(reader.stands(), at(1, 6, 91));

    record.head("P0", 92);
    meridian_changes::publish(&reader.bus, "book", 91, &[written(&record, 92, 6)]);
    reader.stands_at(at(1, 6, 92)).await;
}

/// The writer and one deposed answer by turns: each change of the epoch has
/// the rows read, and nothing is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn an_epoch_that_goes_up_and_down_resets_nothing_whose_token_stands() {
    let record = Record::of(&[("P0", 90)]);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    for epoch in [5, 6, 5] {
        let asked = reader.asked();
        record.shape(|shape| shape.control_epoch = epoch);
        until("the rows read again", || reader.asked() > asked).await;
    }
    assert_eq!((reader.stands(), reader.resets()), (at(1, 6, 90), 0));
}

/// The rows unread, it follows on as one whose store says no token does,
/// under the token it said, its marks saying none; and takes the row's once
/// it is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_cannot_be_read_leaves_the_old_token_until_it_is() {
    let record = Record::of(&[("P0", 90)]);
    let reader = Reader::of(&record, Some((1, 5)), at(1, 5, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.refused.store(true, Ordering::SeqCst);
    record.head("P0", 91);
    meridian_changes::publish(&reader.bus, "book", 90, &[written(&record, 91, 6)]);
    reader.stands_at(at(1, 5, 91)).await;
    assert_eq!((reader.mark(), reader.resets()), (91.into(), 0));

    *reader.rows.token.lock().unwrap() = Some((1, 6));
    reader.rows.refused.store(false, Ordering::SeqCst);
    reader.stands_at(at(1, 6, 91)).await;
    assert_eq!((reader.mark(), reader.resets()), (at(1, 6, 91), 1));
}

/// A record whose owner's failover lost 86 to 90 of P0, then took 86 again
/// under epoch 7, another database's let-go row of it still at 90, its
/// owner's let go too where its move has `closed` it; and a reader that stood
/// at (1,6,90), 90 applied where it `applied` any.
async fn beside_a_let_go_row(applied: bool, closed: bool) -> (Arc<Record>, Reader) {
    let record = Record::of(&[("P0", 90)]);
    record.shape(|shape| (shape.lost_from, shape.epoch) = (86, 6));
    let start = at(1, 6, if applied { 89 } else { 90 });
    let reader = Reader::of(&record, Some((1, 6)), start, |_| {}).await;
    if applied {
        let page = [record.change("P0", 90)];
        meridian_changes::publish(&reader.bus, "book", 89, &page);
        reader.stands_at(at(1, 6, 90)).await;
        assert_eq!(reader.changes(), [90]);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.let_go.store(90, Ordering::SeqCst);
    reader.rows.closed.store(closed, Ordering::SeqCst);
    *reader.rows.token.lock().unwrap() = Some((1, 7));
    record.lose("P0", 86, 7);
    record.head("P0", 86);
    (record, reader)
}

/// CTO 1227b, A1: the row read says no token, so it decides nothing, and the
/// page of the higher epoch has what was applied read back, as in a store
/// whose heads say none. The rows are not read again for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_says_no_token_leaves_a_lost_tail_to_the_read_back() {
    let (record, reader) = beside_a_let_go_row(true, true).await;
    let stale = Change {
        digest: vec![9; 32],
        ..written(&record, 87, 6)
    };
    let asked = reader.asked();
    meridian_changes::publish(&reader.bus, "book", 85, &[written(&record, 86, 7)]);
    // Under the token last said: a mark of the owner's is not reached by it.
    reader.stands_at(at(1, 6, 86)).await;
    // Dropped and held from the record's head, 86 loaded as it is read.
    assert_eq!((reader.changes(), reader.resets()), (vec![90], 1));
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(
        reader.asked(),
        asked + 1,
        "the let-go row brings no more reads"
    );

    // The deposed owner's page of what was lost does not follow on.
    meridian_changes::publish(&reader.bus, "book", 86, &[stale]);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(reader.changes(), [90]);
    // Every page after is followed; the row open again, the owner's token is
    // said once a read naming it finds the reader behind.
    for next in 87..=91 {
        record.head("P0", next);
        meridian_changes::publish(&reader.bus, "book", next - 1, &[written(&record, next, 7)]);
        reader.stands_at(at(1, 6, next)).await;
    }
    assert_eq!(reader.changes(), [90, 87, 88, 89, 90, 91]);
    reader.rows.closed.store(false, Ordering::SeqCst);
    // 92's page is lost; and no commit told on this bus reaches it.
    record.head("P0", 92);
    let naming = meridian_pb::v1::Watermark {
        partitions: vec![meridian_pb::v1::PartitionSequence {
            partition: "P0".into(),
            sequence: 92,
            epoch: 7,
            generation: 1,
        }],
    };
    let bus = reader.bus.clone();
    let hold = move || {
        let topic = "platform.book.query.list-orders";
        bus.reads_after().hold(topic, &naming)
    };
    let held = tokio::task::spawn_blocking(hold).await.unwrap();
    assert_eq!(held, Ok(meridian_bus::read_after::Held::FromPrimary));
    reader.stands_at(at(1, 7, 92)).await;
}

/// The review of 59dcc6e2, finding 1: the owner's row open, it decides,
/// though the let-go one is past it. Before, the look took the let-go row and
/// decided nothing, while the row a page's epoch is held to was the owner's:
/// 87 was refused at every tick, and the reader never came past 86.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_tail_is_held_from_its_owners_row_beside_a_let_go_one_past_it() {
    let (record, reader) = beside_a_let_go_row(true, false).await;
    meridian_changes::publish(&reader.bus, "book", 85, &[written(&record, 86, 7)]);
    reader.stands_at(at(1, 7, 86)).await;
    for next in 87..=91 {
        record.head("P0", next);
        meridian_changes::publish(&reader.bus, "book", next - 1, &[written(&record, next, 7)]);
        reader.stands_at(at(1, 7, next)).await;
    }
    assert_eq!(reader.changes(), [90, 87, 88, 89, 90, 91]);
    assert_eq!(reader.resets(), 1, "dropped once, 86 loaded as it is read");
}

/// The same review, finding 2: a reader that stood at the let-go row, past
/// its owner's, when it started. It drops what it holds and stands at the
/// owner's, so no read naming the owner's 86 is answered from a book that
/// lacks it. Before, 86's page was passed over as one it held.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_begun_from_a_let_go_row_is_held_from_its_owners() {
    let record = Record::of(&[("P0", 85), ("P1", 3)]);
    record.shape(|shape| shape.epoch = 7);
    let others = [("P1", at(1, 7, 3))];
    let start = Head {
        let_go: true,
        ..at(1, 0, 90)
    };
    let reader = Reader::beside(&record, Some((1, 7)), start, &others, |_| {}).await;
    record.head("P0", 86);
    meridian_changes::publish(&reader.bus, "book", 85, &[written(&record, 86, 7)]);
    reader.stands_at(at(1, 7, 86)).await;
    assert!(reader.resets() > 0, "what it held of P0 is dropped");
}

/// A reader begun at (1,6,90), from the row of a move's source between its
/// close and its open, and the target then `opened` it under (1,5): its
/// group's epoch there, which nothing holds above the source's.
async fn begun_in_a_moves_window(record: &Arc<Record>) -> Reader {
    let start = Head {
        let_go: true,
        ..at(1, 6, 90)
    };
    let reader = Reader::of(record, Some((1, 6)), start, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((reader.stands(), reader.resets()), (at(1, 6, 90), 0));
    *reader.rows.token.lock().unwrap() = Some((1, 5));
    reader.rows.closed.store(false, Ordering::SeqCst);
    record.head("P0", 91);
    reader
}

/// CTO 1227m, the token: a page of the target's epoch, not above the closing
/// one, has the rows read, and the reader is held from the owner's. Without,
/// it applied the new owner's changes while it said the source's token. The
/// rows are asked no more once an owner's decided.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_begun_in_a_moves_window_looks_at_its_next_page_whatever_its_epoch() {
    let record = Record::of(&[("P0", 90)]);
    record.shape(|shape| shape.epoch = 5);
    let reader = begun_in_a_moves_window(&record).await;
    let asked = reader.asked();
    meridian_changes::publish(&reader.bus, "book", 90, &[written(&record, 91, 5)]);
    reader.stands_at(at(1, 5, 91)).await;
    assert_eq!((reader.asked(), reader.resets()), (asked + 1, 1));
    for next in 92..=94 {
        record.head("P0", next);
        meridian_changes::publish(&reader.bus, "book", next - 1, &[written(&record, next, 5)]);
        reader.stands_at(at(1, 5, next)).await;
    }
    assert_eq!((reader.asked(), reader.resets()), (asked + 1, 1));
}

/// The readers' review, F4: the target's rows do not answer this reader while
/// its writer publishes. The first page has them asked, which decides
/// nothing; the pages after it go to the writer and ask nothing, and a tick
/// decides once they answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_look_that_did_not_decide_a_let_go_row_leaves_it_to_the_tick() {
    let record = Record::of(&[("P0", 90)]);
    record.shape(|shape| shape.epoch = 5);
    let reader = begun_in_a_moves_window(&record).await;
    reader.rows.refused.store(true, Ordering::SeqCst);
    let asked = reader.asked();
    for next in 91..=95 {
        record.head("P0", next);
        meridian_changes::publish(&reader.bus, "book", next - 1, &[written(&record, next, 5)]);
        until("its page applied", || {
            reader.changes().last() == Some(&next)
        })
        .await;
    }
    let looks = reader.asked() - asked;
    assert!(looks <= 2, "one look and a tick's at most, not {looks}");
    assert_eq!(reader.stands(), at(1, 6, 95), "nothing decided");
    reader.rows.refused.store(false, Ordering::SeqCst);
    reader.stands_at(at(1, 5, 95)).await;
}

/// So does one whose row was read, let go still, for a late page of the
/// move's source: the open is found with no page more.
#[tokio::test(flavor = "multi_thread")]
async fn a_let_go_row_left_to_the_tick_is_decided_with_no_page_more() {
    let record = Record::of(&[("P0", 90)]);
    record.shape(|shape| shape.epoch = 6);
    let start = Head {
        let_go: true,
        ..at(1, 6, 90)
    };
    let reader = Reader::of(&record, Some((1, 6)), start, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = reader.asked();
    meridian_changes::publish(&reader.bus, "book", 89, &[written(&record, 90, 6)]);
    until("the late page's look", || reader.asked() > asked).await;
    *reader.rows.token.lock().unwrap() = Some((1, 5));
    reader.rows.closed.store(false, Ordering::SeqCst);
    reader.stands_at(at(1, 5, 90)).await;
}

/// The same found by the tick, with no page: the writer's epoch rose.
#[tokio::test(flavor = "multi_thread")]
async fn an_epoch_risen_reads_back_a_partition_whose_row_says_no_token() {
    let (record, reader) = beside_a_let_go_row(true, true).await;
    record.shape(|shape| shape.control_epoch = 7);
    reader.stands_at(at(1, 6, 86)).await;
    assert_eq!(reader.resets(), 1);
    let asked = reader.asked();
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(reader.asked() <= asked + 1, "read at every tick");
}

/// With nothing applied since its start, a page below where it stands says
/// nothing, as in a store whose heads say no token: the writer's risen epoch
/// has it read back.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_that_applied_nothing_reads_back_as_the_epoch_rises() {
    let (record, reader) = beside_a_let_go_row(false, true).await;
    meridian_changes::publish(&reader.bus, "book", 85, &[written(&record, 86, 7)]);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!((reader.stands(), reader.resets()), (at(1, 6, 90), 0));
    record.shape(|shape| shape.control_epoch = 7);
    reader.stands_at(at(1, 6, 86)).await;
    assert_eq!(reader.resets(), 1);
}

/// The lake's heads say no token: its rows are read as it reconciles, once at
/// the start and once after the epoch rose, and nothing held is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_whose_stores_heads_say_no_token_reads_back_as_before() {
    let record = Record::of(&[("P0", 90)]);
    record.shape(|shape| shape.lake = true);
    let reader = Reader::of(&record, None, 90.into(), |_| {}).await;
    record.shape(|shape| shape.control_epoch = 1);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(reader.asked(), 1, "an epoch gone down asks nothing");
    record.shape(|shape| shape.control_epoch = 3);
    until("reconciled after the read-back", || reader.asked() == 2).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!((reader.asked(), reader.stands()), (2, 90.into()));
    assert_eq!(reader.resets(), 0);

    // A first page is applied as it is heard, with no read of the writer.
    record.head("P0", 91);
    meridian_changes::publish(&reader.bus, "lake", 90, &[written(&record, 91, 3)]);
    reader.stands_at(91.into()).await;
    assert!(reader.read().is_empty());
}

/// A page of P0 under a later token brings a look at the rows, which finds
/// the record of another generation and subscribes to the tail again: a page
/// of P1 heard on the old one goes with it. P1's own token and the writer's
/// epoch stand, so no page and no answer says it is behind.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_lost_with_the_tail_a_look_subscribed_to_again_is_read() {
    let record = Record::of(&[("P0", 90), ("P1", 90)]);
    record.lose("P0", 91, 5);
    let beside = [("P1", at(1, 5, 90))];
    let reader = Reader::beside(&record, Some((1, 5)), at(1, 5, 90), &beside, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    let (publishes, wrote) = (reader.bus.clone(), record.clone());
    *reader.rows.then.lock().unwrap() = Some(Box::new(move || {
        wrote.head("P1", 91);
        let page = Change {
            epoch: 5,
            ..wrote.change("P1", 91)
        };
        meridian_changes::publish(&publishes, "book", 90, &[page]);
    }));
    *reader.rows.token.lock().unwrap() = Some((2, 6));
    record.head("P0", 91);
    meridian_changes::publish(&reader.bus, "book", 90, &[written(&record, 91, 6)]);
    reader.stands_at(at(2, 6, 91)).await;
    until("P1 read to its head", || {
        reader.stands_in("P1") == at(1, 5, 91)
    })
    .await;
}

/// A restore the reader was heard answering through minted the epoch again,
/// and wrote past where the reader stands: no answer and no page's epoch says
/// so, and what the record took does not follow on from what was applied. The
/// rows are asked, once a tick while a page is so refused, and it starts
/// again from the new generation's.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_the_chain_refuses_has_the_rows_asked() {
    let record = Record::of(&[("P0", 89)]);
    let reader = Reader::of(&record, Some((1, 2)), at(1, 2, 89), |_| {}).await;
    record.head("P0", 90);
    meridian_changes::publish(&reader.bus, "book", 89, &[written(&record, 90, 2)]);
    reader.stands_at(at(1, 2, 90)).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let asked = reader.asked();

    // Refused though its token stands, as a change corrupt is.
    record.lose("P0", 86, 2);
    record.head("P0", 91);
    let page: Vec<Change> = (86..=91).map(|at| written(&record, at, 2)).collect();
    meridian_changes::publish(&reader.bus, "book", 85, &page);
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let looks = reader.asked() - asked;
    assert!((1..=5).contains(&looks), "once a tick: {looks}");
    assert_eq!((reader.stands(), reader.resets()), (at(1, 2, 90), 0));
    assert!(said().lag_ms() > 0, "behind while it is refused");

    *reader.rows.token.lock().unwrap() = Some((2, 2));
    reader.stands_at(at(2, 2, 91)).await;
    assert_eq!((reader.resets(), reader.changes()), (1, vec![90]));
}

/// A writer that answers its control ask and no read, two partitions with
/// nothing applied since the start, and 40 pages of each: a page's read holds
/// the tail 5 s, and before each page had one, 400 s in all. A partition is
/// read once a tick, so the last page heard, of a third, is soon handled.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_answers_no_read_is_asked_once_a_tick_for_a_partition() {
    let record = Record::of(&[("P0", 90), ("P1", 90), ("P2", 90)]);
    let beside = [("P1", at(1, 2, 90)), ("P2", at(1, 2, 90))];
    let reader = Reader::beside(&record, Some((1, 2)), at(1, 2, 90), &beside, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    record.shape(|shape| shape.hang = ["P1", "P2"].map(String::from).into());
    for sequence in 91..=130 {
        for partition in ["P1", "P2"] {
            record.head(partition, sequence);
            let page = [record.change(partition, sequence)];
            meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
        }
    }
    record.head("P0", 91);
    meridian_changes::publish(&reader.bus, "book", 90, &[record.change("P0", 91)]);
    let began = Instant::now();
    while reader.stands() != at(1, 2, 91) {
        assert!(began.elapsed() < Duration::from_secs(60), "the tail held");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (asked, mut ticks) = {
        let shape = record.shape.lock().unwrap();
        (shape.asked.clone(), shape.ticks.clone())
    };
    ticks.push(asked.len());
    for tick in ticks.windows(2) {
        let mut read = asked[tick[0]..tick[1]].to_vec();
        let asks = read.len();
        read.sort();
        read.dedup();
        assert_eq!(read.len(), asks, "one read a partition a tick: {asked:?}");
    }

    // Read whole once the writer answers, from between two reads: one begun
    // before then takes its 5 s first.
    until("the read under way timed out", || {
        let hung = record.shape.lock().unwrap().hung.last().copied();
        hung.is_none_or(|began| began.elapsed() > Duration::from_millis(5_050))
    })
    .await;
    record.shape(|shape| shape.hang.clear());
    for partition in ["P1", "P2"] {
        until("read to its head", || {
            reader.stands_in(partition) == at(1, 2, 130)
        })
        .await;
    }
}

/// P0 refused under a token that stands, as a change corrupt is, and two
/// partitions whose rows are ahead while the writer answers no read of
/// theirs. The refused one is read once a tick and warned of once; the look
/// it asks for is no reason to read every partition behind, 5 s each, the
/// tail held meanwhile.
#[test]
fn a_refused_page_brings_no_read_of_another_partition() {
    let warned = Warned::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer({
            let warned = warned.clone();
            move || warned.clone()
        });
    let dispatch = tracing::Dispatch::new(subscriber.finish());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(move || std::mem::forget(tracing::dispatcher::set_default(&dispatch)))
        .build()
        .unwrap();
    runtime.block_on(async {
        let record = Record::of(&[("P0", 89), ("P1", 90), ("P2", 90), ("P3", 90)]);
        let beside = ["P1", "P2", "P3"].map(|partition| (partition, at(1, 2, 90)));
        let reader = Reader::beside(&record, Some((1, 2)), at(1, 2, 89), &beside, |_| {}).await;
        for (partition, sequence) in [("P0", 90), ("P3", 91)] {
            record.head(partition, sequence);
            let page = [record.change(partition, sequence)];
            meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
        }
        reader.stands_at(at(1, 2, 90)).await;
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        record.shape(|shape| shape.hang = ["P1", "P2"].map(String::from).into());
        record.head("P1", 91);
        record.head("P2", 91);
        // Every partition's chain is another from here on: P3's as it was.
        let next = record.change("P3", 92);
        record.lose("P0", 86, 2);
        record.head("P0", 91);
        let before = reader.read().len();
        let page: Vec<Change> = (86..=91).map(|at| written(&record, at, 2)).collect();
        meridian_changes::publish(&reader.bus, "book", 85, &page);
        tokio::time::sleep(Duration::from_millis(2_500)).await;

        record.head("P3", 92);
        meridian_changes::publish(&reader.bus, "book", 91, &[next]);
        let began = Instant::now();
        while reader.stands_in("P3") != at(1, 2, 92) {
            assert!(began.elapsed() < Duration::from_secs(5), "the tail held");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(2_000)).await;
        let read = reader.read().split_off(before);
        assert!(read.iter().all(|(of, _)| of == "P0"), "{read:?}");
        assert!((3..=7).contains(&read.len()), "once a tick: {read:?}");
        assert_eq!(warned.count("could not be read"), 1);
        assert!(said().lag_ms() > 0, "behind while it is refused");
    });
}

/// [`until`], within `seconds`: past reads that time out.
async fn within(seconds: u64, what: &str, held: impl Fn() -> bool) {
    let began = Instant::now();
    while !held() {
        let waited = began.elapsed() < Duration::from_secs(seconds);
        assert!(waited, "{what}: not within {seconds} s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Sixteen partitions with nothing applied since the start, a page of each,
/// and a writer that answers no read: the first page's read holds the tail
/// 5 s, never each partition's in turn, 80 s in all. The last page heard, of
/// a partition that follows on, is soon handled.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_answers_no_read_holds_the_tail_for_one_partitions() {
    let names: Vec<String> = (1..=16).map(|each| format!("P{each}")).collect();
    let beside: Vec<(&str, Head)> = names.iter().map(|p| (p.as_str(), at(1, 2, 90))).collect();
    let every: Vec<(&str, u64)> = (beside.iter().map(|(p, _)| (*p, 90)))
        .chain([("P0", 90)])
        .collect();
    let record = Record::of(&every);
    let reader = Reader::beside(&record, Some((1, 2)), at(1, 2, 90), &beside, |_| {}).await;
    let heard = |partition: &str, sequence: u64| {
        record.head(partition, sequence);
        let page = [record.change(partition, sequence)];
        meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
    };
    heard("P0", 91);
    reader.stands_at(at(1, 2, 91)).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    record.shape(|shape| shape.hang = names.iter().cloned().collect());
    for partition in &names {
        heard(partition, 91);
    }
    heard("P0", 92);
    within(60, "the tail let go", || reader.stands() == at(1, 2, 92)).await;

    // Read whole once the writer answers.
    record.shape(|shape| shape.hang.clear());
    for partition in &names {
        within(20, "read to its head", || {
            reader.stands_in(partition) == at(1, 2, 91)
        })
        .await;
    }
}

/// After a read that timed out, one read the writer answers is enough for a
/// page missed to be read as it is heard again, though another partition's
/// reads still go unanswered: left to the ticks, each would wait for one.
#[tokio::test(flavor = "multi_thread")]
async fn one_answer_of_the_writer_has_pages_missed_read_as_they_are_heard() {
    let record = Record::of(&[("P0", 90), ("P1", 90), ("P2", 90)]);
    let beside = [("P1", at(1, 2, 90)), ("P2", at(1, 2, 90))];
    let reader = Reader::beside(&record, Some((1, 2)), at(1, 2, 90), &beside, |_| {}).await;
    let heard = |partition: &str, sequence: u64| {
        record.head(partition, sequence);
        let page = [record.change(partition, sequence)];
        meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
    };
    heard("P0", 91);
    reader.stands_at(at(1, 2, 91)).await;
    record.shape(|shape| shape.hang = ["P1", "P2"].map(String::from).into());
    heard("P1", 91);
    heard("P2", 91);
    within(20, "both asked for", || {
        ["P1", "P2"]
            .iter()
            .all(|p| reader.read().iter().any(|(of, _)| of == p))
    })
    .await;

    record.shape(|shape| shape.hang.retain(|p| p != "P1"));
    within(20, "P1 read", || reader.stands_in("P1") == at(1, 2, 91)).await;
    let began = Instant::now();
    for missed in [93, 95, 97, 99, 101] {
        heard("P0", missed);
        within(20, "P0 read", || reader.stands() == at(1, 2, missed)).await;
    }
    let took = began.elapsed();
    assert!(took < Duration::from_secs(12), "a tick a page: {took:?}");
}
