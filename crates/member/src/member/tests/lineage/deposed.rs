//! What a writer deposed publishes late, or the record lost: never held over
//! what the record took, and never waited for.

use super::*;

/// The sequence and epoch of each change applied.
#[derive(Default)]
struct Epochs(Mutex<Vec<(u64, u64)>>);

impl Apply for Epochs {
    fn apply(&self, _: &str, changes: &[Change]) {
        let changes = changes.iter().map(|c| (c.sequence, c.epoch));
        self.0.lock().unwrap().extend(changes);
    }
    fn reset(&self, _: &str) {}
    fn let_go(&self, _: &str, _: &[Change]) {}
}

/// The review of af40131f..bb419d93, finding 1: the lake's heads say no
/// token and its changes no chain, so a deposed writer's page that follows
/// on by number is told by its epoch alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_lake_page_of_a_lower_epoch_than_the_last_applied_is_read_from_the_writer() {
    let record = Record::lake_of(&[("P0", 90)]);
    let bus = Arc::new(Bus::single(
        "member-test-deposed",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    meridian_changes::serve(&bus, "lake", record.clone());
    let applied = Arc::new(Epochs::default());
    let followed = Followed::from_heads([("P0".to_string(), 90)]);
    Member::reader_of("lake", "lake", Duration::from_secs(1))
        .read(&bus, followed.clone(), applied.clone(), record.primary())
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    // 91 and 92 of epoch 6 lost, and 91 taken again.
    record.lose("P0", 91, 6);
    let late = record.change("P0", 92);
    record.lose("P0", 91, 7);
    record.shape(|shape| shape.control_epoch = 7);
    record.head("P0", 91);
    meridian_changes::publish(&bus, "lake", 90, &[record.change("P0", 91)]);
    // The tick that sees the epoch rise passes.
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    assert_eq!(*applied.0.lock().unwrap(), [(91, 7)]);

    meridian_changes::publish(&bus, "lake", 91, &[late]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    record.head("P0", 92);
    meridian_changes::publish(&bus, "lake", 91, &[record.change("P0", 92)]);
    until("at 92", || followed.heads()["P0"] == 92).await;
    assert_eq!(*applied.0.lock().unwrap(), [(91, 7), (92, 7)]);
    until("no gap left", || said().lag_ms() == 0).await;
}

/// A partition that goes on under a lower epoch, as after a move undone:
/// its first page costs one read, and those after it none.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_that_goes_on_under_a_lower_epoch_costs_one_read() {
    let record = Record::of(&[("P0", 90)]);
    let reader = Reader::of(&record, None, 90.into(), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    record.lose("P0", 91, 7);
    let page = |sequence, epoch| {
        record.shape(|shape| shape.epoch = epoch);
        record.head("P0", sequence);
        let page = [record.change("P0", sequence)];
        meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
    };
    page(91, 7);
    reader.stands_at(91.into()).await;
    assert!(reader.read().is_empty());
    for sequence in 92..=94 {
        page(sequence, 6);
        reader.stands_at(sequence.into()).await;
    }
    assert_eq!(reader.read(), [("P0".to_string(), 91)]);
    assert_eq!(
        (reader.changes(), reader.resets()),
        (vec![91, 92, 93, 94], 0)
    );
    until("no gap left", || said().lag_ms() == 0).await;
}

/// The same review, question 3: the lost page is heard first, and the look
/// it brings holds the partition from a row below it.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_page_whose_look_moves_the_reader_below_it_costs_one_read() {
    let record = Record::of(&[("P0", 90)]);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let lost = written(&record, 91, 7);
    record.lose("P0", 90, 8);
    *reader.rows.token.lock().unwrap() = Some((1, 8));
    meridian_changes::publish(&reader.bus, "book", 90, &[lost]);
    until("the writer read", || !reader.read().is_empty()).await;
    assert_eq!(reader.stands(), at(1, 8, 89));
    until("no gap left", || said().lag_ms() == 0).await;
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(said().lag_ms(), 0);
    assert_eq!(reader.read(), [("P0".to_string(), 89)]);
    assert_eq!((reader.mark(), reader.resets()), (at(1, 8, 89), 1));
    assert!(reader.changes().is_empty());
}
