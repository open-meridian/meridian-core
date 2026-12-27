//! What a reader's marks say of a token: only while every change applied
//! since its row was read is of that row's epoch (CTO 1227u, 3).

use meridian_bus::read_after::watermark_of;

use super::*;

impl Reader {
    /// P0 as a reply's watermark says it.
    pub(super) fn mark(&self) -> Head {
        let marks = watermark_of(&self.followed.marks()).partitions;
        Head::from(marks.iter().find(|at| at.partition == "P0").unwrap())
    }

    /// The page of `sequence` alone, as an owner at `epoch` wrote it, heard
    /// and applied.
    async fn hears(&self, sequence: u64, epoch: u64) {
        let record = &self.rows.record;
        record.head("P0", sequence);
        let page = [written(record, sequence, epoch)];
        meridian_changes::publish(&self.bus, "book", sequence - 1, &page);
        until(&format!("{sequence} applied"), || {
            self.changes().last() == Some(&sequence) && self.stands().sequence == sequence
        })
        .await;
    }
}

/// A new owner's changes applied while the rows do not answer: the token last
/// said never wrote them.
#[tokio::test(flavor = "multi_thread")]
async fn a_higher_epochs_changes_are_marked_with_no_token_until_the_row_is_read() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 7);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(reader.mark(), at(1, 6, 90));
    reader.rows.refused.store(true, Ordering::SeqCst);
    for sequence in [91, 92] {
        reader.hears(sequence, 7).await;
        assert_eq!(reader.mark(), sequence.into());
    }
    assert_eq!(
        reader.stands(),
        at(1, 6, 92),
        "what it answers is as before"
    );

    *reader.rows.token.lock().unwrap() = Some((1, 7));
    reader.rows.refused.store(false, Ordering::SeqCst);
    until("its owner's token marked", || reader.mark() == at(1, 7, 92)).await;
}

/// Read back below a let-go row and up to its sequence again, by what its new
/// owner wrote: the sequence is the row's, and what is held is not.
#[tokio::test(flavor = "multi_thread")]
async fn a_let_go_rows_sequence_reached_again_is_marked_with_no_token() {
    let record = Record::of(&[("P0", 90)]);
    let row = Head {
        let_go: true,
        ..at(1, 6, 90)
    };
    let reader = Reader::of(&record, Some((1, 6)), row, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(reader.mark(), at(1, 6, 90));
    reader.rows.refused.store(true, Ordering::SeqCst);
    record.lose("P0", 87, 7);
    record.shape(|shape| shape.control_epoch = 7);
    until("read back to 86", || reader.stands().sequence == 86).await;
    assert_eq!(reader.mark(), 86.into());
    for sequence in 87..=90 {
        reader.hears(sequence, 7).await;
        assert_eq!(reader.mark(), sequence.into());
    }
    assert_eq!(reader.stands(), at(1, 6, 90));
}

/// The new owner's epoch may be the let-go row's own, minted apart from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_past_a_let_go_row_is_marked_with_no_token_at_its_epoch_too() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 6);
    let row = Head {
        let_go: true,
        ..at(1, 6, 90)
    };
    let reader = Reader::of(&record, Some((1, 6)), row, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.hears(91, 6).await;
    assert_eq!(reader.mark(), 91.into());
    reader.rows.closed.store(false, Ordering::SeqCst);
    until("its owner's row read", || reader.mark() == at(1, 6, 91)).await;
}

/// The record lost 90 and took it again: held from the record's head, the
/// sequence the same and the change another's.
#[tokio::test(flavor = "multi_thread")]
async fn a_sequence_taken_again_is_marked_with_no_token() {
    let record = Record::of(&[("P0", 89)]);
    record.lose("P0", 90, 6);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 89), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.hears(90, 6).await;
    assert_eq!((reader.mark(), reader.resets()), (at(1, 6, 90), 0));
    reader.rows.refused.store(true, Ordering::SeqCst);
    record.shape(|shape| (shape.epoch, shape.control_epoch) = (7, 7));
    until("90 dropped", || reader.resets() == 1).await;
    until("no token marked", || reader.mark() == 90.into()).await;
}

/// Changes of the row's own epoch, the first read from the writer, one read
/// after a page missed, and one heard twice: the token is said throughout.
#[tokio::test(flavor = "multi_thread")]
async fn changes_of_the_rows_own_epoch_keep_its_token_marked() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 6);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    for sequence in [91, 92, 94, 95] {
        reader.hears(sequence, 6).await;
        assert_eq!(reader.mark(), at(1, 6, sequence));
    }
    assert_eq!(reader.changes(), [91, 92, 93, 94, 95]);
    meridian_changes::publish(&reader.bus, "book", 94, &[written(&record, 95, 6)]);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!((reader.mark(), reader.resets()), (at(1, 6, 95), 0));
}
