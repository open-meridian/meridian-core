//! What a reader's marks say of a token: only while every change applied
//! since its row was read is of that row's epoch (CTO 1227u, 3).

use meridian_bus::read_after::watermark_of;

use super::*;

impl Reader {
    /// P0 as a reply's watermark says it.
    pub(super) fn mark(&self) -> Head {
        self.mark_in("P0")
    }

    fn mark_in(&self, partition: &str) -> Head {
        let marks = watermark_of(&self.followed.marks()).partitions;
        Head::from(marks.iter().find(|at| at.partition == partition).unwrap())
    }

    /// Just after a tick, the next one a second away.
    async fn ticked(&self) {
        let controls = || self.rows.record.shape.lock().unwrap().controls;
        let before = controls();
        until("a tick", || controls() > before).await;
    }

    /// `partition`'s `sequence` heard, the record's head below what was
    /// applied of it: left to be read back.
    async fn diverges(&self, partition: &str, sequence: u64) {
        let record = &self.rows.record;
        let asked = self.read().len();
        let page = [record.change(partition, sequence)];
        meridian_changes::publish(&self.bus, "book", sequence - 1, &page);
        until("the catch-up asked", || self.read().len() > asked).await;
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

/// The review of 9ef0b943, finding 1 (a): the row was let go as the new
/// owner's pages were heard, and is open again under the token it had. No
/// page rises above what was applied, and no read names the token.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_lost_beside_a_let_go_row_is_back_with_the_next_page() {
    let (record, reader) = beside_a_let_go_row(true, true).await;
    let page = |next| {
        record.head("P0", next);
        meridian_changes::publish(&reader.bus, "book", next - 1, &[written(&record, next, 7)]);
    };
    for next in 86..=91 {
        page(next);
        reader.stands_at(at(1, 6, next)).await;
    }
    assert_eq!(reader.mark(), 91.into());
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let asked = reader.asked();
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(reader.asked(), asked, "a row let go is not polled");
    assert_eq!(reader.mark(), 91.into());

    reader.rows.closed.store(false, Ordering::SeqCst);
    page(92);
    until("the owner's token marked", || reader.mark() == at(1, 7, 92)).await;
}

/// Finding 1 (b): a page missed, the writer read past the page heard to
/// another owner's change, the one row read for it unanswered.
async fn read_past_the_page_heard() -> (Arc<Record>, Reader) {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 93, 7);
    record.head("P0", 90);
    let reader = Reader::of(&record, Some((1, 2)), at(1, 2, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.named_refused.store(true, Ordering::SeqCst);
    *reader.rows.token.lock().unwrap() = Some((1, 7));
    record.head("P0", 93);
    let heard = [written(&record, 92, 2)];
    meridian_changes::publish(&reader.bus, "book", 91, &heard);
    until("read to 93", || reader.changes() == [91, 92, 93]).await;
    reader.rows.named_refused.store(false, Ordering::SeqCst);
    (record, reader)
}

/// The last change's page is then of no higher epoch than what was applied,
/// and `control`'s is as it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_lost_as_a_catch_up_runs_ahead_is_back_with_a_look() {
    let (record, reader) = read_past_the_page_heard().await;
    meridian_changes::publish(&reader.bus, "book", 92, &[written(&record, 93, 7)]);
    until("the owner's token marked", || reader.mark() == at(1, 7, 93)).await;
}

/// That page never heard, the partition quiet from then on.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_lost_as_a_catch_up_runs_ahead_is_back_with_no_further_page() {
    let (_, reader) = read_past_the_page_heard().await;
    until("the owner's token marked", || reader.mark() == at(1, 7, 93)).await;
}

/// The same, the page's own read refused: the tick reads the gap.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_lost_as_the_tick_reads_a_gap_is_back_with_no_further_page() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 93, 7);
    record.head("P0", 90);
    let reader = Reader::of(&record, Some((1, 2)), at(1, 2, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.named_refused.store(true, Ordering::SeqCst);
    record.refuse("P0", true);
    let asked = reader.read().len();
    meridian_changes::publish(&reader.bus, "book", 91, &[written(&record, 92, 2)]);
    until("its read refused", || reader.read().len() > asked).await;
    *reader.rows.token.lock().unwrap() = Some((1, 7));
    record.head("P0", 93);
    record.refuse("P0", false);
    until("read to 93", || reader.changes() == [91, 92, 93]).await;
    until("the owner's token marked", || reader.mark() == at(1, 7, 93)).await;
}

/// Finding 4: a row back under the token said, past what the reader holds,
/// did not write what another epoch's owner did.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_under_the_token_said_gives_none_back_over_a_higher_epochs_changes() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 7);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.refused.store(true, Ordering::SeqCst);
    reader.hears(91, 7).await;
    reader.hears(92, 7).await;
    record.refuse("P0", true);
    record.head("P0", 93);
    reader.rows.refused.store(false, Ordering::SeqCst);
    let asked = reader.asked();
    until("the rows looked at", || reader.asked() > asked).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((reader.stands(), reader.mark()), (at(1, 6, 92), 92.into()));
}

/// A partition whose row says no token has none to get back: its pages after
/// the first bring no look, in a store whose other rows say theirs.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_of_no_token_brings_no_look_by_its_pages() {
    let record = Record::of(&[("P0", 90), ("P1", 90)]);
    let beside = [("P1", Head::from(90))];
    let reader = Reader::beside(&record, Some((1, 2)), at(1, 2, 90), &beside, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let hears = async |next| {
        record.head("P1", next);
        let page = [record.change("P1", next)];
        meridian_changes::publish(&reader.bus, "book", next - 1, &page);
        let at_it = || reader.stands_in("P1").sequence == next;
        until("its page applied", at_it).await;
    };
    hears(91).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let asked = reader.asked();
    for next in 92..=95 {
        hears(next).await;
    }
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(reader.asked(), asked);
}

/// Its rows silent, a partition whose marks lost their token has them asked
/// by the tick, once a second, never by each of its pages.
#[tokio::test(flavor = "multi_thread")]
async fn pages_heard_while_a_look_is_owed_bring_none_of_their_own() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 7);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.refused.store(true, Ordering::SeqCst);
    reader.hears(91, 7).await;
    let (asked, began) = (reader.asked(), Instant::now());
    for sequence in 92..=111 {
        reader.hears(sequence, 7).await;
    }
    let ticks = began.elapsed().as_secs() + 1;
    let asked = reader.asked() - asked;
    assert!(asked <= ticks, "{asked} looks in {ticks} ticks");
    assert_eq!(reader.mark(), 111.into());
}

/// The re-review of ec43c5fb, F1: a move undone, its source open again under
/// the token it had. The look the page brings moves the reader nowhere, so
/// the page is still to be taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_is_taken_where_its_look_finds_the_row_open_under_its_token() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 6);
    let row = Head {
        let_go: true,
        ..at(1, 6, 90)
    };
    let reader = Reader::of(&record, Some((1, 6)), row, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.closed.store(false, Ordering::SeqCst);
    for sequence in [91, 92] {
        reader.hears(sequence, 6).await;
        assert_eq!(reader.mark(), at(1, 6, sequence));
    }
    assert_eq!(reader.resets(), 0);
}

/// F1, a partition with no token marked: its row says the token said, which
/// did not write what was applied. Each page looks, and each is taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_is_taken_where_its_look_gives_no_token_back() {
    let record = Record::of(&[("P0", 90)]);
    record.lose("P0", 91, 7);
    let reader = Reader::of(&record, Some((1, 6)), at(1, 6, 90), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.rows.refused.store(true, Ordering::SeqCst);
    reader.hears(91, 7).await;
    reader.rows.refused.store(false, Ordering::SeqCst);
    let asked = reader.asked();
    until("the look owed made", || reader.asked() > asked).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    for sequence in [92, 93] {
        let asked = reader.asked();
        reader.hears(sequence, 7).await;
        assert!(reader.asked() > asked, "its page looked");
        assert_eq!(reader.mark(), sequence.into());
    }
    assert_eq!((reader.stands(), reader.resets()), (at(1, 6, 93), 0));

    *reader.rows.token.lock().unwrap() = Some((1, 7));
    record.head("P0", 94);
    meridian_changes::publish(&reader.bus, "book", 93, &[written(&record, 94, 7)]);
    until("its owner's token marked", || reader.mark() == at(1, 7, 94)).await;
}

/// F2: one partition's page looks, then has another read back too, whose
/// row was read before its token was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_lost_as_anothers_page_is_read_back_is_back_with_no_page_of_its_own() {
    let record = Record::of(&[("P0", 50), ("P1", 90)]);
    let beside = [("P1", at(1, 2, 89))];
    let reader = Reader::beside(&record, Some((1, 2)), at(1, 2, 49), &beside, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    for (partition, sequence) in [("P0", 50), ("P1", 90)] {
        let page = [record.change(partition, sequence)];
        meridian_changes::publish(&reader.bus, "book", sequence - 1, &page);
        let applied = || reader.stands_in(partition).sequence == sequence;
        until("its page applied", applied).await;
    }
    reader.rows.closed.store(true, Ordering::SeqCst);

    reader.ticked().await;
    record.lose("P1", 90, 2);
    reader.diverges("P1", 92).await;
    record.head("P1", 90);
    record.head("P0", 51);
    meridian_changes::publish(&reader.bus, "book", 50, &[written(&record, 51, 3)]);
    until("P1 read back", || reader.resets() == 1).await;
    let marked = || reader.mark_in("P1") == at(1, 2, 90);
    until("P1's token marked", marked).await;
    assert_eq!(reader.stands_in("P0").sequence, 51);
}

/// The re-review's point 4: the read-back a page brings strikes the token,
/// and the tick looks for it, with no further page.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_lost_to_a_pages_read_back_is_back_with_no_further_page() {
    let record = Record::of(&[("P0", 90)]);
    let reader = Reader::of(&record, Some((1, 2)), at(1, 2, 89), |_| {}).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    reader.hears(90, 2).await;

    reader.ticked().await;
    record.lose("P0", 90, 2);
    reader.diverges("P0", 92).await;
    record.head("P0", 93);
    meridian_changes::publish(&reader.bus, "book", 92, &[written(&record, 93, 2)]);
    until("90 dropped", || reader.resets() == 1).await;
    until("the token marked", || reader.mark() == at(1, 2, 93)).await;
}
