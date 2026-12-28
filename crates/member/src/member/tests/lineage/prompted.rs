//! A read held for its partition's token alone has the rows looked at (M2
//! section 5, rule 2): at once, once for a token, and never by its own word.

use std::sync::mpsc;

use meridian_bus::read_after::{watermark_of, Held};

use super::*;

/// Longer than any wait here that is not a fault, and than a tick.
const BOUND: Duration = Duration::from_secs(5);

/// A reader at `start` whose rows were read once, its bound `bound`.
async fn reading(record: &Arc<Record>, start: Head, bound: Duration) -> Reader {
    let token = Some((start.generation, start.epoch));
    let reader = Reader::of(record, token, start, |_| {}).await;
    // Its first reconcile done: what looks after it is what these ask of.
    tokio::time::sleep(Duration::from_millis(300)).await;
    reader.bus.reads_after().set_bound(bound);
    reader
}

impl Reader {
    /// A read naming P0 at `named`, held on a thread of its own as a
    /// handler's is: how it was held, and for how long.
    async fn read_naming(&self, named: Head) -> (Result<Held, String>, Duration) {
        let bus = self.bus.clone();
        let topic = format!("platform.{}.query.list", self.rows.record.domain());
        let asked = watermark_of(&HashMap::from([("P0".to_string(), named)]));
        let held = move || {
            let began = Instant::now();
            (bus.reads_after().hold(&topic, &asked), began.elapsed())
        };
        tokio::task::spawn_blocking(held).await.unwrap()
    }

    fn raise(&self, epoch: u64) {
        *self.rows.token.lock().unwrap() = Some((1, epoch));
    }
}

/// The review of the readers' start, finding 3: a takeover, or a move, that
/// lost nothing raises an idle partition's row and nothing else -- no page,
/// `control`'s epoch as it was. A session answered by the primary meanwhile
/// names the new token, and its next read waited out its bound here. Five of
/// them within a second and a half: none waits for a tick, a second apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_naming_a_raise_that_lost_nothing_is_answered_here_at_once() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), BOUND).await;
    let (asked, mut waited) = (reader.asked(), Duration::ZERO);
    for epoch in 6..11 {
        reader.raise(epoch);
        let (held, took) = reader.read_naming(at(1, epoch, 90)).await;
        assert_eq!(held, Ok(Held::Here), "epoch {epoch}, after {took:?}");
        assert_eq!(reader.stands(), at(1, epoch, 90));
        waited += took;
    }
    assert!(waited < Duration::from_millis(1_500), "waited {waited:?}");
    assert_eq!(reader.asked() - asked, 5, "one look for each raise");
}

/// A mark of a token no row has -- another record's, or a row's let go or
/// lost -- starts one look and no more, however many reads name it, and the
/// reader never stands under it. Each waits its bound, as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_no_row_has_is_looked_for_once() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), Duration::from_millis(200)).await;
    let asked = reader.asked();
    for _ in 0..4 {
        let (held, took) = reader.read_naming(at(1, 9, 90)).await;
        assert!(held.unwrap_err().contains("behind read_after"));
        assert!(took >= Duration::from_millis(200), "{took:?}");
    }
    assert_eq!(reader.asked() - asked, 1);
    assert_eq!((reader.stands(), reader.resets()), (at(1, 5, 90), 0));

    // Another token is another question; and its look, which reads P0's row
    // raised, ends what was remembered of the row before.
    reader.raise(6);
    assert_eq!(reader.read_naming(at(1, 6, 90)).await.0, Ok(Held::Here));
    let asked = reader.asked();
    for _ in 0..2 {
        reader.read_naming(at(1, 9, 90)).await.0.unwrap_err();
    }
    assert_eq!(reader.asked() - asked, 1, "once more, of another row");

    // As another epoch of `control` does, whose own look is the first.
    record.shape(|shape| shape.control_epoch += 1);
    until("the tick's look", || reader.asked() - asked == 2).await;
    for _ in 0..2 {
        reader.read_naming(at(1, 9, 90)).await.0.unwrap_err();
    }
    assert_eq!(reader.asked() - asked, 3, "once more, of another epoch");
    assert_eq!(reader.stands(), at(1, 6, 90));
}

/// As the rows are next read, before the reader has them: `first` done, and
/// the read held a while. Answered once that is so.
fn as_a_look_runs(
    reader: &Reader,
    first: impl FnOnce(&Rows) + Send + 'static,
) -> impl std::future::Future<Output = ()> {
    let (looking, looked) = mpsc::channel();
    let rows = reader.rows.clone();
    *reader.rows.then.lock().unwrap() = Some(Box::new(move || {
        first(&rows);
        looking.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(200));
    }));
    async move {
        let began = move || looked.recv_timeout(BOUND);
        let began = tokio::task::spawn_blocking(began).await.unwrap();
        began.expect("a look");
    }
}

/// The readers' review, F3(b): the row is raised after the running look read
/// it, and a read names the new token before that look ends. It is no answer
/// to that read: the rows are read once more, and the read is answered here.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_asked_for_while_the_rows_are_read_has_them_read_again() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), Duration::from_secs(2)).await;
    let asked = reader.asked();
    let looking = as_a_look_runs(&reader, |rows| {
        *rows.token.lock().unwrap() = Some((1, 6));
    });
    let first = reader.read_naming(at(1, 9, 90));
    let second = async {
        looking.await;
        reader.read_naming(at(1, 6, 90)).await
    };
    let (first, (held, took)) = tokio::join!(first, second);
    assert_eq!(held, Ok(Held::Here), "after {took:?}");
    assert!(took < Duration::from_secs(1), "{took:?}");
    assert!(first.0.is_err(), "no row says (1, 9)");
    assert_eq!(reader.asked() - asked, 2);
}

/// A read that comes while the rows are read for the token it names joins
/// that look: it starts none of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_comes_during_a_look_joins_it() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), Duration::from_millis(600)).await;
    let asked = reader.asked();
    let looking = as_a_look_runs(&reader, |_| {});
    let first = reader.read_naming(at(1, 9, 90));
    let second = async {
        looking.await;
        reader.read_naming(at(1, 9, 90)).await
    };
    let (first, second) = tokio::join!(first, second);
    assert!(first.0.is_err() && second.0.is_err());
    assert_eq!(reader.asked() - asked, 1);
}

/// However many tokens are asked for while the rows are read, one more look
/// answers them all.
#[tokio::test(flavor = "multi_thread")]
async fn the_reads_that_come_during_a_look_share_the_next() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), Duration::from_millis(600)).await;
    let asked = reader.asked();
    let looking = as_a_look_runs(&reader, |_| {});
    let first = reader.read_naming(at(1, 8, 90));
    let rest = async {
        looking.await;
        tokio::join!(
            reader.read_naming(at(1, 9, 90)),
            reader.read_naming(at(1, 10, 90)),
            reader.read_naming(at(1, 11, 90)),
        )
    };
    let (first, (a, b, c)) = tokio::join!(first, rest);
    assert!([first, a, b, c].iter().all(|(held, _)| held.is_err()));
    assert_eq!(reader.asked() - asked, 2);
}

/// Rows that cannot be read show nothing: the reads that name the token wait
/// their bound and ask nothing more of a database that does not answer.
#[tokio::test(flavor = "multi_thread")]
async fn rows_that_cannot_be_read_are_not_asked_again_for_each_read() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), Duration::from_millis(200)).await;
    let asked = reader.asked();
    reader.raise(6);
    reader.rows.refused.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        reader.read_naming(at(1, 6, 90)).await.0.unwrap_err();
    }
    assert_eq!(reader.asked() - asked, 1);
    assert_eq!(reader.stands(), at(1, 5, 90));
}

/// A read behind by its sequence too waits for the page: no look.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_behind_by_its_sequence_starts_no_look() {
    let record = Record::of(&[("P0", 90)]);
    let reader = reading(&record, at(1, 5, 90), Duration::from_millis(200)).await;
    let asked = reader.asked();
    for named in [at(1, 5, 91), at(1, 6, 91)] {
        reader.read_naming(named).await.0.unwrap_err();
    }
    assert_eq!(reader.asked() - asked, 0);
}

/// The readers' review, F3(a): behind by its sequence as it comes, a read is
/// behind by its token alone once the pages it names are applied, an old
/// owner's, and the rows are looked at then.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_left_behind_by_its_token_alone_as_it_waits_has_the_rows_looked_at() {
    let record = Record::of(&[("P0", 88)]);
    record.shape(|shape| shape.epoch = 5);
    let reader = reading(&record, at(1, 5, 87), BOUND).await;
    reader.stands_at(at(1, 5, 88)).await;
    let asked = reader.asked();
    record.head("P0", 90);
    reader.raise(6);
    let pages = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(reader.asked() - asked, 0, "behind by its sequence");
        for next in [89, 90] {
            let page = [written(&record, next, 5)];
            meridian_changes::publish(&reader.bus, "book", next - 1, &page);
        }
    };
    let ((held, took), ()) = tokio::join!(reader.read_naming(at(1, 6, 90)), pages);
    assert_eq!(held, Ok(Held::Here), "after {took:?}");
    assert!(took < Duration::from_secs(2), "{took:?}");
    assert_eq!(reader.changes(), [88, 89, 90]);
    assert_eq!(reader.asked() - asked, 1);
}

/// A reader at P0's let-go row, (1,6,90), its rows still the source's; the
/// target writes under (1,5) as it opens.
async fn at_a_let_go_row(bound: Duration) -> (Arc<Record>, Reader) {
    let record = Record::of(&[("P0", 90)]);
    record.shape(|shape| shape.epoch = 5);
    let start = Head {
        let_go: true,
        ..at(1, 6, 90)
    };
    let reader = reading(&record, start, bound).await;
    (record, reader)
}

/// The pages of 91 and 92 as the target publishes them, each read from its
/// writer; no look decides meanwhile.
async fn hears_91_and_92(record: &Record, reader: &Reader) {
    for next in [91, 92] {
        record.head("P0", next);
        let page = [written(record, next, 5)];
        meridian_changes::publish(&reader.bus, "book", next - 1, &page);
        until("its page applied", || {
            reader.changes().last() == Some(&next)
        })
        .await;
    }
    assert_eq!(reader.stands(), at(1, 6, 92), "nothing decided");
    // Another process's commits, though this one's bus published them.
    reader.bus.reads_after().forget("book");
}

/// The CTO's rule of 2026-12-27: a let-go row decides nothing, a read's
/// "reached" too. The source's token is above the target's here, and says
/// nothing of what the target wrote: a read naming the target's waits, and
/// goes to the primary, whether or not its pages were heard.
#[tokio::test(flavor = "multi_thread")]
async fn a_let_go_rows_token_answers_no_read_of_the_targets_before_its_pages() {
    let (record, reader) = at_a_let_go_row(Duration::from_millis(200)).await;
    record.head("P0", 92);
    reader.rows.closed.store(false, Ordering::SeqCst);
    reader.raise(5);
    let (held, took) = reader.read_naming(at(1, 5, 92)).await;
    assert_eq!(held, Ok(Held::FromPrimary), "after {took:?}");
    assert!(took >= Duration::from_millis(200), "{took:?}");
}

/// The same, the pages applied and the rows not answering.
#[tokio::test(flavor = "multi_thread")]
async fn a_let_go_rows_token_answers_no_read_of_the_targets_after_its_pages() {
    let (record, reader) = at_a_let_go_row(Duration::from_millis(200)).await;
    reader.rows.refused.store(true, Ordering::SeqCst);
    hears_91_and_92(&record, &reader).await;
    let (held, took) = reader.read_naming(at(1, 5, 92)).await;
    assert_ne!(held, Ok(Held::Here), "after {took:?}");
    assert!(took >= Duration::from_millis(200), "{took:?}");
}

/// The CTO's rule of 2026-12-27: a mark says a token only at the sequence its
/// row said it at. Past a let-go row's, whose token never wrote what follows,
/// it is the sequence with none, until its owner's row is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_let_go_rows_token_is_marked_at_its_own_sequence_alone() {
    let (record, reader) = at_a_let_go_row(BOUND).await;
    let mark = || watermark_of(&reader.followed.marks()).partitions.remove(0);
    assert_eq!(Head::from(&mark()), at(1, 6, 90));
    reader.rows.refused.store(true, Ordering::SeqCst);
    hears_91_and_92(&record, &reader).await;
    assert_eq!(Head::from(&mark()), 92.into(), "past its row");

    *reader.rows.token.lock().unwrap() = Some((1, 7));
    reader.rows.closed.store(false, Ordering::SeqCst);
    reader.rows.refused.store(false, Ordering::SeqCst);
    until("its owner's token marked", || {
        Head::from(&mark()) == at(1, 7, 92)
    })
    .await;
}

/// A read naming the row's own token, or none, at or below its sequence is
/// answered at once: all it names is held.
#[tokio::test(flavor = "multi_thread")]
async fn a_let_go_row_answers_a_read_of_its_own_token_and_of_none() {
    let (_record, reader) = at_a_let_go_row(BOUND).await;
    for named in [at(1, 6, 90), at(1, 6, 88), 90.into()] {
        let (held, took) = reader.read_naming(named).await;
        assert_eq!(held, Ok(Held::Here), "{named}");
        assert!(took < Duration::from_secs(1), "{named} after {took:?}");
    }
    reader.bus.reads_after().set_bound(Duration::ZERO);
    let (held, _) = reader.read_naming(at(1, 6, 91)).await;
    assert_ne!(held, Ok(Held::Here), "past its sequence");
}

/// Its pages applied, a read naming the target's token, LOWER than the let-go
/// row's, has the rows looked at as any held for a token alone does, and is
/// answered here once a look reads the owner's. Asked as a tick's look has
/// just ended, so none of those answers it.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_naming_a_token_below_a_let_go_rows_has_the_rows_looked_at() {
    let (record, reader) = at_a_let_go_row(BOUND).await;
    hears_91_and_92(&record, &reader).await;
    let asked = reader.asked();
    until("a tick's look", || reader.asked() > asked).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let asked = reader.asked();
    reader.rows.closed.store(false, Ordering::SeqCst);
    reader.raise(5);
    let (held, took) = reader.read_naming(at(1, 5, 92)).await;
    assert_eq!(held, Ok(Held::Here), "after {took:?}");
    assert!(took < Duration::from_millis(600), "{took:?}");
    assert_eq!(reader.stands(), at(1, 5, 92), "by its owner's row");
    assert_eq!(reader.asked() - asked, 1);
}
