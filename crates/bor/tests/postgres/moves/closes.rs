//! M2 4.2 steps 4 and 5: the record's switch writes the sequence the
//! source closed at, and the target opens only where it holds exactly
//! that. A store database's failover between the two can lose the copy's
//! end (4.6), here imitated by taking it out again.

use super::*;

#[path = "closes/absent.rs"]
mod absent;
#[path = "closes/as_read.rs"]
mod as_read;
#[path = "closes/back_open.rs"]
mod back_open;
#[path = "closes/copy_source.rs"]
mod copy_source;
#[path = "closes/counts.rs"]
mod counts;
#[path = "closes/elsewhere.rs"]
mod elsewhere;
#[path = "closes/forgets.rs"]
mod forgets;
#[path = "closes/frozen_record.rs"]
mod frozen_record;
#[path = "closes/holds.rs"]
mod holds;
#[path = "closes/lacks_a_right.rs"]
mod lacks_a_right;
#[path = "closes/looks.rs"]
mod looks;
#[path = "closes/lower.rs"]
mod lower;
#[path = "closes/mark.rs"]
mod mark;
#[path = "closes/not_known.rs"]
mod not_known;
#[path = "closes/reopens.rs"]
mod reopens;
#[path = "closes/strays.rs"]
mod strays;
#[path = "closes/takes.rs"]
mod takes;
#[path = "closes/unheld.rs"]
mod unheld;
#[path = "closes/unrecorded.rs"]
mod unrecorded;
#[path = "closes/writers_open.rs"]
mod writers_open;

/// A session on `url` that may take entries out, as a failover that lost
/// them would.
fn losing(url: &str) -> postgres::Client {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    client
}

/// `partition`'s last commit in `url` lost: its entries gone. The sequence
/// and the digest the entries left end at.
fn tail_lost(url: &str, partition: &str) -> (i64, Vec<u8>) {
    let mut client = losing(url);
    client
        .execute(
            "DELETE FROM book_entry WHERE partition = $1
                AND last_sequence = (SELECT max(last_sequence) FROM book_entry WHERE partition = $1)",
            &[&partition],
        )
        .unwrap();
    let left = client
        .query_one(
            "SELECT last_sequence, digest FROM book_entry
              WHERE partition = $1 ORDER BY last_sequence DESC LIMIT 1",
            &[&partition],
        )
        .expect("an entry left");
    (left.get(0), left.get(1))
}

/// Nothing opened, the partition held unserved, the refusal naming the
/// record's close and what the database holds.
fn opens_nothing(
    (store, opened): &(Arc<PostgresStore>, meridian_bor::store::Result<Option<u64>>),
    partition: &str,
    closed: u64,
    holds: i64,
) {
    let words = match opened {
        Err(failed) => failed.to_string(),
        Ok(opened) => panic!(
            "opened {opened:?} at {:?}, its last move closed at {closed}",
            store.tip(partition).unwrap()
        ),
    };
    for number in [
        format!("closed at sequence {closed}"),
        format!("holds it through {holds}"),
    ] {
        assert!(words.contains(&number), "both numbers said: {words}");
    }
    let unserved = store.serves(partition).expect_err("held unserved");
    assert!(unserved.contains(partition), "named: {unserved}");
}

/// Across two databases: the copy's end lost between the switch and the
/// open. Before, the target opened at the last entry it held.
#[test]
fn a_target_that_lost_its_copys_end_opens_nothing_and_says_both_sequences() {
    let (urls, stores, record) = seated_two_databases("bor_close_two");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    for _ in 0..2 {
        super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    }
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let closed = stores[0].tip(&partition).unwrap().expect("a head").head;
    let (left, _) = tail_lost(&urls[1], &partition);
    let opened = super::super::moved_in::open_asked_of_its_writer(
        &[&urls[0], &urls[1]],
        &record,
        &partition,
    );
    opens_nothing(&opened, &partition, closed, left);
    let source = stores[0].tip(&partition).unwrap().expect("a head");
    assert!(
        source.let_go && source.held == closed,
        "the source keeps the whole of it, let go: {source:?}"
    );
}

/// One database: head and entries are lost together, and the head reads as
/// it stood at an older sequence, in `state`. The record's switch stands.
fn moved_within_one_database_then_lost(
    tag: &str,
    state: &str,
) -> (Scratch, [Arc<PostgresStore>; 2], Scratch, String, u64, i64) {
    let (url, stores, record) = seated_book(tag);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    for _ in 0..2 {
        super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    }
    let mover = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let closed = stores[0].tip(&partition).unwrap().expect("a head").head;
    let (left, digest) = tail_lost(&url, &partition);
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET sequence = $2, last_digest = $3, state = $4
              WHERE partition = $1",
            &[&partition, &left, &digest, &state],
        )
        .unwrap();
    (url, stores, record, partition, closed, left)
}

/// The let-go head of an earlier move back, at an older sequence. Before,
/// it was opened there.
#[test]
fn a_head_let_go_at_an_older_sequence_than_the_records_close_opens_nothing() {
    let (url, stores, record, partition, closed, left) =
        moved_within_one_database_then_lost("bor_close_one_let_go", "let-go");
    let opened = super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    opens_nothing(&opened, &partition, closed, left);
    // Nor by the mover's sweep.
    let next = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    );
    next.finish_or_undo();
    assert_eq!(head(&url, &partition).3, "let-go", "opened by no one");
}

/// The let-go lost as well: the head reads open, naming the group it moved
/// from. Neither its open nor a take of its group's seat serves it short.
#[test]
fn a_head_back_open_at_an_older_sequence_than_the_records_close_is_neither_opened_nor_raised() {
    let (url, _stores, record, partition, closed, left) =
        moved_within_one_database_then_lost("bor_close_one_open", "open");
    let opened = super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    opens_nothing(&opened, &partition, closed, left);
    // Named the target's, as a head raised under its group would be found.
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET writer_group = 1 WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let was = head(&url, &partition);
    let by = super::super::moved_in::take_of(&record, 1, "bor-1-next");
    opened.0.take_over(&by).expect("group 1's take raised");
    assert_eq!(head(&url, &partition), was, "not raised short of the close");
    let unserved = opened.0.serves(&partition).expect_err("held unserved");
    assert!(
        unserved.contains(&format!("closed at sequence {closed}")),
        "{unserved}"
    );
}

/// Group 0's store moved within one database to group 1, its let-go then
/// lost and nothing else: the head reads open at the record's close, naming
/// the group it left.
fn let_go_lost(tag: &str) -> (Scratch, Arc<PostgresStore>, Scratch, String) {
    let (url, stores, record) = seated_book(tag);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let mover = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET state = 'open' WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let was = head(&url, &partition);
    assert_eq!((was.0, was.3.as_str()), (0, "open"), "back at its source");
    let store = Arc::new(
        PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(0, 2).unwrap())
            .with_partitions(8),
    );
    (url, store, record, partition)
}

/// Review 2's point 7(a): a failover loses a move's let-go and nothing
/// else, so the source's head reads open, naming the source's group, at the
/// record's own close. The source's group takes its seat again: the record
/// places the partition in another group, so its head is not raised (M2
/// 4.6; 2.2), and the target's writer opens it at the close (case C1).
#[test]
fn a_head_the_record_places_in_another_group_is_not_raised_by_the_group_it_left() {
    let (url, store, record, partition) = let_go_lost("bor_close_let_go_lost");
    store.places_through_record(
        super::super::placing::opener(&record),
        super::super::placing::held_now(&record, 0, 2),
    );
    let was = head(&url, &partition);
    let by = super::super::moved_in::take_of(&record, 0, "bor-0-again");
    store.take_over(&by).expect("group 0's take raised");
    assert_eq!(
        head(&url, &partition),
        was,
        "raised by the group the record moved it out of"
    );
    let (_, opened) =
        super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let now = head(&url, &partition);
    assert_eq!((now.0, now.3.as_str()), (1, "open"), "its target's");
}

/// The same head with the record silent, at a take and at a look on a new
/// timeline: nothing is raised, and the look answers that the seat is not
/// retaken, to be looked at again (M2 4.6).
#[test]
fn a_raise_with_the_record_silent_raises_nothing_and_is_looked_at_again() {
    use meridian_changes::timeline::Timeline;
    use std::sync::atomic::{AtomicBool, Ordering};
    let component = "bor-close-test-silent";
    let (url, store, record, partition) = let_go_lost("bor_close_record_silent");
    let store = Arc::into_inner(store).unwrap().retaking_as(component);
    let silent = Arc::new(AtomicBool::new(false));
    store.places_through_record(
        {
            let (open, silent) = (super::super::placing::opener(&record), Arc::clone(&silent));
            Arc::new(move || match silent.load(Ordering::SeqCst) {
                true => Err("connection refused".to_string()),
                false => open(),
            })
        },
        super::super::placing::held_now(&record, 0, 2),
    );
    store
        .take_over(&super::super::moved_in::take_of(&record, 0, "bor-0-again"))
        .expect("the record answers");
    let heads = || -> Vec<(String, i64, i32)> {
        losing(&url)
            .query(
                "SELECT partition, epoch, generation FROM book_partition_head ORDER BY partition",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    };
    let was = heads();
    silent.store(true, Ordering::SeqCst);
    let by = super::super::moved_in::take_of(&record, 0, "bor-0-third");
    let took = store.take_over(&by);
    assert!(took.is_err(), "raised, the record not read: {took:?}");
    assert_eq!(heads(), was, "nothing raised by the take");
    // The seat taken again on a new timeline, and the record silent after.
    meridian_changes::seat::retake_through(component, {
        let record = record.to_string();
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = super::super::moved_in::take_of(&record, 0, "bor-0-fourth");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    store.known_by("another/00000001");
    let look = store.follow_timeline().unwrap();
    assert!(matches!(look, Timeline::NotRetaken(_)), "{look:?}");
    assert_eq!(heads(), was, "nothing raised by the look");
    assert_eq!(head(&url, &partition).0, 0);
    // The record answers again: the next look raises, that head left out.
    silent.store(false, Ordering::SeqCst);
    let look = store.follow_timeline().unwrap();
    assert!(matches!(look, Timeline::Moved(_)), "{look:?}");
    let left = was.iter().find(|(named, ..)| *named == partition);
    assert_eq!(
        heads().iter().find(|(named, ..)| *named == partition),
        left,
        "raised by the group the record moved it out of"
    );
}

/// A partition written twice in database 0 and moved to group 1 in
/// database 1, not opened there yet.
pub(super) struct MovedAcross {
    urls: Vec<Scratch>,
    pub(super) stores: Vec<Arc<PostgresStore>>,
    pub(super) record: Scratch,
    pub(super) partition: String,
    pub(super) account: String,
    closed: u64,
}

/// The same partition before that move.
fn written_in_the_first(tag: &str, databases: usize) -> MovedAcross {
    let (urls, stores, record) = seated_databases(tag, databases);
    for store in &stores {
        store.link_databases(&stores);
    }
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    for _ in 0..2 {
        super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    }
    let closed = stores[0].tip(&partition).unwrap().expect("a head").head;
    MovedAcross {
        urls,
        stores,
        record,
        partition,
        account,
        closed,
    }
}

pub(super) fn moved_across(tag: &str, databases: usize) -> MovedAcross {
    let moved = written_in_the_first(tag, databases);
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    let ran = mover.run(&moved.partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    moved
}

/// A mover over the databases of `moved`, group 0's seat taken by `holder`.
fn mover_by(moved: &MovedAcross, holder: &str) -> Mover {
    mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        taken_by(&moved.record, holder),
    )
}

impl MovedAcross {
    /// Database `d`'s address.
    pub(super) fn url(&self, d: usize) -> &str {
        &self.urls[d]
    }

    pub(super) fn open_asked(
        &self,
    ) -> (Arc<PostgresStore>, meridian_bor::store::Result<Option<u64>>) {
        let urls: Vec<&str> = self.urls.iter().map(|url| &**url).collect();
        super::super::moved_in::open_asked_of_its_writer(&urls, &self.record, &self.partition)
    }

    /// Group 1's store of database 1, as its member starts it: not raised.
    fn targets_store(&self) -> Arc<PostgresStore> {
        let urls: Vec<&str> = self.urls.iter().map(|url| &**url).collect();
        super::super::moved_in::members_stores(&urls, &self.record, 1).swap_remove(1)
    }

    fn sweep(&self, holder: &str) {
        mover_over(
            self.stores.clone(),
            self.stores[0].groups(),
            &self.record,
            taken_by(&self.record, holder),
        )
        .finish_or_undo();
    }

    /// The accounts database `d` holds in the partition.
    fn accounts(&self, d: usize) -> Vec<String> {
        losing(&self.urls[d])
            .query(
                "SELECT account_id FROM book_account WHERE partition = $1 ORDER BY account_id",
                &[&self.partition],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// Database 1's failover lost what the copy committed after its
    /// entries: the accounts, and the head, open again and empty.
    fn accounts_lost(&self) {
        let mut client = losing(&self.urls[1]);
        client
            .execute(
                "DELETE FROM book_account WHERE partition = $1",
                &[&self.partition],
            )
            .unwrap();
        client
            .execute(
                "UPDATE book_partition_head SET sequence = 0, last_digest = NULL, state = 'open'
                  WHERE partition = $1",
                &[&self.partition],
            )
            .unwrap();
    }

    /// Database `d` holds its entries and a head let go at its close too.
    fn also_let_go_in(&self, d: usize) {
        self.stores[d]
            .copy_partition_from(&self.stores[0], &self.partition, 0)
            .unwrap();
        let source = self.stores[0].tip(&self.partition).unwrap().expect("one");
        losing(&self.urls[d])
            .execute(
                "INSERT INTO book_partition_head (partition, sequence, epoch, origin, writer_group,
                                                  state, last_digest)
                 VALUES ($1, $2, 0, 'a test', 1, 'let-go', $3)
                 ON CONFLICT (partition) DO UPDATE SET sequence = EXCLUDED.sequence,
                    state = EXCLUDED.state, last_digest = EXCLUDED.last_digest,
                    writer_group = EXCLUDED.writer_group",
                &[&self.partition, &(self.closed as i64), &source.head_digest],
            )
            .unwrap();
    }

    /// Copied again by one sweep and opened by the target's writer: the
    /// source's digest at the close, its accounts, and an act on one lands.
    fn served_again(&self) {
        let source = self.stores[0].tip(&self.partition).unwrap().expect("one");
        self.sweep("bor-0-next");
        let by = super::super::moved_in::take_of(&self.record, 1, "bor-1-next");
        let urls: Vec<&str> = self.urls.iter().map(|url| &**url).collect();
        let (store, opened) = super::super::moved_in::open_asked_once_raised(
            &urls,
            &self.record,
            &self.partition,
            &by,
        );
        assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
        let target = store.tip(&self.partition).unwrap().expect("a head");
        assert_eq!(
            (target.head, target.held, &target.head_digest),
            (self.closed, self.closed, &source.held_digest),
            "the source's chain, at its close"
        );
        assert!(self.accounts(1).contains(&self.account), "its accounts");
        super::super::seats::act_once(store.as_ref(), &self.account).expect("written");
    }
}

/// The CTO's case (DL 2026-12-23): the copy's entries whole in the target,
/// the accounts committed after them lost, its head open and empty. Before,
/// the entries alone were compared, and it opened without its accounts.
#[test]
fn a_target_that_lost_its_accounts_and_not_its_entries_opens_nothing() {
    let moved = moved_across("bor_close_accounts", 2);
    moved.accounts_lost();
    let opened = moved.open_asked();
    opens_nothing(&opened, &moved.partition, moved.closed, 0);
}

/// M2 4.2 step 5: a move to another group's partition is not open when its
/// mover is done, so its source keeps the accounts, whole, until the sweep
/// sees the target open under the row's token.
#[test]
fn a_moves_source_keeps_its_accounts_until_its_target_is_open() {
    let moved = moved_across("bor_close_kept", 2);
    assert!(
        moved.accounts(0).contains(&moved.account),
        "let go before its target opened"
    );
    moved.sweep("bor-0-next");
    assert!(moved.accounts(0).contains(&moved.account), "not open yet");
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
}

/// Case A, the target short of the close.
#[test]
fn a_copy_that_lost_its_end_is_made_again_by_the_sweep_and_served() {
    let moved = moved_across("bor_close_again", 2);
    let (left, digest) = tail_lost(&moved.urls[1], &moved.partition);
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET sequence = $2, last_digest = $3 WHERE partition = $1",
            &[&moved.partition, &left, &digest],
        )
        .unwrap();
    moved.served_again();
}

/// Case A, the target without its accounts.
#[test]
fn a_copy_that_lost_its_accounts_is_made_again_by_the_sweep_and_served() {
    let moved = moved_across("bor_close_again_accounts", 2);
    moved.accounts_lost();
    moved.served_again();
}

/// Case B1: the source's let-go lost too, its head back open at the close
/// under its older token.
#[test]
fn a_copy_is_made_again_from_a_source_whose_let_go_was_lost_too() {
    let moved = moved_across("bor_close_again_open", 2);
    moved.accounts_lost();
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_partition_head SET writer_group = 0, state = 'open', generation = 1
              WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    moved.served_again();
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "let-go");
}

/// Two databases hold it let go at the close, and the record can't be asked
/// yet which its last move came from: that is not known, so nothing is copied
/// and both are named.
#[test]
fn a_copy_with_two_databases_at_its_close_is_not_made_again_and_both_are_named() {
    let moved = moved_across("bor_close_two_sources", 3);
    losing(&moved.record)
        .batch_execute("DROP FUNCTION ownership_item_last_switch(text, text)")
        .unwrap();
    moved.also_let_go_in(2);
    moved.accounts_lost();
    moved.sweep("bor-0-next");
    assert!(moved.accounts(1).is_empty(), "copied from one of two");
    let words = moved.stores[1]
        .serves(&moved.partition)
        .expect_err("held unserved");
    for said in [
        format!("closed at sequence {}", moved.closed),
        "2 other databases hold the close".to_string(),
        "book database 0".to_string(),
        "book database 2".to_string(),
    ] {
        assert!(words.contains(&said), "{said} not said: {words}");
    }
}

/// Case B2: the source went back below the close too. Unserved, with both
/// sequences, each database read, and that none holds the close.
#[test]
fn a_close_no_database_holds_is_named_with_every_database_read() {
    let moved = moved_across("bor_close_nowhere", 2);
    moved.accounts_lost();
    let (left, digest) = tail_lost(&moved.urls[0], &moved.partition);
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_partition_head
                SET sequence = $2, last_digest = $3, writer_group = 0, state = 'open'
              WHERE partition = $1",
            &[&moved.partition, &left, &digest],
        )
        .unwrap();
    moved.sweep("bor-0-next");
    let words = moved.stores[1]
        .serves(&moved.partition)
        .expect_err("held unserved");
    for said in [
        moved.partition.clone(),
        format!("closed at sequence {}", moved.closed),
        "no database holds the close".to_string(),
        format!("book database 0 holds it through {left}"),
        "book database 1 holds it through 0".to_string(),
    ] {
        assert!(words.contains(&said), "{said} not said: {words}");
    }
}

/// Case C2: one database, its tail lost. Named the same.
#[test]
fn a_close_the_one_database_lost_is_named() {
    let (url, stores, record, partition, closed, left) =
        moved_within_one_database_then_lost("bor_close_one_named", "open");
    mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    )
    .finish_or_undo();
    let words = stores[0].serves(&partition).expect_err("held unserved");
    for said in [
        partition.clone(),
        format!("closed at sequence {closed}"),
        "no database holds the close".to_string(),
        format!("holds it through {left}"),
    ] {
        assert!(words.contains(&said), "{said} not said: {words}");
    }
    assert_eq!(head(&url, &partition).3, "open", "nothing written");
}

/// A head let go past its last move's close: written there after the open,
/// and let go by a move undone since (M2 4.2, Abort).
fn let_go_past_its_close(tag: &str) -> (Scratch, Scratch, String, i64) {
    let (url, stores, record) = seated_book(tag);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let ran = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    )
    .run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let by = super::super::moved_in::take_of(&record, 1, "bor-1-next");
    let (store, opened) =
        super::super::moved_in::open_asked_once_raised(&[&url], &record, &partition, &by);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    super::super::seats::act_once(store.as_ref(), &account).expect("written");
    let past = store.tip(&partition).unwrap().expect("a head").head as i64;
    let closed = now(&record, &partition).closed_sequence;
    assert!(closed.is_some_and(|closed| (closed as i64) < past));
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    (url, record, partition, past)
}

/// One sweep of the book in `url` alone, by group 0's next member.
fn swept_alone(url: &Scratch, record: &Scratch) {
    let mover = taken_by(record, "bor-0-next");
    let stores = super::super::moved_in::members_stores(&[url], record, 0);
    let groups = stores[0].groups();
    mover_over(stores, groups, record, mover).finish_or_undo();
}

/// Its chain whole from 0, it is this database's own history: its writer
/// leaves it to the mover, whose sweep opens it where it let go, at no
/// earlier sequence.
#[test]
fn a_head_let_go_past_its_close_is_opened_where_it_let_go_by_the_sweep() {
    let (url, record, partition, past) = let_go_past_its_close("bor_close_past");
    let was = head(&url, &partition);
    let (store, opened) =
        super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    let refused = opened.expect_err("the mover's to open").to_string();
    assert!(refused.contains(&partition), "{refused}");
    assert_eq!(head(&url, &partition), was);
    swept_alone(&url, &record);
    let tip = store.tip(&partition).unwrap().expect("a head");
    assert!(!tip.let_go && tip.head as i64 == past, "{tip:?}");
}

/// Its chain broken, neither opens it.
#[test]
fn a_head_let_go_past_its_close_with_a_broken_chain_opens_nothing() {
    let (url, record, partition, _) = let_go_past_its_close("bor_close_past_broken");
    let broken = losing(&url)
        .execute(
            "UPDATE book_entry SET digest = '\\x00' WHERE partition = $1
                AND last_sequence = (SELECT min(last_sequence) FROM book_entry WHERE partition = $1)",
            &[&partition],
        )
        .unwrap();
    assert!(broken > 0);
    swept_alone(&url, &record);
    let (_, opened) =
        super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    assert!(opened.is_err(), "{opened:?}");
    assert_eq!(head(&url, &partition).3, "let-go");
}

/// M2 3.3: between its take and its raise in a database a writer has
/// nothing to present there, so a commit is refused with nothing written. A
/// partition moved into its group, let go there, is not opened by that
/// commit either: the look it brings forward raises first, and the next
/// commit opens and writes. Before, the refused commit opened it at the
/// take's own token, and the raise then read that as another writer's.
#[test]
fn a_commit_between_a_take_and_its_raise_opens_no_moved_partition() {
    let moved = moved_across("bor_close_no_pair", 2);
    let by = super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    let store = moved.targets_store();
    store.hold_taken(&by);
    let was = head(&moved.urls[1], &moved.partition);
    let written = super::super::seats::act_once(store.as_ref(), &moved.account);
    assert_eq!(
        head(&moved.urls[1], &moved.partition),
        was,
        "opened by a commit with nothing to present: {written:?}"
    );
    let refused = written.expect_err("refused, to be asked again").to_string();
    assert!(
        refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
        "{refused}"
    );
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("raised, opened, written");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "open");
}

/// Its own raise is its pair: the first commit after it is not refused.
#[test]
fn a_commit_straight_after_the_writers_own_raise_opens_and_writes() {
    let moved = moved_across("bor_close_own_raise", 2);
    let by = super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
}

/// One database and no record wired: a store that takes no seat adopts its
/// pair at its first act, and that act is not refused. The account is
/// placed by another store before it, so the act is the first.
#[test]
fn a_store_with_no_record_and_one_database_writes_at_its_first_act() {
    let (url, _) = isolated();
    let store = || PostgresStore::connect(&url, 2).unwrap().with_partitions(8);
    let before = store();
    before.make_partitions(8).unwrap();
    let account = unique("ACC-sole");
    before.place_first(&account, &account).unwrap();
    drop(before);
    super::super::seats::act_once(&store(), &account).expect("written");
}

/// A source whose accounts were let go once its target opened still says
/// the close on its head, and is no source to copy from: the target, its
/// copy lost by a later failover, is not served without them.
#[test]
fn a_source_that_let_its_accounts_go_is_not_copied_from() {
    let moved = moved_across("bor_close_forgotten", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    moved.stores[0]
        .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
        .unwrap();
    let source = moved.stores[0].tip(&moved.partition).unwrap().expect("one");
    assert_eq!((source.head, source.let_go), (moved.closed, true));
    moved.accounts_lost();
    moved.sweep("bor-0-next");
    assert!(moved.accounts(1).is_empty(), "copied without its accounts");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "open", "as lost");
    let words = moved.stores[1]
        .serves(&moved.partition)
        .expect_err("held unserved");
    assert!(words.contains("no database holds the close"), "{words}");
}

/// A partition home again in database 1 at the close it left it at before:
/// moved there and opened, moved away and opened, database 1's accounts let
/// go, and moved back with nothing written since, not opened yet. A
/// failover then lost the copy's last commit there: its accounts, and its
/// head, let go as the earlier stay left it, its entries whole.
fn back_at_the_same_close_and_lost(tag: &str) -> MovedAcross {
    let moved = moved_across(tag, 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let run = |to: u32, holder: &str| {
        let ran = mover_over(
            moved.stores.clone(),
            moved.stores[0].groups(),
            &moved.record,
            taken_by(&moved.record, holder),
        )
        .run(&moved.partition, to, &Asked::default());
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    };
    run(0, "bor-0-away");
    let left = moved.stores[1].tip(&moved.partition).unwrap().expect("one");
    assert_eq!((left.head, left.let_go), (moved.closed, true), "{left:?}");
    assert!(
        moved.accounts(1).is_empty(),
        "let go once open in database 0"
    );
    run(1, "bor-0-back");
    assert!(moved.accounts(1).contains(&moved.account), "copied back");
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.closed_sequence, Some(moved.closed), "the same close");
    let mut client = losing(&moved.urls[1]);
    client
        .execute(
            "DELETE FROM book_account WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    client
        .execute(
            "UPDATE book_partition_head SET last_digest = $2, epoch = $3 WHERE partition = $1",
            &[&moved.partition, &left.head_digest, &(left.epoch as i64)],
        )
        .unwrap();
    moved
}

/// M2 4.2 step 5: a head let go at the row's close, its entries whole, is
/// the target only where its accounts are there too. Before, it was opened
/// with none of them.
#[test]
fn a_partition_back_at_the_same_close_without_its_accounts_is_not_opened() {
    let moved = back_at_the_same_close_and_lost("bor_close_back");
    let (store, opened) = moved.open_asked();
    let words = opened.expect_err("opened without its accounts").to_string();
    assert!(words.contains("its accounts were let go there"), "{words}");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "let-go");
    store.serves(&moved.partition).expect_err("held unserved");
}

/// And it is copied again from the database it came back from.
#[test]
fn a_partition_back_at_the_same_close_without_its_accounts_is_made_again_by_the_sweep() {
    let moved = back_at_the_same_close_and_lost("bor_close_back_again");
    moved.served_again();
}

/// A head open at the close under an older token, its let-go lost, is
/// opened as one let go is: only where its digest is its last entry's.
#[test]
fn a_head_open_at_its_close_with_another_digest_than_its_last_entrys_is_not_opened() {
    let moved = moved_across("bor_close_open_digest", 2);
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET state = 'open', last_digest = '\\x00'
              WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let was = head(&moved.urls[1], &moved.partition);
    let (store, opened) = moved.open_asked();
    let words = opened.expect_err("opened").to_string();
    assert!(words.contains("is not its last entry's"), "{words}");
    assert_eq!(head(&moved.urls[1], &moved.partition), was, "as it was");
    store.serves(&moved.partition).expect_err("held unserved");
}

/// M2 4.2, Abort, reopens a source from its own chain. One whose accounts
/// were let go is refused for that, never as a broken chain.
#[test]
fn a_head_whose_accounts_were_let_go_is_not_reopened_and_says_so() {
    let moved = moved_across("bor_close_reopen_gone", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    moved.stores[0]
        .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
        .unwrap();
    let token = now(&moved.record, &moved.partition).token;
    let words = moved.stores[0]
        .reopen_let_go(&moved.partition, 0, token, None)
        .expect_err("reopened without its accounts")
        .to_string();
    assert!(words.contains("accounts were let go"), "{words}");
    assert!(!words.contains("digest"), "no fault of its chain: {words}");
}

/// A stop between a source's head saying so and its accounts going: it is
/// no source already, and the next sweep lets the accounts go.
#[test]
fn a_source_stopped_while_letting_its_accounts_go_is_no_source_and_is_finished() {
    let moved = moved_across("bor_close_forget_stopped", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let mut client = postgres::Client::connect(&moved.urls[0], postgres::NoTls).unwrap();
    client
        .batch_execute(
            "CREATE FUNCTION stopped() RETURNS trigger LANGUAGE plpgsql AS
                 $$ BEGIN RAISE EXCEPTION 'stopped here'; END $$;
             CREATE TRIGGER stopped BEFORE DELETE ON book_account
                 FOR EACH ROW EXECUTE FUNCTION stopped()",
        )
        .unwrap();
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    mover
        .let_go_copies(&moved.partition)
        .expect_err("stopped before its accounts went");
    assert!(moved.accounts(0).contains(&moved.account));
    let source = moved.stores[0].tip(&moved.partition).unwrap().expect("one");
    assert_ne!(
        source.head_digest, source.held_digest,
        "no source: {source:?}"
    );
    client
        .batch_execute("DROP TRIGGER stopped ON book_account; DROP FUNCTION stopped()")
        .unwrap();
    mover.let_go_copies(&moved.partition).expect("finished");
    assert!(moved.accounts(0).is_empty(), "let go by the next sweep");
}

/// A partition can place accounts and hold no entry: moved, it closes at 0,
/// where an empty chain's digest says nothing of them. Its source, their
/// rows let go once its target opened, is no source of a copy either.
/// Before, it was copied from, and the target served without them.
#[test]
fn a_partition_closed_at_0_holds_accounts_and_is_not_copied_from_without_them() {
    let (urls, stores, record) = seated_two_databases("bor_close_zero");
    for store in &stores {
        store.link_databases(&stores);
    }
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    let seat = mover_of(&record);
    let ran = mover_over(stores.clone(), stores[0].groups(), &record, seat).run(
        &partition,
        1,
        &Asked::default(),
    );
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let moved = MovedAcross {
        urls,
        stores,
        record,
        partition,
        account,
        closed: 0,
    };
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.closed_sequence, Some(0));
    assert!(
        moved.accounts(1).contains(&moved.account),
        "closed at 0 with an account"
    );
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    moved.stores[0]
        .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
        .unwrap();
    // The whole copy lost, its head with it.
    let mut client = losing(&moved.urls[1]);
    for table in ["book_account", "book_partition_head"] {
        client
            .execute(
                &format!("DELETE FROM {table} WHERE partition = $1"),
                &[&moved.partition],
            )
            .unwrap();
    }
    moved.sweep("bor-0-next");
    let copied = moved.stores[1].tip(&moved.partition).unwrap();
    assert_eq!(copied, None, "copied without its accounts");
    let words = moved.stores[1]
        .serves(&moved.partition)
        .expect_err("held unserved");
    assert!(words.contains("its accounts let go,"), "{words}");
}

/// M2 4.2 step 5: a source's accounts go once its target is seen open under
/// the record's token. One open there under an older token is not known to
/// be the one the move opened. Before, any open head there let them go.
#[test]
fn a_source_keeps_its_accounts_while_its_target_is_open_under_an_older_token() {
    let moved = moved_across("bor_close_stale_open", 2);
    let set = |state: &str| {
        losing(&moved.urls[1])
            .execute(
                "UPDATE book_partition_head SET state = $2 WHERE partition = $1",
                &[&moved.partition, &state],
            )
            .unwrap()
    };
    set("open");
    let target = moved.stores[1].heads_held().unwrap()[&moved.partition].token;
    assert!(target < now(&moved.record, &moved.partition).token);
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    assert_eq!(mover.let_go_copies(&moved.partition).unwrap(), 0);
    assert!(moved.accounts(0).contains(&moved.account), "let go");
    set("let-go");
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    assert_eq!(mover.let_go_copies(&moved.partition).unwrap(), 1);
    assert!(moved.accounts(0).is_empty(), "its target open: let go");
}

/// M2 4.2 step 3: a move whose mover stopped is finished only where the
/// target holds the copy whole. A copy an earlier abort let the accounts go
/// of keeps its close and its entries: the move is undone, and its source
/// serves its accounts. Before, it was switched to a target without them.
#[test]
fn a_move_is_not_finished_to_a_copy_whose_accounts_were_let_go() {
    use meridian_changes::moves::points;
    let (urls, stores, record) = seated_two_databases("bor_close_finish_gone");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let first = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let deposing = record.to_string();
    points::arm(
        "book.switch.copied",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            super::super::moved_in::take_of(&deposing, 0, "bor-0-next");
            Ok(())
        }),
    );
    let ran = first.run(&partition, 1, &Asked::default());
    points::disarm("book.switch.copied", &partition);
    assert!(ran.is_err(), "its switch refused: {ran:?}");
    assert_eq!(now(&record, &partition).moving_to, Some((1, 1)));
    stores[1]
        .forget_partition(&partition, None, &|_| Ok(Some(&*stores[0])))
        .unwrap();
    let ended = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-third"),
    )
    .finish_or_undo();
    assert!(ended.is_empty(), "finished without its accounts: {ended:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None)
    );
    assert_eq!(head(&urls[0], &partition).3, "open", "its source open");
}
