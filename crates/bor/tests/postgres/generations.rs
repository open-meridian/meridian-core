//! What a later generation of the ownership record leaves in the book: a
//! takeover is a token's and not an epoch's, the migrate's stamp takes the
//! takeovers' rows with the heads, and a head is never brought down to an
//! earlier generation (M2 2.4, 3.3, 4.7).

use super::*;
use meridian_changes::token::Token;

/// R4 (review-b1-pr2-r2-a; ruled 2026-12-13): a takeover is a token's, not
/// an epoch's. An epoch a writer adopts at a later generation, recorded by
/// no takeover there, is recorded as its own takeover at that generation,
/// though an earlier generation's takeover holds the same epoch: the two
/// stay two (M2 2.4; decisions/031). Before, the lookup read the epoch
/// alone, found the earlier generation's row and recorded nothing.
#[test]
fn an_epoch_adopted_at_a_later_generation_is_recorded_beside_the_earlier_ones_takeover() {
    use meridian_changes::groups::Groups;
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    drop(migrated);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "UPDATE book_partition_head SET writer_group = 1, epoch = 5, generation = 2
              WHERE partition <> 'control';
             INSERT INTO book_writer_group (writer_group, epoch, origin, generation,
                                            database_identity)
             SELECT 1, 5, 'a test', 2, database_identity FROM book_partition_head
              WHERE partition = 'control';
             INSERT INTO book_writer_took_over
                (generation, epoch, member, partitions, why, origin, at_ns)
             VALUES (1, 5, 'the earlier one', '{P0}', 'a test', 'a test', 1);",
        )
        .unwrap();
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_partitions(8);
    assert_eq!(store.adopt().unwrap(), 5);
    let recorded: Vec<(i32, String, i32)> = admin
        .query(
            "SELECT generation, why, coalesce(array_length(partitions, 1), 0)
               FROM book_writer_took_over WHERE epoch = 5 ORDER BY generation",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        recorded,
        vec![
            (1, "a test".to_string(), 1),
            (2, meridian_changes::groups::ASSIGNED.to_string(), 8)
        ],
        "two takeovers at one epoch in two generations stay two"
    );
}

/// R4 (ruled 2026-12-13): the migrate's stamp takes the takeovers' rows
/// with the heads -- no row is left at generation 0 beside a live epoch --
/// and each takeover's record keeps the key it was sent to `~control`
/// under, so none is sent again; only an epoch minted again at a later
/// generation is keyed by its generation too.
#[test]
fn the_stamp_takes_the_takeovers_rows_and_their_records_keep_their_keys() {
    let (url, store) = isolated();
    assert_eq!(store.adopt().unwrap(), 1);
    store
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    let keys = |store: &PostgresStore| -> Vec<String> {
        store
            .control_records_owed()
            .unwrap()
            .into_iter()
            .map(|owed| owed.key)
            .filter(|key| key.starts_with("control-record:took-over:"))
            .collect()
    };
    let before = keys(&store);
    assert_eq!(before, vec!["control-record:took-over:2".to_string()]);
    store.stamp_generation(3).unwrap();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let stamped: Vec<(i32, i64)> = admin
        .query(
            "SELECT generation, epoch FROM book_writer_took_over ORDER BY 1, 2",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(stamped, vec![(3, 2)], "the takeover's row stamped");
    assert_eq!(keys(&store), before, "sent again under another key");
    // The same epoch answered again at the next generation: another
    // takeover, another record.
    store
        .take_over(&meridian_changes::TookOver {
            token: Some(Token {
                generation: 4,
                epoch: 2,
            }),
            ..meridian_changes::TookOver::unnamed("a test")
        })
        .unwrap();
    assert_eq!(
        keys(&store),
        vec![
            "control-record:took-over:2".to_string(),
            "control-record:took-over:4:2".to_string()
        ]
    );
}

/// R2 (review-b1-pr2-r2-a): a head never written at a later generation --
/// as a restore's stamp leaves one no owner has taken -- is never brought
/// down to an earlier generation's token, whatever its epoch: the earlier
/// writer's batch is refused as fenced and the head is as it was (M2 3.3,
/// 4.7 step 4; restore 5.5, 5.7). Before, "never written above" took it at
/// the writer's own token and the batch committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_head_never_written_at_a_later_generation_is_not_brought_down() {
    use meridian_bor::partition_moves::rebalance;
    use meridian_bor::store::placement_of;
    let (url, migrated) = blocking(isolated);
    let (broker, zero, zero_store, mover) = blocking(|| raised_to_two(&url, 15));
    let (one, one_store) = blocking(|| group_member(&url, &broker, 1, 2, 8));
    let epoch = blocking(|| Store::adopt(one_store.as_ref())).unwrap() as i64;
    blocking(|| rebalance(&zero, zero_store.as_ref(), &mover));
    // P4 is group 1's and never written: stamped one generation up, at an
    // epoch no takeover recorded.
    let stamped: (i64, i32, i64) = blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let row = admin
            .query_one(
                "UPDATE book_partition_head SET generation = generation + 1, epoch = $1
                  WHERE partition = 'P4' RETURNING sequence, generation, epoch",
                &[&(epoch + 5)],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    });
    assert_eq!(stamped.0, 0, "P4 was written before the test wrote it");
    let account = (0..)
        .map(|n| unique(&format!("ACC-LATER-{n}")))
        .find(|a| placement_of(a, 8) == "P4")
        .unwrap();
    blocking(|| one_store.place_first(&account, &account)).unwrap();
    let refused = send(
        &one,
        RECORD_OPENING_BALANCE,
        &opening(&account, "INS-AAPL"),
        Some(PERSON),
    )
    .await;
    let held: (i64, i32, i64) = blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let row = admin
            .query_one(
                "SELECT sequence, generation, epoch FROM book_partition_head
                  WHERE partition = 'P4'",
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    });
    let refused = refused.map(|_| "committed");
    assert_eq!(
        held, stamped,
        "the head was brought down to an earlier generation's token: {refused:?}"
    );
    assert!(
        refused
            .as_ref()
            .is_err_and(|refused| refused.contains(meridian_changes::FENCED)),
        "{refused:?}"
    );
    blocking(move || drop((zero, one, zero_store, one_store, mover, migrated)));
}

/// A book whose heads stand at generation 0, never stamped, at an epoch far
/// past the seat's, under a record at generation 1. The take raises every
/// head to its token, a generation being compared before an epoch, its acts
/// answer, and the writer from before the record is fenced. A head back at 0
/// since is raised by its next act. The whole database back there, its
/// group's own row with it, refuses this writer, which steps down, and the
/// next take raises it again: nothing is refused for good.
#[test]
fn heads_at_generation_0_are_raised_by_a_take_at_generation_1_and_acts_answer() {
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    for table in ["book_partition_head", "book_writer_group"] {
        admin
            .batch_execute(&format!("UPDATE {table} SET epoch = 40"))
            .unwrap();
    }
    let member = || {
        let store = PostgresStore::connect(&url, 2)
            .unwrap()
            .with_groups(meridian_changes::groups::Groups::new(0, 1).unwrap())
            .with_partitions(8);
        store.pin_owners().unwrap();
        store
    };
    let mut tokens = || -> Vec<(i32, i64)> {
        let sql = "SELECT DISTINCT generation, epoch FROM book_partition_head ORDER BY 1, 2";
        let rows = admin.query(sql, &[]).unwrap();
        rows.iter().map(|row| (row.get(0), row.get(1))).collect()
    };
    // An act in each partition, and what each refused.
    let act = |store: &PostgresStore| -> Vec<String> {
        let partitions = (0..8).map(meridian_bor::store::partition_named);
        partitions
            .filter_map(|partition| {
                let account = super::moves::placed_in(store, &partition, 8);
                let refused = super::seats::act_once(store, &account).err()?;
                Some(format!("{partition}: {refused}"))
            })
            .collect()
    };
    let old = member();
    old.adopt().unwrap();
    assert_eq!(act(&old), [""; 0], "before the record");
    assert!(tokens().iter().all(|(generation, _)| *generation == 0));

    let record = super::placing::record_of("generation-0", 1);
    let open = super::placing::opener(&record);
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let taken = |holder: &str| {
        let taken = meridian_changes::seat::take_items(&*open, &seat, holder, "a test").unwrap();
        let store = member();
        store.places_through_record(
            super::placing::opener(&record),
            super::placing::held_now(&record, 0, 1),
        );
        let raised = store.take_over(&meridian_changes::TookOver {
            member: holder.into(),
            token: Some(taken.token),
            items: taken.items,
            ..meridian_changes::TookOver::unnamed("a test")
        });
        raised.expect("the heads raised to the take's token");
        (store, taken.token)
    };
    let (store, token) = taken("bor-0");
    let stored = |token: Token| vec![(token.generation as i32, token.epoch as i64)];
    assert_eq!((token.generation, tokens()), (1, stored(token)), "raised");
    assert_eq!(act(&store), [""; 0]);
    let refused = act(&old);
    assert!(refused.len() == 8 && refused.iter().all(|why| why.contains("fenced")));

    let back = |which: &str| {
        let sql = "UPDATE book_partition_head SET generation = 0, epoch = 40";
        let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        client.batch_execute(&format!("{sql} {which}")).unwrap();
    };
    back("WHERE partition <> 'control'");
    assert_eq!(act(&store), [""; 0], "raised by the act");
    assert_eq!(tokens(), stored(token));
    back("");
    let refused = act(&store);
    assert!(refused.len() == 8 && refused.iter().all(|why| why.contains("fenced")));
    let (store, token) = taken("bor-1");
    assert_eq!(tokens(), stored(token));
    assert_eq!(act(&store), [""; 0]);
}

/// `P0`'s head put at `head`, by hand: a raise that lost a tail, or a record
/// restored, as its database then has it.
fn put_head(admin: &mut postgres::Client, (generation, epoch, sequence): (i32, i64, i64)) {
    let put = admin.execute(
        "UPDATE book_partition_head SET generation = $1, epoch = $2, sequence = $3
          WHERE partition = 'P0'",
        &[&generation, &epoch, &sequence],
    );
    assert_eq!(put.unwrap(), 1);
}

fn at(generation: u32, epoch: u64, sequence: u64) -> meridian_bus::read_after::Head {
    meridian_bus::read_after::Head {
        generation,
        epoch,
        sequence,
        ..Default::default()
    }
}

fn every_position() -> PositionsRead {
    PositionsRead {
        scope: Scope::Everything,
        account_id: String::new(),
        since: None,
        business_date: String::new(),
        at: None,
        limit: 10,
        cursor: String::new(),
    }
}

/// M2 section 5, rules 1 and 3: a page says the token of its partition's
/// head beside the sequence, both of the snapshot it was read in. While the
/// partition is raised, over and over, no page says one owner's sequence
/// under another's token.
#[test]
fn a_page_says_the_head_and_its_token_of_one_snapshot_across_a_raise() {
    let (url, store) = isolated();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    put_head(&mut admin, (1, 5, 100));
    let page = || store.positions(&every_position());
    assert_eq!(page().unwrap().as_of["P0"], at(1, 5, 100));
    let raising = std::thread::spawn(move || {
        for n in 0..200_i64 {
            put_head(&mut admin, (1, 6 + n, 1_000 + 6 + n));
        }
    });
    let mut said = Vec::new();
    while !raising.is_finished() {
        said.push(page().unwrap().as_of["P0"]);
    }
    raising.join().unwrap();
    said.retain(|head| head.epoch != 5);
    assert!(
        said.iter().all(|head| head.sequence == 1_000 + head.epoch),
        "{said:?}"
    );
    assert_eq!(page().unwrap().as_of["P0"], at(1, 205, 1_205));
}

/// M2 section 5, rule 1, across a restore: a read naming where it was
/// answered before is behind the restored record's head, though that head's
/// sequence is lower. It is answered at once and says the new token, and is
/// not refused until the record passes the old sequence with other records.
#[test]
fn a_read_after_a_restore_is_answered_from_the_restored_record() {
    let (url, store) = isolated();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    put_head(&mut admin, (1, 5, 100));
    let reads = meridian_bus::read_after::Reads::default();
    reads.set_bound(std::time::Duration::from_millis(50));
    reads.keep("bor", meridian_bor::writer::position(store.clone()));
    let read = |after: &meridian_bor::store::Mark| {
        let after = meridian_bor::store::watermark_of(after);
        reads.answer("platform.bor.query.list-positions", &after, || {
            let page = store.positions(&every_position());
            page.map(|page| page.as_of).map_err(|f| f.to_string())
        })
    };
    let before = read(&Default::default()).unwrap();
    put_head(&mut admin, (2, 1, 60));
    let after = read(&before).expect("answered from the restored record");
    assert_eq!(after["P0"], at(2, 1, 60));
    assert!(
        read(&[("P0".to_string(), at(2, 1, 61))].into()).is_err(),
        "one ahead of the restored record is still waited for"
    );
}

/// M2 section 5, rules 3 and 4: a read of the record's past that a read
/// replica answers from two snapshots, its partition raised between them with
/// a tail lost, says neither head for both. The answer is thrown away and
/// the read made again, once; raised under that one too, it is refused to be
/// asked again.
#[test]
fn a_read_of_two_snapshots_across_a_raise_is_made_again_and_never_marked_between() {
    use meridian_bor::reader::ReaderStore;
    use meridian_changes::moves::points;
    use std::sync::atomic::{AtomicI64, Ordering};
    let (url, store) = isolated();
    let admin = std::sync::Mutex::new(postgres::Client::connect(&url, postgres::NoTls).unwrap());
    let epochs = AtomicI64::new(5);
    let raise = move |sequence| {
        let epoch = epochs.fetch_add(1, Ordering::SeqCst);
        put_head(&mut admin.lock().unwrap(), (1, epoch, sequence));
    };
    let reader = ReaderStore::new(
        store.clone(),
        Some(store.clone() as Arc<dyn Store>),
        1 << 20,
        Arc::new(meridian_bor::store::Mark::new),
    );
    // An account with nothing in it: the page's heads, then its book.
    let mut read = every_position();
    read.account_id = "ACC-TWO".into();
    read.business_date = "2026-09-09".into();
    let snapshots = Arc::new(AtomicI64::new(0));
    let raised_at = Arc::new(AtomicI64::new(2));
    let (taken, last) = (snapshots.clone(), raised_at.clone());
    points::arm(
        "book.read.stamped",
        "book",
        Arc::new(move |_| {
            // At 100 at the first; raised, cut to 85, before each second.
            let n = taken.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                raise(100);
            } else if n % 2 == 0 && n <= last.load(Ordering::SeqCst) {
                raise(85);
            }
            Ok(())
        }),
    );
    let answered = || {
        snapshots.store(0, Ordering::SeqCst);
        meridian_bus::read_after::begin_read();
        let page = reader.positions(&read);
        (
            page.map(|page| page.as_of),
            snapshots.load(Ordering::SeqCst),
        )
    };
    let (once, looks) = answered();
    let (once, stamped) = (once.unwrap(), Store::heads(&reader).unwrap());
    assert_eq!((once["P0"], looks), (at(1, 6, 85), 4), "read again, whole");
    assert_eq!(stamped["P0"], at(1, 6, 85), "and marked where it was read");
    raised_at.store(4, Ordering::SeqCst);
    let (twice, looks) = answered();
    points::disarm("book.read.stamped", "book");
    let refused = twice.expect_err("raised under it twice").to_string();
    assert!(looks == 4 && refused.contains("P0"), "{looks}: {refused}");
}
