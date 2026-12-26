//! Rows PR 1, review R3: a range moved into a writer group through the
//! ownership record, as its target writer learns it and as its open
//! leaves it (M2 2.3, 3.3, 4.2 step 5; DL 2026-12-20, ruling A).

use super::moves::{mover_of, now, opener, range_row, record_of};
use super::seats::token;
use super::*;
use meridian_changes::assignment;
use meridian_changes::groups::Groups;
use meridian_changes::seat::Seat;
use meridian_changes::token::Token;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
use meridian_lake::store::StoreError;

/// One lake database and two writer groups, each its own store, adopted
/// there: the database and group 0's and group 1's stores.
pub(super) fn two_groups(tag: &str) -> (Scratch, Arc<PostgresStore>, Arc<PostgresStore>) {
    let (url, migrated) = isolated(tag);
    drop(migrated);
    let member = |group: u32| {
        let store = Arc::new(
            PostgresStore::connect(&url, 4)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap()),
        );
        store.adopt().unwrap();
        store
    };
    let (zero, one) = (member(0), member(1));
    (url, zero, one)
}

/// A dataset whose rendezvous owner over two groups is `group`, written
/// once by `writer`.
pub(super) fn written_by(writer: &PostgresStore, group: u32, tag: &str) -> String {
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == group)
        .unwrap();
    writer
        .record(&dataset, vec![trade(&dataset, "w0", "BTC-USD", 10)], 1_000)
        .unwrap();
    dataset
}

/// Group `group`'s seat taken in the record by `holder`, its store taken
/// over under the take's answer and placing through the record under it,
/// as a writer starting with several groups does: the seat as the record
/// answers it at each ask.
pub(super) fn seated(
    store: &PostgresStore,
    record: &Scratch,
    group: u32,
    holder: &str,
) -> Arc<assignment::Seated> {
    seated_through(store, record, group, holder, opener(record))
}

/// [`seated`], the store placing and learning through `open`.
fn seated_through(
    store: &PostgresStore,
    record: &Scratch,
    group: u32,
    holder: &str,
    open: Arc<meridian_lake::partition_moves::OpenRecord>,
) -> Arc<assignment::Seated> {
    let seated = taken_over(store, record, group, holder);
    store.places_through_record(open, Arc::clone(&seated));
    seated
}

/// Group `group`'s seat taken in the record by `holder`, and `store` taken
/// over under the take's answer: the seat as held from then.
pub(super) fn taken_over(
    store: &dyn Store,
    record: &Scratch,
    group: u32,
    holder: &str,
) -> Arc<assignment::Seated> {
    let seat = Seat {
        store: "lake".into(),
        writer_group: group,
        writer_groups: 2,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, holder, "a test's writer")
            .unwrap();
    Store::take_over(
        store,
        &meridian_changes::TookOver {
            member: holder.into(),
            previous: String::new(),
            why: "a test's takeover".into(),
            at_ns: 1,
            token: Some(taken.token),
            items: taken.items,
        },
    )
    .unwrap();
    let (holder, seat) = (holder.to_string(), taken.token);
    Arc::new(move || {
        Some(assignment::Mover {
            holder: holder.clone(),
            seat,
        })
    })
}

/// Group 0's mover over `zero`'s database, through `record` under `seat`.
pub(super) fn mover(
    zero: &Arc<PostgresStore>,
    record: &Scratch,
    seat: Arc<assignment::Seated>,
) -> Mover {
    Mover::new(
        vec![Arc::clone(zero)],
        zero.groups(),
        Settings {
            switch: std::time::Duration::from_secs(2),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(record), seat)
}

/// R3 F1 (M2 2.3, a token per item from the record; 4.2 step 5, the target
/// serves; DL 2026-12-20, ruling A): a range moved into group 1 through
/// the record, its writer seated there before the move, is written by that
/// writer -- the token it holds for the range learnt from the record's row
/// -- and nothing says a newer writer holds it. Before, the writer compared
/// its seat's token with the head the switch's token opened, above it: the
/// write was refused as fenced, and its member told to step down.
#[test]
fn a_range_moved_into_a_group_is_written_by_its_writer_under_the_records_token_never_fenced() {
    let (url, zero, one) = two_groups("lake-learn-in");
    let dataset = written_by(&zero, 0, "learnin");
    zero.pin_owners().unwrap();
    let record = record_of("lake_learn_in_record", &dataset, 2, (0, 0));
    seated(&one, &record, 1, "lake-1");
    let ended = mover(&zero, &record, mover_of(&record))
        .run(&dataset, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(0), None),
        "the record names group 1: {row:?}"
    );
    one.read_owners().unwrap();
    one.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .expect("group 1's writer writes the range moved into its group");
    assert!(
        !meridian_changes::fenced_seen(),
        "group 1's writer was told a newer writer holds the range"
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "written under the record's token"
    );
}

/// R4 F1 (M2 6.1: "commits and reads go on under the tokens members hold";
/// 4.1, a refusal per item; section 5 rule 8; T12): a range moved into
/// group 1 through the record, its writer seated there before the move,
/// written while the record does not answer that writer. The token it
/// holds for the range is not learnt: that write alone is refused, to be
/// asked again, naming the control database and the range -- never fenced,
/// so the writer never steps down -- while another of group 1's ranges is
/// written on; once the record answers, the range is written under the
/// record's token. Before, the learn failed silently, the compare found the
/// head above the writer's token, and the write was refused as fenced.
#[test]
fn a_range_moved_into_a_group_written_while_the_record_does_not_answer_is_refused_by_name_never_fenced(
) {
    let (url, zero, one) = two_groups("lake-learn-silent");
    let dataset = written_by(&zero, 0, "learnsilent");
    let other = written_by(&one, 1, "learnsilentother");
    zero.pin_owners().unwrap();
    let record = record_of("lake_learn_silent_record", &dataset, 2, (0, 0));
    let silent = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let open: Arc<meridian_lake::partition_moves::OpenRecord> = {
        let (silent, record) = (Arc::clone(&silent), opener(&record));
        Arc::new(move || {
            if silent.load(std::sync::atomic::Ordering::SeqCst) {
                return Err("connection refused: the record is out of reach".into());
            }
            record()
        })
    };
    seated_through(&one, &record, 1, "lake-1", open);
    let ended = mover(&zero, &record, mover_of(&record))
        .run(&dataset, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let row = now(&record, &dataset);
    one.read_owners().unwrap();
    silent.store(true, std::sync::atomic::Ordering::SeqCst);
    let refused = one.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000);
    match &refused {
        Err(meridian_lake::store::StoreError::RecordUnread(words)) => assert!(
            words.contains("control database") && words.contains(dataset.as_str()),
            "refused naming the control database and the range: {words}"
        ),
        other => panic!("refused to be asked again, never fenced: {other:?}"),
    }
    assert!(
        !meridian_changes::fenced_seen(),
        "group 1's writer was told a newer writer holds the range"
    );
    one.record(&other, vec![trade(&other, "w2", "BTC-USD", 30)], 3_000)
        .expect("another of group 1's ranges is written on");
    silent.store(false, std::sync::atomic::Ordering::SeqCst);
    one.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .expect("written once the record answers");
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "written under the record's token"
    );
}

/// B2 part 2b, F8 (M2 4.2: the source owns the item until its let-go, "under
/// A's unchanged token"; 2.3): a range moved into group 1, its writer not
/// having learnt its token, and a move away from group 1 intended since and
/// not let go. It is group 1's still: its writer learns the token from the
/// row, moving, and writes it. Before, a moving row taught nothing, the
/// head stood above the seat's token, and a sound writer was refused as
/// fenced and told to step down.
#[test]
fn a_range_moved_in_and_intended_away_is_written_by_its_source_until_its_let_go_never_fenced() {
    use meridian_changes::moves::points;
    let (url, zero, one) = two_groups("lake-learn-moving");
    let dataset = written_by(&zero, 0, "learnmoving");
    zero.pin_owners().unwrap();
    let record = record_of("lake_learn_moving_record", &dataset, 2, (0, 0));
    seated(&one, &record, 1, "lake-1");
    let mover = mover(&zero, &record, mover_of(&record));
    let ended = mover
        .run(&dataset, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    points::arm(
        "lake.move.intended",
        &dataset,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    let away = mover.run(&dataset, 0, &Asked::default());
    points::disarm("lake.move.intended", &dataset);
    assert!(away.is_err(), "stopped once intended: {away:?}");
    let row = now(&record, &dataset);
    assert_eq!((row.writer_group, row.moving_to), (1, Some((0, 0))));
    one.read_owners().unwrap();
    one.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .expect("written by the source's writer until its let-go");
    assert!(
        !meridian_changes::fenced_seen(),
        "the source's writer was told a newer writer holds the range"
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "under its unchanged token"
    );
}

/// R3 F1, the move home to group 0: a range of group 1's moved into group
/// 0 through the record by group 0's mover is written by group 0's writer,
/// the mover's own process, under the record's token -- learnt where its
/// store opened the range -- and nothing says a newer writer holds it.
/// Before, the mover's own process was refused as fenced by its own move,
/// and told to step down.
#[test]
fn a_range_moved_home_to_group_0_is_written_by_its_writer_under_the_records_token_never_fenced() {
    let (url, zero, one) = two_groups("lake-learn-home");
    let dataset = written_by(&one, 1, "learnhome");
    zero.pin_owners().unwrap();
    let record = record_of("lake_learn_home_record", &dataset, 2, (1, 0));
    seated(&one, &record, 1, "lake-1");
    let seat = seated(&zero, &record, 0, "lake-0");
    let ended = mover(&zero, &record, seat)
        .run(&dataset, 0, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "the record names group 0: {row:?}"
    );
    zero.read_owners().unwrap();
    zero.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .expect("group 0's writer writes the range moved home");
    assert!(
        !meridian_changes::fenced_seen(),
        "group 0's writer was told a newer writer holds the range"
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "written under the record's token"
    );
}

/// R3 F2 (M2 3.3, no head brought down; I1, I3): an open under the
/// record's token done already -- by a mover deposed meanwhile, or by the
/// sweep of the next -- answers done and writes nothing: the head stays
/// past its close, at what was written under the token since. Before, the
/// second open took the head back to the close over the rows written
/// after it.
#[test]
fn an_open_under_a_token_done_already_answers_done_and_never_takes_the_head_back_to_its_close() {
    let (url, writer) = isolated("lake-open-twice");
    assert_eq!(writer.adopt().unwrap(), 1);
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let dataset = unique("coinbase-1:daily");
    let subject = unique("LCL-BTC");
    writer
        .record(
            &dataset,
            vec![close(&dataset, "a", &subject, "2026-10-01", 1)],
            10,
        )
        .unwrap();
    let closing = writer.range_tip(&dataset).unwrap().expect("its row").head;
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    let at = Token {
        generation: 1,
        epoch: 41,
    };
    assert_eq!(
        writer
            .open_under(&writer, &dataset, closing, 0, None, Some(at), None)
            .expect("opened"),
        41
    );
    writer
        .record(
            &dataset,
            vec![close(&dataset, "b", &subject, "2026-10-02", 2)],
            20,
        )
        .expect("written under the token it opened at");
    let written = writer.range_tip(&dataset).unwrap().expect("its row").head;
    assert!(written > closing, "{written} {closing}");
    assert_eq!(
        writer
            .open_under(&writer, &dataset, closing, 0, None, Some(at), None)
            .expect("the same open again answers done"),
        41
    );
    let tip = writer.range_tip(&dataset).unwrap().expect("its row");
    assert_eq!(
        (tip.head, tip.let_go, tip.epoch),
        (written, false, 41),
        "the head is never taken back to its close"
    );
}

/// Review rows PR 1b, the split of a range moved in (M2 2.3; section 6.1, a
/// split's children stay with their parent's group): a range moved into
/// group 1 through the record and split by its writer is written by that
/// writer, each child under its parent's token, and nothing says a newer
/// writer holds one, by another of its processes' stores too, which learns
/// a child from the record. Before, each child's head was made at the switch's token, above the
/// seat's the writer held for it: its first write was refused as fenced,
/// and the writer's member told to step down.
#[test]
fn a_range_moved_into_a_group_and_split_is_written_by_its_writer_never_fenced() {
    let (url, zero, one) = two_groups("lake-learn-split");
    let dataset = written_by(&zero, 0, "learnsplit");
    zero.pin_owners().unwrap();
    let record = record_of("lake_learn_split_record", &dataset, 2, (0, 0));
    let seat = seated(&one, &record, 1, "lake-1");
    // The same writer's, over the same database: it does not split, and
    // learns a child from the record alone.
    let beside = Arc::new(
        PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap()),
    );
    beside.adopt().unwrap();
    Store::take_over(
        &*beside,
        &meridian_changes::TookOver {
            member: "lake-1".into(),
            token: seat().map(|by| by.seat),
            ..meridian_changes::TookOver::unnamed("a test's takeover")
        },
    )
    .unwrap();
    beside.places_through_record(opener(&record), seat);
    let ended = mover(&zero, &record, mover_of(&record))
        .run(&dataset, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let row = now(&record, &dataset);
    one.read_owners().unwrap();
    let split = one
        .split_partition(&dataset, "tests", "a range moved in", 1_500)
        .expect("group 1's writer splits the range moved into its group");
    // A subject of each child's, with no address: the lake places it.
    let subject = |child: &str| {
        let (_, lo, hi) = meridian_lake::range::parse(child);
        (0..)
            .map(|n| format!("SUBJECT-{n}"))
            .find(|subject| (lo..=hi).contains(&meridian_lake::range::hash(subject)))
            .unwrap()
    };
    let children = split.children.iter().zip([&one, &beside]);
    for (at, (child, writer)) in children.enumerate() {
        let at = at as i64;
        writer.read_owners().unwrap();
        writer
            .record(
                &dataset,
                vec![trade(&dataset, &format!("s{at}"), &subject(child), 20 + at)],
                2_000 + at,
            )
            .unwrap_or_else(|refused| panic!("{child} is written by its writer: {refused:?}"));
        assert!(
            !meridian_changes::fenced_seen(),
            "group 1's writer was told a newer writer holds {child}"
        );
        let (group, epoch, generation, state) = range_row(&url, child);
        assert_eq!(
            (group, epoch as u64, generation as u32, state.as_str()),
            (1, row.token.epoch, row.token.generation, "open"),
            "{child} is written under its parent's token"
        );
    }
}

/// The epoch of each of `dataset`'s changes, kept and served, in sequence
/// order, as `store` reads its log.
fn log_epochs(store: &PostgresStore, dataset: &str) -> Vec<(u64, u64)> {
    Store::read_changes(store, dataset, 0, meridian_changes::PAGE_MOST)
        .expect("the range's log is read")
        .changes
        .iter()
        .map(|change| (change.sequence, change.epoch))
        .collect()
}

/// PR CI 51017592445 (failover ha-2 and tolerant, rebalance: "lake: 2
/// commit(s) at an epoch below one before it"; M2 2.3, a token per item;
/// 3.3, the compare; 7.1 I1): each row of a range, kept and served, says
/// the epoch of the token its head was admitted under -- the record's for
/// the range, its move's switch's -- and never its writer's seat's, so the
/// epochs along the range's log never fall. Group 0's seat is above group
/// 1's; the range is written, moved 0 to 1, written, moved home, written.
/// Before, each row was stamped with its writer's seat's epoch, read
/// apart from the compare: group 1's rows after the move in said its
/// seat's, below the rows before them, and a follower holding the
/// record's epoch dropped the range.
#[test]
fn a_ranges_rows_say_the_token_their_head_was_admitted_under_never_their_writers_seats() {
    let (_url, zero, one) = two_groups("lake-row-epochs");
    let dataset = written_by(&zero, 0, "rowepochs");
    zero.pin_owners().unwrap();
    let record = record_of("lake_row_epochs_record", &dataset, 2, (0, 0));
    seated(&one, &record, 1, "lake-1");
    let seat = seated(&zero, &record, 0, "lake-0");
    let seats = (Store::epoch(zero.as_ref()), Store::epoch(one.as_ref()));
    assert!(seats.0 > seats.1, "group 0's seat is above group 1's");
    let mover = mover(&zero, &record, seat);
    let write = |store: &PostgresStore, n: i64| {
        store.read_owners().unwrap();
        store
            .record(
                &dataset,
                vec![trade(&dataset, &format!("k{n}"), "BTC-USD", 10 + n)],
                1_000 + n,
            )
            .expect("kept by the range's writer");
        store
            .serve_unkept(
                &dataset,
                vec![trade(&dataset, &format!("s{n}"), "BTC-USD", 20 + n)],
                &["reporting-1".to_string()],
                None,
                1_500 + n,
            )
            .expect("served by the range's writer");
    };
    let mut tokens = Vec::new();
    let mut heads = Vec::new();
    let mut step = |writer: &PostgresStore, n: i64| {
        write(writer, n);
        tokens.push(now(&record, &dataset).token.epoch);
        heads.push(log_epochs(writer, &dataset).len());
    };
    step(&zero, 1);
    for (target, writer, n) in [(1, &one, 2), (0, &zero, 3)] {
        let ended = mover
            .run(&dataset, target, &Asked::default())
            .expect("the move ran");
        assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
        step(writer, n);
    }
    assert!(tokens[0] < tokens[1] && tokens[1] < tokens[2], "{tokens:?}");
    let log = log_epochs(&zero, &dataset);
    assert!(
        log.windows(2).all(|pair| pair[0].1 <= pair[1].1),
        "an epoch fell along the range's log (seats {seats:?}, tokens {tokens:?}): {log:?}"
    );
    // The kept row and the served one of each step, at the record's token
    // for the range then.
    for (at, token) in tokens.iter().enumerate() {
        let written = &log[heads[at] - 2..heads[at]];
        assert!(
            written.iter().all(|(_, epoch)| epoch == token),
            "step {at}'s rows say the record's token {token} (seats {seats:?}): {written:?} of {log:?}"
        );
    }
    assert!(
        !meridian_changes::fenced_seen(),
        "a writer was told a newer writer holds the range"
    );
}

/// PR CI 51223450425 (failover ha part 2, rebalance: "this writer's
/// generation 2 epoch 16, the partition's generation 2 epoch 26"; M2 3.2, a
/// seat's epoch is raised by the member taking it; DL 2026-12-22, the seat
/// seed and a held seat): a migrate's seed run beside a seated writer --
/// every `helm upgrade` runs one -- leaves that writer's seat as it took
/// it, though a range moved into its group stands above the seat. The
/// range is moved away and back, and the writer learns the new token from
/// the record and writes it: nothing says a newer writer holds it. Before,
/// the seed raised the seat's epoch to the moved-in range's under its
/// holder, the learn found a seat that was no longer the one this member
/// took and learnt nothing, and the write was refused as fenced: the
/// writer stepped down.
#[test]
fn a_range_moved_in_again_after_a_migrates_seed_is_written_by_its_seated_writer_never_fenced() {
    let (_url, zero, one) = two_groups("lake-seed-held");
    let dataset = written_by(&zero, 0, "seedheld");
    zero.pin_owners().unwrap();
    let record = record_of("lake_seed_held_record", &dataset, 2, (0, 0));
    seated(&one, &record, 1, "lake-1");
    let seat = seated(&zero, &record, 0, "lake-0");
    let mover = mover(&zero, &record, seat);
    let moved = |to: u32| {
        let ended = mover
            .run(&dataset, to, &Asked::default())
            .expect("the move ran");
        assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    };
    let write = |store: &PostgresStore, n: i64| {
        store.read_owners().unwrap();
        store.record(
            &dataset,
            vec![trade(&dataset, &format!("w{n}"), "BTC-USD", 10 + n)],
            1_000 + n,
        )
    };
    let seat_of = |group: u32| Seat {
        store: "lake".into(),
        writer_group: group,
        writer_groups: 2,
    };
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    moved(1);
    write(&one, 1).expect("group 1's writer writes the range moved into its group");
    let took = meridian_changes::seat::now(&mut client, &seat_of(1)).unwrap();
    let above = now(&record, &dataset).token.epoch;
    assert!(above > took.epoch, "the range stands above the seat");
    // The migrate's seat seed, as `meridian_member::record` runs it.
    let seeds = one.seed_epochs(2).unwrap();
    assert!(
        seeds.contains(&(1, above as i64)),
        "the seed is given the moved-in range's epoch for group 1: {seeds:?}"
    );
    for (group, epoch) in seeds {
        meridian_changes::seat::seed(&mut client, &seat_of(group), epoch).unwrap();
    }
    moved(0);
    write(&zero, 2).expect("group 0's writer writes the range moved home");
    moved(1);
    write(&one, 3).expect("group 1's writer writes the range moved in again, after the seed");
    assert!(
        !meridian_changes::fenced_seen(),
        "a writer was told a newer writer holds the range"
    );
    let after = meridian_changes::seat::now(&mut client, &seat_of(1)).unwrap();
    assert_eq!(
        (after.holder, after.generation, after.epoch),
        (took.holder, took.generation, took.epoch),
        "the seat is as its holder took it"
    );
}

/// M2 7.1 I1, the tail: what a batch's answer says its range's rows were
/// committed under is what its rows say in the store -- carried out of the
/// commit, for its changes to be told under -- where the range is held
/// above its writer's seat, kept and served. Before, the answer said none,
/// and the tail read the store's epoch again after the commit: the seat's,
/// which a follower comparing a change with the store's row dropped.
#[test]
fn a_batchs_answer_says_the_epoch_its_rows_were_committed_under_above_its_writers_seat() {
    let (_url, zero, one) = two_groups("lake-told-epochs");
    let dataset = written_by(&zero, 0, "toldepochs");
    zero.pin_owners().unwrap();
    let record = record_of("lake_told_epochs_record", &dataset, 2, (0, 0));
    seated(&one, &record, 1, "lake-1");
    let ended = mover(&zero, &record, mover_of(&record))
        .run(&dataset, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let token = now(&record, &dataset).token.epoch;
    assert!(token > Store::epoch(one.as_ref()), "held above its seat");
    one.read_owners().unwrap();
    let kept = one
        .record(&dataset, vec![trade(&dataset, "k1", "BTC-USD", 20)], 2_000)
        .unwrap();
    let served = one
        .serve_unkept(
            &dataset,
            vec![trade(&dataset, "s1", "BTC-USD", 30)],
            &["reporting-1".to_string()],
            None,
            2_500,
        )
        .unwrap();
    let log = log_epochs(&one, &dataset);
    for (answer, row) in [(&kept, log[log.len() - 2]), (&served, log[log.len() - 1])] {
        assert_eq!(
            (answer.epoch_of(&dataset), row.1),
            (Some(token), token),
            "the answer and the row say the record's token: {log:?}"
        );
    }
}

/// How many of `dataset`'s rows in the lake at `url`, its own and each
/// range's, no row names a writer group for, and each group named.
fn named_rows(url: &str, dataset: &str) -> (i64, Vec<i32>) {
    let rows = postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT writer_group FROM lake_partition
              WHERE dataset = $1 OR starts_with(dataset, $1 || '/') ORDER BY dataset",
            &[&dataset],
        )
        .unwrap();
    let groups: Vec<Option<i32>> = rows.iter().map(|row| row.get(0)).collect();
    (
        groups.iter().filter(|group| group.is_none()).count() as i64,
        groups.into_iter().flatten().collect(),
    )
}

/// PR CI 51017592445, ha-2 (CTO 2026-12-22, change 1; M2 4.3 steps 4 and
/// 5: a count changes nothing by itself, and no member computes an owner
/// from its own count): a range first written with its row unnamed, the
/// record seeded naming group 0 for it, is named group 0 by the pin at two
/// groups -- the record's row -- whatever its dataset's rendezvous owner at
/// the member's count is, here group 1. Group 1's write is then answered
/// "not the owner", naming group 0, and the sweep moves it to group 1 by
/// an intent, under a token the switch mints. Before, the pin named it
/// group 1 by the member's count: group 1 wrote a range the record placed
/// at group 0, under its own seat.
#[test]
fn an_unnamed_range_is_named_by_the_records_row_never_by_its_members_count() {
    let (url, zero, one) = two_groups("lake-pin-record");
    let dataset = written_by(&one, 1, "pinrecord");
    assert_eq!(named_rows(&url, &dataset), (1, vec![]), "written unnamed");
    let record = record_of("lake_pin_record", &dataset, 2, (0, 0));
    // Named before the take, which then raises it, as at a writer's start.
    zero.places_through_record(opener(&record), Arc::new(|| None));
    let pinned = zero.pin_owners();
    assert_eq!(
        (pinned.as_ref().ok(), named_rows(&url, &dataset)),
        (Some(&1), (0, vec![0])),
        "named group 0, the record's, not its rendezvous owner at two groups, group 1: {pinned:?}"
    );
    let seat = seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    one.read_owners().unwrap();
    let by_one = one
        .record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .map(|done| done.head);
    assert!(
        matches!(by_one, Err(StoreError::NotOwned { group: 0, .. })),
        "group 1 is not its owner, group 0 is: {by_one:?}"
    );
    let named = now(&record, &dataset);
    let seats = (Store::epoch(zero.as_ref()), Store::epoch(one.as_ref()));
    let swept = mover(&zero, &record, seat).sweep();
    let after = now(&record, &dataset);
    let moved = match &swept[..] {
        [Ended::Moved(moved)] => (moved.from_group, moved.to_group, moved.epoch),
        _ => panic!("moved to its rendezvous owner by the sweep, once: {swept:?}"),
    };
    assert_eq!(
        (moved, after.writer_group, after.database, after.moving_to),
        ((0, 1, after.token.epoch), 1, Some(0), None),
        "moved from group 0 to group 1 through the record: {after:?}"
    );
    assert!(
        after.token.epoch > named.token.epoch.max(seats.0).max(seats.1),
        "under a token its switch minted: {after:?}, before {named:?}, seats {seats:?}"
    );
    let (group, epoch, _, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, state.as_str()),
        (1, after.token.epoch, "open"),
        "opened for group 1 under it"
    );
    one.read_owners().unwrap();
    one.record(&dataset, vec![trade(&dataset, "w2", "BTC-USD", 30)], 3_000)
        .expect("written by group 1, the record's group for it now");
}

/// A range the record gives group 1, its rendezvous owner group 0, named by
/// group 0 only after group 1 took its seat: no take raised it under a name
/// it did not have, so its move waits, refused to be asked again, until
/// group 1's next take (M2 4.2 step 2), which the refusal names.
#[test]
fn a_range_named_after_its_groups_take_is_moved_after_the_next_take() {
    let (url, zero, one) = two_groups("lake-pin-after");
    let dataset = written_by(&zero, 0, "pinafter");
    let record = record_of("lake_pin_after", &dataset, 2, (1, 0));
    seated(&one, &record, 1, "lake-1");
    let seat = seated(&zero, &record, 0, "lake-0");
    assert_eq!(zero.pin_owners().unwrap(), 1);
    assert_eq!(named_rows(&url, &dataset), (0, vec![1]), "the record's");
    let mover = mover(&zero, &record, seat);
    for _ in 0..2 {
        let swept = mover.sweep();
        assert!(swept.is_empty(), "{swept:?}");
        let row = now(&record, &dataset);
        assert_eq!((row.writer_group, row.moving_to), (1, None), "undone");
        assert_eq!(range_row(&url, &dataset).3, "open");
    }
    assert!(mover.begin(&dataset));
    let refused = format!("{:?}", mover.run(&dataset, 0, &Asked::default()));
    assert!(
        refused.contains("writer group 1's seat")
            && refused.contains("takes its seat again, at a restart or a failover"),
        "{refused}"
    );
    seated(&one, &record, 1, "lake-1-next");
    let swept = mover.sweep();
    assert!(matches!(&swept[..], [Ended::Moved(_)]), "{swept:?}");
    assert_eq!(now(&record, &dataset).writer_group, 0);
}

/// CTO 2026-12-22, change 1: a split's child, which the record holds no
/// row of, is named by its nearest ancestor's row there; a range the
/// record holds no row of, or of any ancestor, by its dataset's rendezvous
/// owner at the lake's count, as before. Green when written, with the
/// test above.
#[test]
fn a_splits_child_is_named_by_its_ancestors_row_and_a_range_the_record_holds_no_row_of_by_its_count(
) {
    let (url, zero, one) = two_groups("lake-pin-child");
    let split = written_by(&one, 1, "pinchild");
    Store::split_partition(one.as_ref(), &split, "admin-1", "two halves", 1_100).unwrap();
    let unplaced = written_by(&one, 1, "pinunplaced");
    assert_eq!(named_rows(&url, &split), (3, vec![]), "born unnamed");
    let record = record_of("lake_pin_child_record", &split, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    assert_eq!(zero.pin_owners().unwrap(), 4);
    assert_eq!(
        named_rows(&url, &split),
        (0, vec![0, 0, 0]),
        "the split range and its children: the record's group for their dataset"
    );
    assert_eq!(
        named_rows(&url, &unplaced),
        (0, vec![1]),
        "no row in the record: its rendezvous owner at two groups"
    );
}

/// CTO 2026-12-22, change 1 ("the record silent: nothing pinned, the start
/// waits as for its seat"): where the record is wired and does not answer,
/// the pin names nothing -- never by the member's count -- and is refused
/// naming the control database's silence. Before, the pin never asked the
/// record: the range was named by the member's count.
#[test]
fn a_silent_record_pins_nothing_and_the_refusal_names_its_silence() {
    let (url, zero, one) = two_groups("lake-pin-silent");
    let dataset = written_by(&one, 1, "pinsilent");
    zero.places_through_record(
        Arc::new(|| -> Result<postgres::Client, String> { Err("connection refused".to_string()) }),
        Arc::new(|| None),
    );
    match zero.pin_owners() {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(meridian_changes::seat::CONTROL_SILENT)
                && words.contains("nothing is pinned"),
            "{words}"
        ),
        other => panic!("refused naming the record's silence: {other:?}"),
    }
    assert_eq!(named_rows(&url, &dataset), (1, vec![]), "nothing named");
}

/// The take-over's rule B as re-ruled, condition 2 (CTO 2026-12-24): a
/// session on the record refused for a right its login lacks (SQLSTATE
/// 42501, told by its type) pins nothing, as a silent record does, and is
/// never worded as the control database's silence: the words keep the
/// server's code and name the right, so `waiting` tells an operator a
/// grant has not landed, not to look at a database that answers. Before,
/// every session not opened was worded as that silence.
#[test]
fn a_right_not_granted_at_the_pins_read_pins_nothing_and_is_never_called_silence() {
    let (url, zero, one) = two_groups("lake-pin-no-right");
    let dataset = written_by(&one, 1, "pinnoright");
    zero.places_through_record(
        Arc::new(|| -> Result<postgres::Client, String> { Err("not used".to_string()) }),
        Arc::new(|| None),
    );
    zero.names_through_record(Arc::new(|| {
        Err(meridian_changes::generation::Unread::NoRight(
            "the read of the record's generation: db error: ERROR: permission denied for \
             function ownership_generation_now [sqlstate 42501]"
                .to_string(),
        ))
    }));
    match zero.pin_owners() {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("[sqlstate 42501]")
                && words.contains("permission denied for function ownership_generation_now")
                && words.contains("nothing is pinned")
                && !words.contains(meridian_changes::seat::CONTROL_SILENT)
                && !words.contains("silen"),
            "{words}"
        ),
        other => panic!("refused naming the right: {other:?}"),
    }
    assert_eq!(named_rows(&url, &dataset), (1, vec![]), "nothing named");
}

/// Whether `ended` is a move refused as a failed precondition whose words
/// name `partition`, both groups and both tokens: never as fenced.
fn refused_by_name(
    ended: &Result<Ended, StoreError>,
    partition: &str,
    groups: (u32, u32),
    tokens: (Token, Token),
) -> bool {
    match ended {
        Err(StoreError::FailedPrecondition { field, words }) => {
            *field == "partition"
                && [
                    partition.to_string(),
                    format!("to writer group {}", groups.0),
                    format!("names writer group {} at", groups.1),
                    format!("under {}", tokens.0),
                    format!("at {}", tokens.1),
                ]
                .iter()
                .all(|said| words.contains(said.as_str()))
        }
        _ => false,
    }
}

/// PR CI 51017592445, item 3 (CTO 2026-12-22, change 2; M2 4.2: a move
/// ends served, by its target or, aborted, by its source): a range the
/// record places at group 0 while the lake's row names group 1, held
/// there at group 1's seat, above the record's token for it. A move of it
/// to group 0 finds the record naming that group already: no intent, no
/// switch, no new token. It is refused by name before anything is let go
/// -- the range, both groups, both tokens -- and never as fenced: the row
/// stays group 1's and open, the record is unchanged, group 1 writes on,
/// and the sweep changes nothing. Before, the source was let go and the
/// open under the record's token refused below the row's (`Fenced`):
/// nothing aborted, the sweep's open was under the same token, and the
/// range was written by nobody.
#[test]
fn a_move_to_the_group_the_record_names_already_is_refused_by_name_above_its_token_nothing_let_go()
{
    let (url, zero, one) = two_groups("lake-strand");
    let dataset = written_by(&one, 1, "strand");
    zero.pin_owners().unwrap();
    let record = record_of("lake_strand_record", &dataset, 2, (0, 0));
    let seat = seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    // Group 1 writes the range the record places at group 0: routed by
    // the lake's row, at its own seat's epoch.
    one.read_owners().unwrap();
    one.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .expect("group 1 writes it by the lake's row");
    let before = range_row(&url, &dataset);
    let named = now(&record, &dataset);
    let held = Token {
        generation: before.2 as u32,
        epoch: before.1 as u64,
    };
    assert!(
        (before.0, before.3.as_str()) == (1, "open")
            && (named.writer_group, named.database, named.moving_to) == (0, Some(0), None)
            && held > named.token,
        "group 1's row above the token the record names group 0 under: {before:?}, {named:?}"
    );
    let mover = mover(&zero, &record, seat);
    let ended = mover.run(&dataset, 0, &Asked::default());
    assert!(
        refused_by_name(&ended, &dataset, (0, 1), (named.token, held)),
        "refused by name, never as fenced: {ended:?}"
    );
    assert_eq!(
        range_row(&url, &dataset),
        before,
        "nothing let go by the move"
    );
    let (finished, swept) = (mover.finish_or_undo(), mover.sweep());
    assert!(
        finished.is_empty() && swept.is_empty(),
        "nothing for the sweep: {finished:?}, {swept:?}"
    );
    assert_eq!(
        (range_row(&url, &dataset), now(&record, &dataset)),
        (before, named),
        "the row and the record as they were"
    );
    zero.read_owners().unwrap();
    one.read_owners().unwrap();
    let by_zero = zero
        .record(&dataset, vec![trade(&dataset, "w2", "BTC-USD", 30)], 3_000)
        .map(|done| done.head);
    assert!(
        matches!(by_zero, Err(StoreError::NotOwned { group: 1, .. })),
        "group 0 is answered not the owner, naming group 1: {by_zero:?}"
    );
    one.record(&dataset, vec![trade(&dataset, "w3", "BTC-USD", 40)], 4_000)
        .expect("group 1 writes on");
    assert!(
        !meridian_changes::fenced_seen(),
        "no writer was told a newer writer holds the range"
    );
}

/// CTO 2026-12-22, change 2, between databases: the record names group 1
/// in database 1 for a range written by group 0 in database 0, and
/// database 1's row of it -- a pointer, let go -- is held above the
/// record's token (raised here by hand: a fence the record has since
/// lost). The move to group 1 is refused by name before the source lets
/// go, the target database's row read first; nothing is written in either
/// database, and group 0 writes on. Before, the target's row was written
/// over as a pointer at the source's token and opened under the record's,
/// below what it held.
#[test]
fn a_move_between_databases_to_the_group_the_record_names_already_is_refused_above_its_token() {
    let a = across("lake-named-across", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_named_across_record", &partition, 2, (1, 1));
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let named = now(&record, &partition);
    let source = range_row(&a.urls[0], &partition);
    let head = a.zeros[0]
        .range_tip(&partition)
        .unwrap()
        .expect("a row")
        .head;
    a.zeros[1]
        .point_moved_in(&a.zeros[0], &partition, head, 1, None)
        .unwrap();
    let held = Token {
        generation: named.token.generation,
        epoch: named.token.epoch + 5,
    };
    postgres::Client::connect(&a.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
            &[&partition, &(held.generation as i32), &(held.epoch as i64)],
        )
        .unwrap();
    let target = range_row(&a.urls[1], &partition);
    let ended = mover.run(&partition, 1, &Asked::default());
    assert!(
        refused_by_name(&ended, &partition, (1, 1), (named.token, held)),
        "refused by name, never as fenced: {ended:?}"
    );
    assert_eq!(
        (
            range_row(&a.urls[0], &partition),
            range_row(&a.urls[1], &partition),
            now(&record, &partition)
        ),
        (source, target, named),
        "neither database's row nor the record changed"
    );
    a.zero
        .record(
            &partition,
            vec![trade(&partition, "w1", "BTC-USD", 20)],
            2_000,
        )
        .expect("group 0 writes on in database 0");
}

/// The same with no row of the range in database 1, and the source's own
/// row above the record's token (raised here by hand; row 23 of rows PR
/// 1b's list): the move is refused by name before the source lets go. Before,
/// only the target's row was read, and there was none: the source was let
/// go and the range opened in database 1 under the record's token, below the
/// one its rows were written at.
#[test]
fn a_move_between_databases_to_the_group_the_record_names_already_is_refused_from_above_its_token()
{
    let a = across("lake-named-from", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_named_from_record", &partition, 2, (1, 1));
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let named = now(&record, &partition);
    let held = Token {
        generation: named.token.generation,
        epoch: named.token.epoch + 5,
    };
    postgres::Client::connect(&a.urls[0], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
            &[&partition, &(held.generation as i32), &(held.epoch as i64)],
        )
        .unwrap();
    let source = range_row(&a.urls[0], &partition);
    let ended = mover.run(&partition, 1, &Asked::default());
    assert_eq!(
        (range_row(&a.urls[0], &partition), now(&record, &partition)),
        (source, named.clone()),
        "nothing is let go, and the record is as it was: {ended:?}"
    );
    assert!(
        refused_by_name(&ended, &partition, (1, 0), (named.token, held)),
        "refused by name, never as fenced: {ended:?}"
    );
    assert!(
        a.zeros[1].range_tip(&partition).unwrap().is_none(),
        "no row is made in database 1"
    );
}
