use super::*;

fn change(sequence: u64, size: usize) -> Change {
    Change {
        partition: "P0".into(),
        sequence,
        epoch: 1,
        origin: "DEP-1".into(),
        committed_at_ns: sequence as i64,
        kind: "rows".into(),
        body: vec![7; size],
        digest: Vec::new(),
    }
}

#[test]
fn a_page_holds_at_most_its_bytes_and_always_one_change() {
    let mut page = Page::new(1000);
    assert!(
        page.take(change(1, 5000)),
        "the first change is taken whatever its size"
    );
    assert!(!page.take(change(2, 10)), "and nothing after it once full");
    let mut page = Page::new(1000);
    let mut taken = 0;
    for sequence in 1..100 {
        if !page.take(change(sequence, 90)) {
            break;
        }
        taken += 1;
    }
    let bytes: usize = page.changes.iter().map(|c| c.encoded_len() + 4).sum();
    assert!(
        bytes <= 1000 && taken > 1,
        "{taken} changes in {bytes} bytes"
    );
}

#[test]
fn a_page_is_512_kib_at_most() {
    assert_eq!(page_most(0), PAGE_MOST);
    assert_eq!(page_most(10 * 1024 * 1024), PAGE_MOST);
    assert_eq!(page_most(4096), 4096);
    assert_eq!(PAGE_MOST, 524_288);
}

#[test]
fn behind_the_lowest_kept_is_refused_naming_after_sequence() {
    assert!(check_kept(0, 1, 10).is_ok());
    assert!(check_kept(4, 5, 10).is_ok());
    let refused = check_kept(3, 5, 10).unwrap_err();
    assert_eq!(
        refused,
        ReadError::Behind {
            after_sequence: 3,
            lowest_kept: 5
        }
    );
    assert!(is_behind(&refused.to_string()));
    assert!(refused.to_string().contains("after_sequence 3"));
    // Nothing kept and the follower at the head: nothing to miss.
    assert!(check_kept(10, 0, 10).is_ok());
    // Nothing kept and the follower behind the head: everything it lacks is gone.
    assert!(check_kept(3, 0, 10).is_err());
    // Asked after the highest sequence there is: past the head, nothing
    // to refuse, and never an overflow.
    assert!(check_kept(u64::MAX, 5, 10).is_ok());
    assert!(check_kept(u64::MAX, 0, 10).is_ok());
}

/// The log in any page split builds the same state: a follower reading a
/// partition page by page, whatever the page size, applies every change once
/// and in order.
#[test]
fn a_follower_given_the_log_in_any_page_split_applies_every_change_in_order() {
    let log: Vec<Change> = (1..=200)
        .map(|s| change(s, (s as usize * 37) % 900))
        .collect();
    for most in [1usize, 64, 700, 4096, 100_000, PAGE_MOST] {
        for start in [0u64, 1, 57, 199, 200] {
            let read = |after: u64| -> Result<ReadChangesReply, ReadError> {
                let mut page = Page::new(most);
                for change in log.iter().filter(|c| c.sequence > after) {
                    if !page.take(change.clone()) {
                        break;
                    }
                }
                Ok(ReadChangesReply {
                    changes: page.changes,
                    head: 200,
                    lowest_kept: 1,
                    epoch: 1,
                    after_sequence: 0,
                })
            };
            let mut applied = Vec::new();
            let reached = catch_up(read, start, |c| applied.push(c.sequence)).unwrap();
            assert_eq!(reached, 200);
            assert_eq!(
                applied,
                ((start + 1)..=200).collect::<Vec<_>>(),
                "page {most} from {start}"
            );
        }
    }
}

#[test]
fn a_log_out_of_order_is_refused_never_inferred_over() {
    let read = |_after: u64| -> Result<ReadChangesReply, ReadError> {
        Ok(ReadChangesReply {
            changes: vec![change(3, 1), change(2, 1)],
            head: 3,
            lowest_kept: 1,
            epoch: 1,
            after_sequence: 0,
        })
    };
    assert!(catch_up(read, 0, |_| {}).is_err());
}

#[test]
fn a_fence_admits_its_own_epoch_and_refuses_a_newer_one() {
    let fence = Fence::new();
    assert_eq!(fence.epoch(), 0);
    assert_eq!(fence.adopt_once(3), 3);
    assert_eq!(fence.adopt_once(4), 3, "adopted once, not twice");
    assert_eq!(fence.compare(3), Ok(crate::Admitted::Held));
    let refused = fence.compare(4).unwrap_err();
    assert_eq!(refused, Fenced::epochs(3, 4));
    assert!(refused.to_string().starts_with(FENCED));
    fence.adopt(4);
    assert_eq!(fence.compare(4), Ok(crate::Admitted::Held));
}

/// PR CI 44283011761: a writer's own raise is its epoch while the raise
/// commits; a commit that fails leaves the epoch it had, and never undoes
/// an epoch adopted since.
#[test]
fn a_fence_holds_its_own_raise_while_it_commits_and_keeps_its_epoch_where_it_fails() {
    let fence = Fence::new();
    let here = || "1/00000001".to_string();
    fence.adopt(3);
    let held = fence.adopt_committing_on(at(4), here(), || Ok::<u64, ()>(fence.epoch()));
    assert_eq!(held, Ok(4), "the raise is the epoch while it commits");
    assert_eq!(fence.epoch(), 4);
    assert_eq!(fence.compare(4), Ok(crate::Admitted::Held));
    assert_eq!(
        fence.adopt_committing_on(at(5), here(), || Err::<(), ()>(())),
        Err(())
    );
    assert_eq!(fence.epoch(), 4, "a raise not committed is not the epoch");
    let _ = fence.adopt_committing_on(at(6), here(), || {
        fence.adopt(7);
        Err::<(), ()>(())
    });
    assert_eq!(fence.epoch(), 7, "an epoch adopted since is kept");
}

/// M2 4.6: the seat is taken again for another of its databases while this
/// one's raise under the take before it commits. The later take stands,
/// with nothing to present until it is raised here. Before, that raise put
/// the earlier take back, good here, and nothing raised the later one.
#[test]
fn a_raise_under_an_earlier_take_leaves_the_later_one_held() {
    let fence = Fence::new();
    let here = || "1/00000001".to_string();
    fence.adopt(3);
    let later = TookOver {
        token: Some(at(5)),
        ..TookOver::unnamed("a test's take")
    };
    fence.hold_taken(&later);
    fence
        .adopt_committing_on(at(4), here(), || Ok::<_, ()>(()))
        .unwrap();
    assert_eq!(fence.pair(), (at(5), None));
    assert_eq!(fence.awaiting(0).why, "a test's take");
}

/// A token at generation 0 and `epoch`.
fn at(epoch: u64) -> crate::token::Token {
    crate::token::Token {
        generation: 0,
        epoch,
    }
}

/// M2 3.1, 3.3 (review-b1-pr2 A-F1): a fence compares its token with the
/// head's generation first, then epoch: a later generation beats any epoch
/// of an earlier one, both ways.
#[test]
fn a_fence_compares_the_generation_before_the_epoch() {
    use crate::token::Token;
    let fence = Fence::new();
    let mine = Token {
        generation: 3,
        epoch: 41,
    };
    fence.adopt_once_on(mine, "1/00000001".into());
    let head = |generation, epoch| Token { generation, epoch };
    assert_eq!(fence.compare_token(head(3, 41)), Ok(crate::Admitted::Held));
    assert_eq!(
        fence.compare_token(head(2, 90)),
        Ok(crate::Admitted::Raises(Token {
            generation: 3,
            epoch: 41
        })),
        "an earlier generation's head is below, whatever its epoch: the whole token answered (R6)"
    );
    let refused = fence.compare_token(head(4, 1)).unwrap_err();
    assert_eq!((refused.mine, refused.head), (head(3, 41), head(4, 1)));
    let said = refused.to_string();
    assert!(
        said.contains("generation 3 epoch 41") && said.contains("generation 4 epoch 1"),
        "a refusal names both generations (R8; M2 3.4): {said}"
    );
    assert!(
        fence.compare_token(head(4, 1)).is_err(),
        "a later generation's head refuses, whatever its epoch"
    );
    assert!(fence.compare_token(head(3, 42)).is_err());
    assert_eq!(fence.token(), head(3, 41));
}

#[test]
fn topics_are_the_component_topics_approved() {
    assert_eq!(
        read_changes_topic("lake"),
        "platform.lake.internal.read-changes"
    );
    assert_eq!(
        changes_topic("book", "P0"),
        "platform.book.internal.changes.P0"
    );
    assert_eq!(
        every_changes_topic("reference"),
        "platform.reference.internal.changes.*"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn read_changes_is_served_on_its_component_topic() {
    struct Two;
    impl ChangeLog for Two {
        fn read_changes(
            &self,
            partition: &str,
            after: u64,
            most: usize,
        ) -> Result<ReadChangesReply, ReadError> {
            if partition != "P0" {
                return Err(ReadError::UnknownPartition(partition.into()));
            }
            check_kept(after, 1, 2)?;
            let mut page = Page::new(most);
            for s in (after + 1)..=2 {
                page.take(change(s, 10));
            }
            Ok(ReadChangesReply {
                changes: page.changes,
                head: 2,
                lowest_kept: 1,
                epoch: 1,
                after_sequence: 0,
            })
        }
    }
    let bus = Arc::new(Bus::single(
        "bor",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(&bus, "book", Arc::new(Two));
    let asked = ReadChangesRequest {
        partition: "P0".into(),
        after_sequence: 0,
        page_size: 0,
    };
    let (kind, body) = bus
        .call(
            "platform.book.internal.read-changes",
            "meridian.v1.ReadChangesRequest",
            asked.encode_to_vec(),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(kind, "meridian.v1.ReadChangesReply");
    let reply = ReadChangesReply::decode(body.as_slice()).unwrap();
    assert_eq!(reply.changes.len(), 2);
    assert_eq!(reply.head, 2);
    let unknown = ReadChangesRequest {
        partition: "P9".into(),
        ..asked
    };
    let refused = bus
        .call(
            "platform.book.internal.read-changes",
            "meridian.v1.ReadChangesRequest",
            unknown.encode_to_vec(),
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("no partition P9"), "{refused}");
}

/// A store's record whose head moves when told: a member behind its writer.
struct Behind(std::sync::Mutex<u64>);

impl ChangeLog for Behind {
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most: usize,
    ) -> Result<ReadChangesReply, ReadError> {
        if partition != "P0" {
            return Err(ReadError::UnknownPartition(partition.into()));
        }
        let head = *self.0.lock().unwrap();
        check_kept(after, 1, head)?;
        let mut page = Page::new(most);
        for s in (after.min(head) + 1)..=head {
            page.take(change(s, 10));
        }
        Ok(ReadChangesReply {
            changes: page.changes,
            head,
            lowest_kept: 1,
            epoch: 1,
            after_sequence: 0,
        })
    }
}

async fn read_after(bus: &Bus, sequence: u64) -> Result<(String, Vec<u8>), meridian_bus::BusError> {
    let stamp = meridian_bus::Stamp {
        read_after: Some(meridian_domain::v1::Watermark {
            partitions: vec![meridian_domain::v1::PartitionSequence {
                partition: "P0".into(),
                sequence,
                epoch: 0,
                generation: 0,
            }],
        }),
        ..Default::default()
    };
    bus.call_stamped(
        "platform.book.query.list-positions",
        "t",
        vec![],
        None,
        None,
        &stamp,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stores_reads_are_held_to_read_after_by_its_change_logs_heads() {
    let bus = Arc::new(Bus::single(
        "bor",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let log = Arc::new(Behind(std::sync::Mutex::new(4)));
    serve(&bus, "book", log.clone());
    bus.reads_after()
        .set_bound(std::time::Duration::from_millis(300));
    let answered = Arc::new(AtomicU64::new(0));
    let noting = Arc::clone(&answered);
    let reading = log.clone();
    bus.serve("platform.book.query.list-positions", move |_| {
        noting.store(*reading.0.lock().unwrap(), Ordering::SeqCst);
        Ok(("t".into(), Vec::new()))
    });
    // At its head: answered at once.
    read_after(&bus, 4).await.unwrap();
    assert_eq!(answered.load(Ordering::SeqCst), 4);
    // Behind, catching up within the bound: answered once caught up.
    let catching = log.clone();
    let caught = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        *catching.0.lock().unwrap() = 6;
    });
    read_after(&bus, 6).await.unwrap();
    caught.join().unwrap();
    assert_eq!(answered.load(Ordering::SeqCst), 6);
    // Behind past the bound: refused, never answered from behind.
    answered.store(0, Ordering::SeqCst);
    let refused = read_after(&bus, 9).await.unwrap_err();
    assert!(
        refused.to_string().contains("behind read_after"),
        "{refused}"
    );
    assert_eq!(answered.load(Ordering::SeqCst), 0);
    // What this process committed answers with no look at the record.
    publish(&bus, "book", 6, &[change(9, 10)]);
    read_after(&bus, 9).await.unwrap();
    assert_eq!(
        answered.load(Ordering::SeqCst),
        6,
        "answered by its own commit"
    );
}

/// Stage T's review, finding 3: a writer told to stop where no lease fences
/// its group commits nothing more -- at its own epoch, which its
/// replacement shares -- and is not told it was deposed, so it serves on.
#[test]
fn a_fence_stopped_admits_nothing_and_is_no_deposition() {
    let fence = Fence::new();
    fence.adopt(3);
    assert_eq!(fence.compare(3), Ok(crate::Admitted::Held));
    fence.stop();
    let refused = fence.compare(3).expect_err("stopped: nothing commits");
    assert!(refused.was_stopped());
    assert!(refused.to_string().contains(STOPPED), "{refused}");
    assert_eq!(fence.epoch(), 3, "its epoch as it was: nothing raised");
}

/// A pool's connections, counted: what [`pool`] is held to without a
/// database.
#[derive(Default)]
struct Counted(std::sync::Arc<std::sync::atomic::AtomicU32>);

impl r2d2::ManageConnection for Counted {
    type Connection = ();
    type Error = std::io::Error;
    fn connect(&self) -> Result<(), std::io::Error> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    fn is_valid(&self, _: &mut ()) -> Result<(), std::io::Error> {
        Ok(())
    }
    fn has_broken(&self, _: &mut ()) -> bool {
        false
    }
}

/// A database whose sessions take a while to open, counted.
#[derive(Default)]
struct Slow(std::sync::atomic::AtomicU32);

impl r2d2::ManageConnection for Slow {
    type Connection = ();
    type Error = std::io::Error;
    fn connect(&self) -> Result<(), std::io::Error> {
        std::thread::sleep(std::time::Duration::from_millis(40));
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    fn is_valid(&self, _: &mut ()) -> Result<(), std::io::Error> {
        Ok(())
    }
    fn has_broken(&self, _: &mut ()) -> bool {
        false
    }
}

/// A store's pool of eight keeps none open for nothing (2026-12-28; PO 67
/// of 2026-11-17 kept two): it holds none before one is asked for; three
/// askers at once, on a database slow to open, open three sessions and no
/// more (keeping two idle it opened two more at each checkout, whatever it
/// was already opening, and filled to its size); under load it still opens
/// its whole size, every one held at once, and no further; and once they
/// are given back it keeps them until they have idled out.
#[test]
fn a_pool_opens_one_session_an_asker_and_still_its_size_under_load() {
    let eight = pool::<Slow>(8).build_unchecked(Slow::default());
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(eight.state().connections, 0, "none before one is asked for");

    let askers = 3;
    let all_hold = std::sync::Arc::new(std::sync::Barrier::new(askers + 1));
    let asked: Vec<_> = (0..askers)
        .map(|_| {
            let (eight, all_hold) = (eight.clone(), std::sync::Arc::clone(&all_hold));
            std::thread::spawn(move || {
                let held = eight
                    .get_timeout(std::time::Duration::from_secs(10))
                    .expect("a session");
                all_hold.wait();
                // Held while the pool is read, and until it has opened
                // whatever it was going to.
                std::thread::sleep(std::time::Duration::from_millis(500));
                drop(held);
            })
        })
        .collect();
    all_hold.wait();
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(
        eight.state().connections,
        askers as u32,
        "a session for each asker, none beside them"
    );
    for asker in asked {
        asker.join().unwrap();
    }
    assert_eq!(eight.state().connections, askers as u32, "and kept");

    // Eight wanted at once: eight held at once, none refused.
    let held: Vec<_> = (0..8)
        .map(|_| {
            eight
                .get_timeout(std::time::Duration::from_secs(10))
                .expect("a connection under load")
        })
        .collect();
    assert_eq!(eight.state().connections, 8, "the pool grows to its size");
    assert!(
        eight
            .get_timeout(std::time::Duration::from_millis(100))
            .is_err(),
        "and no further"
    );
    drop(held);
    assert_eq!(eight.state().connections, 8);
    assert_eq!(eight.state().idle_connections, 8);

    // An empty size is one.
    let none = pool::<Counted>(0).build_unchecked(Counted::default());
    assert_eq!(none.max_size(), 1);
}

/// A database that refuses every session, and says why.
struct Refuses;

impl r2d2::ManageConnection for Refuses {
    type Connection = ();
    type Error = std::io::Error;
    fn connect(&self) -> Result<(), std::io::Error> {
        Err(std::io::Error::other("no pg_hba.conf entry for this host"))
    }
    fn is_valid(&self, _: &mut ()) -> Result<(), std::io::Error> {
        Ok(())
    }
    fn has_broken(&self, _: &mut ()) -> bool {
        false
    }
}

/// What a pool's sessions were given as they opened, counted.
#[derive(Debug, Default)]
struct Customized(std::sync::Arc<std::sync::atomic::AtomicU32>);

impl r2d2::CustomizeConnection<(), std::io::Error> for Customized {
    fn on_acquire(&self, _: &mut ()) -> Result<(), std::io::Error> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// A pool that keeps none idle is built whether its database answers or
/// not; [`built`] proves one session, as the build of a pool that kept some
/// did: its customizer run on it, and given back for the first ask; and
/// where none is made in the pool's time, refused by the last attempt's own
/// words, no sooner than that time.
#[test]
fn a_pool_built_proves_one_session_or_fails_by_the_databases_words() {
    let customized = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let answers = built(
        pool::<Counted>(8)
            .connection_customizer(Box::new(Customized(std::sync::Arc::clone(&customized)))),
        Counted::default(),
    )
    .unwrap();
    assert_eq!(answers.state().connections, 1, "the one it proved");
    assert_eq!(answers.state().idle_connections, 1, "given back");
    assert_eq!(
        customized.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "as the pool's customizer made it"
    );

    let within = std::time::Duration::from_millis(600);
    let asked = std::time::Instant::now();
    let refused = built(pool::<Refuses>(8).connection_timeout(within), Refuses)
        .err()
        .expect("no session made: no pool");
    assert!(asked.elapsed() >= within, "waited the pool's own time");
    assert!(asked.elapsed() < within * 5, "and little longer");
    assert!(
        refused.to_string().contains("no pg_hba.conf entry"),
        "{refused}"
    );
}

/// A store's sessions are not made over a database that does not answer:
/// its pool, keeping none idle, would be built all the same, so one session
/// is proved as the store connects, in the pool's own time, and its failure
/// said. Made without waiting, they are made whether it answers or not.
#[test]
fn sessions_are_not_made_over_a_database_that_refuses_and_are_without_waiting() {
    use crate::answering::{Answers, Sessions};
    // Nothing listens on port 1.
    let config: postgres::Config = "postgres://nobody@127.0.0.1:1/none?connect_timeout=1"
        .parse()
        .unwrap();
    let tls = || crate::tls::database_tls().unwrap();
    let within = std::time::Duration::from_millis(600);
    let quick = || pool(8).connection_timeout(within);
    let refused = Sessions::new(quick(), config.clone(), tls(), Answers::of("database 7"))
        .err()
        .expect("no session made: no store");
    assert!(
        refused.to_string().contains("error connecting to server"),
        "{refused}"
    );
    assert!(
        Sessions::without_waiting(quick(), config, tls(), Answers::of("database 7")).is_ok(),
        "made whether it answers or not"
    );
}

/// Review A1 F4: a COMMIT's error is a refusal only where its SQLSTATE says
/// nothing committed (M3 5.2): a serialization failure, a deadlock, a
/// transaction integrity violation, a constraint. Anything else, 40003
/// (statement completion unknown) among them, is not known: a refusal
/// there would have the act re-sent under a new key, and a change that
/// landed doubled.
#[test]
fn a_commit_is_refused_only_where_its_sqlstate_says_nothing_committed() {
    use tokio_postgres::error::SqlState;
    for refused in ["40001", "40P01", "40002", "23505", "23503", "23514"] {
        assert!(
            transaction::not_committed(Some(&SqlState::from_code(refused))),
            "{refused} is a refusal"
        );
    }
    for not_known in ["40003", "40000", "57P01", "08006", "XX000"] {
        assert!(
            !transaction::not_committed(Some(&SqlState::from_code(not_known))),
            "{not_known} is not known"
        );
    }
    assert!(!transaction::not_committed(None), "no SQLSTATE: not known");
}

/// M2 3.3: the head compare. Lower than the head is refused and said to
/// the process; equal passes; higher passes, the caller raising the head to
/// the writer's epoch. A writer with no epoch, or told to stop, passes
/// nothing.
#[test]
fn a_fence_compares_lower_equal_and_higher() {
    use crate::Admitted;
    let epoch_raised = |admitted| match admitted {
        Admitted::Raises(to) => Some(to.epoch),
        Admitted::Held => None,
    };
    let fence = Fence::new();
    assert!(fence.compare(3).is_err(), "no epoch adopted");
    fence.adopt(5);
    assert_eq!(fence.compare(5), Ok(Admitted::Held));
    assert_eq!(fence.compare(4).map(epoch_raised), Ok(Some(5)));
    assert_eq!(fence.compare(0).map(epoch_raised), Ok(Some(5)));
    assert_eq!(fence.compare(6), Err(Fenced::epochs(5, 6)));
    fence.stop();
    assert!(fence.compare(4).is_err(), "told to stop");
}

/// M2 4.1, the new owner's side, per item (DL 2026-12-19): a take whose
/// raise did not commit in one database leaves that database's items
/// unserved, each refused naming the item and the database, and the rest
/// served; once the database answers its items are served, and a new take
/// that commits serves everything it raised.
#[test]
fn an_item_whose_database_did_not_answer_is_refused_by_name_until_it_does() {
    use crate::assignment::{Assigned, ItemToken};
    use crate::databases::{not_raised, Unraised};
    let item = |name: &str, database: u32| ItemToken {
        item: name.to_string(),
        assigned: Assigned {
            writer_group: 0,
            database: Some(database),
            moving_to: None,
            token: crate::token::Token {
                generation: 1,
                epoch: 45,
            },
            closed_sequence: None,
            item_epoch: None,
        },
    };
    let seat = crate::token::Token {
        generation: 1,
        epoch: 45,
    };
    let by = TookOver {
        token: Some(seat),
        items: vec![item("P0", 0), item("P1", 1), item("P2", 1)],
        ..TookOver::unnamed(LEASE_LAPSED)
    };
    let unraised = Unraised::default();
    let silent = std::collections::BTreeMap::from([(1, not_raised("book", 1, "timeout"))]);
    let fence = Fence::new();
    fence.adopt_raised(&by, seat, "1/00000001".into());
    fence.hold_unserved(unraised.keep(&by, silent));
    assert_eq!(fence.serves("P0"), Ok(()));
    let refused = fence.serves("P1").expect_err("its database did not answer");
    assert!(
        refused.contains("P1") && refused.contains("book database 1") && is_not_served(&refused),
        "{refused}"
    );
    assert_eq!(unraised.take().map(|(_, silent)| silent), Some(vec![1]));
    fence.hold_one("P2", "behind its close".into());
    let answered = unraised.answered(&by, 1);
    assert_eq!(answered.keys().collect::<Vec<_>>(), vec!["P1", "P2"]);
    assert!(unraised.take().is_none(), "nothing left to raise");
    fence.serve_held_for(&answered);
    assert_eq!(fence.serves("P1"), Ok(()));
    assert_eq!(
        fence.serves("P2"),
        Err("behind its close".into()),
        "held for another reason: held still"
    );
    fence.adopt_raised(&by, seat, "1/00000001".into());
    assert_eq!(
        fence.serves("P2"),
        Ok(()),
        "a take that commits serves what it raised"
    );
}

/// M2 4.1 step 2: what the record said of an item at a raise is forgotten by
/// itself, never with what a move or a silent database holds; a hold made
/// over it for another reason is that reason's.
#[test]
fn an_item_held_as_the_record_had_it_is_told_from_the_others() {
    let fence = Fence::new();
    fence.hold_unserved([("P1".to_string(), "silent".to_string())].into());
    fence.hold_one("P2", "moving".into());
    fence.hold_as_recorded("P3", "elsewhere".into(), true);
    fence.hold_as_recorded("P4", "short".into(), true);
    fence.hold_one("P4", "moving".into());
    assert_eq!(fence.held_as_recorded(), ["P3"]);
    for item in ["P1", "P2", "P4"] {
        assert!(!fence.is_held_as_recorded(item), "{item}");
        fence.record_answered(item, Ok(()));
        assert!(!fence.is_record_answered(item), "{item}");
    }
    fence.record_answered("P3", Ok(()));
    assert!(fence.is_record_answered("P3") && fence.serves("P3").is_err());
    fence.record_answered("P3", Err("no answer".into()));
    assert!(!fence.is_record_answered("P3"), "until it answers again");
    assert_eq!(fence.serves("P3"), Err("no answer".into()));
    fence.forget_recorded();
    assert_eq!(fence.serves("P3"), Ok(()));
    for item in ["P1", "P2", "P4"] {
        assert!(fence.serves(item).is_err(), "{item}");
    }
}

/// An item held for a reason read is told from one held because something
/// did not answer, or for a move's moment, by its hold and never by its
/// words.
#[test]
fn an_item_held_for_a_reason_read_is_told_from_one_not_answered_for() {
    let fence = Fence::new();
    fence.hold_unserved([("P1".to_string(), "why".to_string())].into());
    fence.hold_one("P2", "why".into());
    fence.hold_stated("P3", "why".into());
    fence.hold_as_recorded("P4", "why".into(), true);
    fence.hold_as_recorded("P5", "why".into(), false);
    let stated = |item| fence.is_stated(item, "why");
    assert_eq!(
        ["P1", "P2", "P3", "P4", "P5"].map(stated),
        [false, false, true, true, false]
    );
    assert!(!fence.is_stated("P3", "another why"));
    fence.ask_again("P3", "no answer".into());
    assert!(stated("P3"), "not the record's to say");
    fence.ask_again("P4", "no answer".into());
    assert_eq!(fence.serves("P4"), Err("no answer".into()));
    assert!(!fence.is_stated("P4", "no answer") && fence.is_held_as_recorded("P4"));
    fence.record_answered("P4", Err("elsewhere".into()));
    assert!(fence.is_stated("P4", "elsewhere"));
}

/// What a mover found of an item it owes is a reason read only where it is
/// a mismatch: an open not made yet is waited for, never passed over.
#[test]
fn an_item_whose_open_is_owed_is_told_from_one_held_as_a_mismatch() {
    let fence = Fence::new();
    fence.hold_owed("P1", "why".into(), true);
    fence.hold_owed("P2", "why".into(), false);
    assert_eq!(
        ["P1", "P2"].map(|item| fence.is_stated(item, "why")),
        [true, false]
    );
}

/// M2 3.3, 4.6: a writer's token and the identity it was made good on are
/// set together, by the transaction that raises or adopts. A take answered
/// and not raised here has none; a raise whose commit fails leaves the pair
/// before it; and what an older take answers never brings the token down.
#[test]
fn a_token_is_held_with_the_identity_it_was_made_good_on() {
    let at = |epoch| token::Token {
        generation: 1,
        epoch,
    };
    let take = |epoch| TookOver {
        token: Some(at(epoch)),
        ..TookOver::unnamed("a test's take")
    };
    let on = |identity: &str| Some(identity.to_string());
    let fence = Fence::new();
    fence.adopt_raised(&take(41), at(41), "1/00000001".into());
    assert_eq!(fence.pair(), (at(41), on("1/00000001")));
    // Raised here already, or passed by a later take: held as it is.
    fence.hold_taken(&take(41));
    fence.hold_taken(&take(40));
    assert_eq!(fence.pair(), (at(41), on("1/00000001")));
    // A later take, not raised here: nothing to present.
    fence.hold_taken(&take(50));
    assert_eq!(fence.presented("P0"), (at(50), None));
    let failed: Result<(), &str> =
        fence.adopt_committing_on(at(50), "1/00000001".into(), || Err("the commit failed"));
    assert!(failed.is_err());
    assert_eq!(fence.pair(), (at(50), None));
    // What the look raises then: the take, with an item learnt since at its
    // own token and database.
    fence.learn("P7", at(55), Some(1));
    let awaiting = fence.awaiting(1);
    assert_eq!(awaiting.token, Some(at(50)));
    assert_eq!(awaiting.why, "a test's take");
    assert_eq!(awaiting.above_the_seat("P7"), Some(at(55)));
    assert!(awaiting.lives_elsewhere("P7", 0));
    fence
        .adopt_committing_on(at(50), "1/00000001".into(), || Ok::<_, &str>(()))
        .unwrap();
    assert_eq!(fence.presented("P0"), (at(50), on("1/00000001")));
    assert_eq!(fence.presented("P7"), (at(55), on("1/00000001")));
    // The answer to an earlier take's raise, read late.
    fence.adopt_raised(&take(41), at(41), "1/00000001".into());
    assert_eq!(fence.token(), at(50));
}

/// M2 4.6: while the seat is asked for again nothing is presented, and what
/// was held stays for the next look to compare, which asks again where the
/// record did not answer; a take held, a raise and a look finding the pair
/// good each end it.
#[test]
fn a_seat_asked_for_again_presents_nothing_and_keeps_its_pair() {
    let at = |epoch| token::Token {
        generation: 1,
        epoch,
    };
    let take = |epoch| TookOver {
        token: Some(at(epoch)),
        ..TookOver::unnamed("a test's take")
    };
    let held = (at(41), Some("1/00000001".to_string()));
    let fence = Fence::new();
    fence.adopt_raised(&take(41), at(41), "1/00000001".into());
    fence.retaking();
    assert_eq!(fence.presented("P0"), (at(41), None));
    assert_eq!(fence.presented_seat(), (at(41), None));
    assert_eq!(fence.pair(), held);
    fence.still_good();
    assert_eq!(fence.presented_seat(), held);
    fence.retaking();
    fence.hold_taken(&take(50));
    assert_eq!(fence.presented_seat(), (at(50), None));
    fence.adopt_raised(&take(50), at(50), "2/00000001".into());
    assert_eq!(
        fence.presented_seat(),
        (at(50), Some("2/00000001".to_string()))
    );
}

/// A database whose sessions are numbered as they open; its first is broken
/// by the time it is given back, as one whose statement failed is.
#[derive(Default)]
struct Breaks(std::sync::atomic::AtomicU32);

impl r2d2::ManageConnection for Breaks {
    type Connection = u32;
    type Error = std::io::Error;
    fn connect(&self) -> Result<u32, std::io::Error> {
        Ok(self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }
    fn is_valid(&self, _: &mut u32) -> Result<(), std::io::Error> {
        Ok(())
    }
    fn has_broken(&self, session: &mut u32) -> bool {
        *session == 0
    }
}

/// A waiter on a pool whose every session is held is served once one is
/// given back, broken or not. Given back broken it is dropped, and a pool
/// that keeps none idle opens nothing in its place and wakes nobody (r2d2
/// 0.8.10 `put_back`): asked once, the waiter slept out its whole wait
/// beside a database that answers. Asked again in slices
/// ([`answering::from_pool`]) it holds the next session within a second. A
/// pool merely full serves its waiter the session that comes back and opens
/// no other; and one nobody gives back to ends at its own time, or its
/// caller's where that is shorter, by the words of the pool's own `get`.
#[test]
fn a_waiter_on_a_full_pool_is_served_though_its_session_comes_back_broken() {
    use std::time::{Duration, Instant};
    let second = Duration::from_secs(1);

    let one = pool::<Breaks>(1).build_unchecked(Breaks::default());
    let held = answering::from_pool(&one).unwrap();
    assert_eq!(*held, 0);
    let waiter = {
        let one = one.clone();
        std::thread::spawn(move || {
            answering::from_pool_within(&one, Duration::from_secs(5)).map(|session| *session)
        })
    };
    std::thread::sleep(Duration::from_millis(250));
    let given_back = Instant::now();
    drop(held);
    let served = waiter.join().unwrap();
    let after = given_back.elapsed();
    assert_eq!(served.ok(), Some(1), "the next session, after {after:?}");
    assert!(after < second, "served within a second: {after:?}");

    let counted = Counted::default();
    let opened = std::sync::Arc::clone(&counted.0);
    let full = pool::<Counted>(2).build_unchecked(counted);
    let held = answering::from_pool(&full).unwrap();
    let _other = answering::from_pool(&full).unwrap();
    let waiter = {
        let full = full.clone();
        std::thread::spawn(move || answering::from_pool(&full).map(drop))
    };
    std::thread::sleep(Duration::from_millis(250));
    let given_back = Instant::now();
    drop(held);
    waiter.join().unwrap().expect("the session given back");
    assert!(given_back.elapsed() < second, "as it comes back");
    let opened = opened.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(opened, 2, "and no other opened");

    let own = Duration::from_millis(450);
    let silent = pool::<Counted>(1)
        .connection_timeout(own)
        .build_unchecked(Counted::default());
    let _held = answering::from_pool(&silent).unwrap();
    let words = silent.get().expect_err("held").to_string();
    let asked = Instant::now();
    let refused = answering::from_pool(&silent).expect_err("held");
    assert!(asked.elapsed() >= own, "waited the pool's own time");
    assert!(asked.elapsed() < own * 4, "and little longer");
    assert_eq!(refused.to_string(), words);
    assert_eq!(words, "timed out waiting for connection");

    let shorter = Duration::from_millis(120);
    let asked = Instant::now();
    let end = meridian_clock::Deadline::after(shorter);
    let refused = answering::until(end, || answering::from_pool(&silent).map(drop));
    assert!(asked.elapsed() >= shorter, "its caller's time, whole");
    assert!(asked.elapsed() < own, "its caller's shorter time");
    assert_eq!(refused.expect_err("held").to_string(), words);
}

/// A database that refuses every session, in its own words, each refusal
/// numbered.
#[derive(Default)]
struct Down(std::sync::Arc<std::sync::atomic::AtomicU32>);

impl r2d2::ManageConnection for Down {
    type Connection = ();
    type Error = std::io::Error;
    fn connect(&self) -> Result<(), std::io::Error> {
        let refused = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(std::io::Error::other(format!("refusal {refused}")))
    }
    fn is_valid(&self, _: &mut ()) -> Result<(), std::io::Error> {
        Ok(())
    }
    fn has_broken(&self, _: &mut ()) -> bool {
        false
    }
}

/// While its database stays down, a pool asked in slices refuses at its own
/// time and no earlier, by the last attempt's own words. Each slice that
/// times out takes the pool's last error with it, and the pool tries a
/// database that refuses less and less often, so the last slices have none:
/// the words are kept by whoever asks.
#[test]
fn a_pool_asked_again_refuses_at_its_own_time_by_the_last_attempts_words() {
    let own = std::time::Duration::from_millis(1500);
    let refuses = Down::default();
    let refusals = std::sync::Arc::clone(&refuses.0);
    // Of one session, so one attempt at a time: the last is the one counted.
    let down = pool::<Down>(1)
        .connection_timeout(own)
        .build_unchecked(refuses);
    let asked = std::time::Instant::now();
    let refused = answering::from_pool(&down).expect_err("it is down");
    assert!(asked.elapsed() >= own, "waited the pool's own time");
    assert!(asked.elapsed() < own * 3, "and little longer");
    let last = refusals.load(std::sync::atomic::Ordering::SeqCst) - 1;
    assert!(last > 0, "attempted again");
    assert_eq!(
        refused.to_string(),
        format!("timed out waiting for connection: refusal {last}")
    );
}

/// A database whose session's check blocks on a runtime of its own, as the
/// blocking client's does (`postgres::Client`), counted.
struct Blocks(std::sync::Arc<std::sync::atomic::AtomicU32>);

impl r2d2::ManageConnection for Blocks {
    type Connection = ();
    type Error = std::io::Error;
    fn connect(&self) -> Result<(), std::io::Error> {
        Ok(())
    }
    fn is_valid(&self, _: &mut ()) -> Result<(), std::io::Error> {
        let own = tokio::runtime::Builder::new_current_thread();
        { own }.build()?.block_on(async {});
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    fn has_broken(&self, _: &mut ()) -> bool {
        false
    }
}

/// A store connects wherever it did: on a thread that drives a runtime too.
/// The build of a pool that kept some idle only waited there while the
/// pool's own thread opened one. The session [`built`] proves is checked as
/// it is taken, and that check blocks on a runtime, which no thread already
/// driving one may: so it is proved on a thread of its own.
#[test]
fn a_pool_is_built_on_a_thread_that_drives_a_runtime() {
    let checks = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let checked = Blocks(std::sync::Arc::clone(&checks));
    let driving = tokio::runtime::Builder::new_multi_thread();
    let proved = { driving }
        .build()
        .unwrap()
        .block_on(async { built(pool::<Blocks>(2), checked).map(|pool| pool.state()) });
    assert_eq!(proved.expect("it answers").connections, 1);
    let checks = checks.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(checks, 1, "the one session, checked as it was taken");
}
