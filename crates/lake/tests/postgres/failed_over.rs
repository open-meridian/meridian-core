//! What a writer's hot layer holds after a failover of its database that
//! lost the last commits (contract v30, stage C): nothing of them, whichever
//! call met the new timeline.

use super::*;
use meridian_changes::held::{Bound, Seat, Shown};
use meridian_changes::scratch::kept::{Kept, ANOTHER};
use meridian_changes::timeline::Timeline;
use meridian_lake::hot::{Bounds, HotStore};

/// `kept` failed over to: `writer` holds a token made good on another
/// database, and its next connection looks.
pub(crate) fn failed_over(kept: Kept, writer: &PostgresStore) {
    kept.failed_over("lake_change_head");
    writer.known_by(ANOTHER);
    writer.timeline_watch().unsettled();
}

/// A writer behind its hot layer over a lake of its own, and the latest of
/// one subject of a dataset, loaded.
struct Member {
    store: Arc<PostgresStore>,
    hot: Arc<HotStore>,
    dataset: String,
    subject: String,
    url: Scratch,
}

impl Member {
    fn new(tag: &str) -> Self {
        let (url, store) = isolated(tag);
        store.adopt().unwrap();
        store.follow_timeline().unwrap();
        let store = Arc::new(store);
        let member = Self {
            hot: HotStore::new(store.clone() as Arc<dyn Store>, Bounds::DEFAULT),
            store,
            dataset: unique("coinbase-1:daily"),
            subject: unique("LCL-BTC"),
            url,
        };
        member.record("kept", 1);
        member
    }

    fn record(&self, key: &str, day: i64) {
        let date = format!("2026-10-{day:02}");
        let row = close(&self.dataset, key, &self.subject, &date, day);
        self.hot.record(&self.dataset, vec![row], day * 10).unwrap();
    }

    fn query(&self) -> Query {
        Query {
            datasets: vec![self.dataset.clone()],
            subjects: vec![self.subject.clone()],
            data_type: DataType::Price,
            kinds: Vec::new(),
            interval_ns: 0,
            when: When::Latest { at_ns: 0 },
            as_of_ns: 0,
            published_as_of_ns: 0,
            latest_only: true,
        }
    }

    fn latest(&self, store: &dyn Store) -> Vec<(String, u64)> {
        let rows = store.read(&self.query()).unwrap();
        rows.iter()
            .map(|row| (row.meta().row_key.clone(), row.meta().sequence))
            .collect()
    }

    /// The latest, asked, loaded, and asked again: from memory.
    fn loaded(&self) -> Vec<(String, u64)> {
        self.latest(&*self.hot);
        self.hot.load_wanted();
        assert!(self.hot.held().0 .0 > 0, "held");
        self.latest(&*self.hot)
    }

    /// Memory held to a bound whose own read of the head is a look at the
    /// database's timeline.
    fn held_by_a_look(&self) {
        let looking = self.store.clone();
        self.hot.held_to(Arc::new(Seat::one(Bound::new(
            Arc::new(SystemClock),
            std::time::Duration::from_secs(60),
            || meridian_changes::token::Token {
                generation: 1,
                epoch: 1,
            },
            move |_| {
                looking.head_epoch().map_err(|failed| failed.to_string())?;
                Ok(Shown::Held)
            },
        ))));
    }

    /// Where a read of the latest is marked.
    fn mark(&self) -> Option<u64> {
        let (heads, unread) = self.hot.heads_apart(std::slice::from_ref(&self.dataset));
        assert!(unread.is_empty(), "{unread:?}");
        heads.get(&self.dataset).copied()
    }
}

/// A failover that lost commits, met by a call that is not the timer's
/// look: that call raised the epoch, and the timer finds nothing moved.
/// Before, memory kept the lost rows, and a price recorded after under a
/// number memory had already was acknowledged and never answered.
#[test]
fn no_row_a_failover_lost_is_answered_and_every_one_recorded_since_is() {
    let member = Member::new("lake-failed-over");
    let kept = Kept::of(&member.url);
    member.record("lost-1", 2);
    member.record("lost-2", 3);
    assert_eq!(member.loaded(), [("lost-2".into(), 3)]);
    failed_over(kept, &member.store);
    let before = member.store.epoch();
    member.hot.head_epoch().unwrap();
    assert_eq!(member.store.epoch(), before + 1, "raised by that call");
    assert_eq!(member.hot.follow_timeline().unwrap(), Timeline::Same);

    member.record("since", 4);
    let stored = member.latest(&*member.store);
    assert_eq!(stored, [("since".into(), 2)]);
    assert_eq!(member.mark(), Some(2), "marked where the record stands");
    assert_eq!(member.latest(&*member.hot), stored);
    assert_eq!(member.loaded(), stored, "and once loaded again");
}

/// A commit the timeline was raised beside: it may be one the record lost,
/// so memory does not hold it.
#[test]
fn a_commit_answered_after_a_raise_is_read_from_the_record() {
    let member = Member::new("lake-raised-beside");
    member.loaded();
    let mut admin = postgres::Client::connect(&member.url, postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE lake_row IN SHARE MODE")
        .unwrap();
    std::thread::scope(|scope| {
        let written = scope.spawn(|| member.record("beside", 2));
        let mut look = postgres::Client::connect(&member.url, postgres::NoTls).unwrap();
        let waiting = "SELECT count(*) FROM pg_locks
                        WHERE NOT granted AND relation = 'lake_row'::regclass";
        while look.query_one(waiting, &[]).unwrap().get::<_, i64>(0) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        meridian_changes::timeline::count_raised();
        // Loaded again under the new count, before the commit is answered.
        assert_eq!(member.loaded(), [("kept".into(), 1)]);
        admin.batch_execute("COMMIT").unwrap();
        written.join().unwrap();
    });
    assert_eq!(member.hot.held().0 .0, 0, "one a raise came beside");
    assert_eq!(member.loaded(), member.latest(&*member.store));
}

/// The last check before an answer from memory: the read of the seat's head
/// that confirms the bound can be what meets the new timeline.
#[test]
fn rows_taken_from_memory_before_a_raise_are_not_answered_after_it() {
    let member = Member::new("lake-raised-at-the-look");
    let kept = Kept::of(&member.url);
    member.record("lost", 2);
    assert_eq!(member.loaded(), [("lost".into(), 2)]);
    failed_over(kept, &member.store);
    member.held_by_a_look();
    let read = member.latest(&*member.hot);
    assert_eq!(read, [("kept".into(), 1)], "the record's");
}

/// A list's mark is memory's, and its own look at the head meets the new
/// timeline: its rows are the record's, and what the record has next is at
/// the mark. Refused, and marked where the record stands once asked again.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_marked_before_its_look_meets_a_failover_is_asked_again() {
    use meridian_domain::v1::{ListPricesReply, ListPricesRequest, SubjectRef};
    use prost::Message;
    let (member, bus, lake) = tokio::task::block_in_place(|| {
        let member = Member::new("lake-marked-before-the-look");
        let price = ["meridian.v1.Price"];
        let (bus, lake) = bounded::serve(member.hot.clone(), &member.dataset, &price, None);
        (member, bus, lake)
    });
    let list = async || {
        let asked = ListPricesRequest {
            subjects: vec![SubjectRef {
                entity_id: member.subject.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let stamp = meridian_bus::Stamp {
            account_scope: Some(vec![]),
            ..Default::default()
        };
        let (topic, kind) = (
            meridian_lake::service::LIST_PRICES,
            "meridian.v1.ListPricesRequest",
        );
        let asked = asked.encode_to_vec();
        let answered = bus.call_stamped(topic, kind, asked, None, None, &stamp);
        let (_, reply) = answered.await.map_err(|refused| refused.to_string())?;
        let reply = ListPricesReply::decode(&reply[..]).unwrap();
        let marks = reply.watermark.unwrap().partitions;
        let marks: Vec<_> = marks.into_iter().map(|at| at.sequence).collect();
        let rows = reply.prices.into_iter().map(|row| row.meta.unwrap());
        let rows: Vec<_> = rows.map(|row| row.row_key).collect();
        Ok::<_, String>((rows, marks))
    };
    tokio::task::block_in_place(|| {
        let kept = Kept::of(&member.url);
        member.record("lost", 2);
        assert_eq!(member.loaded(), [("lost".into(), 2)]);
        failed_over(kept, &member.store);
        member.held_by_a_look();
    });
    let refused = list().await.expect_err("marked at 2, the record at 1");
    assert!(refused.contains("ask again"), "{refused}");
    assert_eq!(list().await.unwrap(), (vec!["kept".to_string()], vec![1]));
    tokio::task::block_in_place(|| drop((lake, bus, member)));
}

/// The readers are told of what `control` commits after a failover that
/// lost its end, though it comes under numbers told before: a reader's hot
/// layer drops what an assessment changed. Before, nothing was told of it
/// until as many more changes were made as were lost, and the reader went
/// on answering the row with the state it had.
#[tokio::test(flavor = "multi_thread")]
async fn an_assessment_after_a_failover_that_lost_control_reaches_the_readers() {
    use meridian_changes::{ReadChangesReply, ReadChangesRequest, CONTROL};
    use meridian_domain::v1::{
        QualityAssessment, QualityReason, QualityState, RecordQualityAssessmentsReply,
        RecordQualityAssessmentsRequest,
    };
    const LOST: usize = 5;
    let (member, bus, lake) = tokio::task::block_in_place(|| {
        let member = Member::new("lake-control-failed-over");
        for n in 0..LOST {
            member.record(&format!("lost-{n}"), 2);
        }
        member.record("watched", 3);
        let price = ["meridian.v1.Price"];
        let (bus, lake) = bounded::serve(member.store.clone(), &member.dataset, &price, None);
        (member, bus, lake)
    });
    let mut tail = bus.subscribe_every("platform.lake.internal.changes.*");
    // A follower asking is the interest that has the tail published.
    let _: ReadChangesReply = bounded::ask(
        &bus,
        "platform.lake.internal.read-changes",
        "meridian.v1.ReadChangesRequest",
        ReadChangesRequest {
            partition: CONTROL.into(),
            after_sequence: 0,
            page_size: 0,
        },
    )
    .await;
    let assessed = |key: String| {
        let assessment = QualityAssessment {
            dataset: member.dataset.clone(),
            row_key: key,
            version: 1,
            state: QualityState::Invalid as i32,
            reasons: vec![QualityReason::PriceOutlier as i32],
            assessed_by_instance_id: bounded::READER.into(),
            ..Default::default()
        };
        let bus = &bus;
        async move {
            let reply: RecordQualityAssessmentsReply = bounded::ask(
                bus,
                meridian_lake::service::RECORD_QUALITY_ASSESSMENTS,
                "meridian.v1.RecordQualityAssessmentsRequest",
                RecordQualityAssessmentsRequest {
                    assessments: vec![assessment],
                },
            )
            .await;
            assert_eq!(reply.recorded, 1);
        }
    };
    let mut told = async || {
        let wait = std::time::Duration::from_secs(2);
        let heard = tokio::time::timeout(wait, tail.recv()).await.ok()??;
        let (kind, payload) = (&heard.envelope.payload_type, &heard.envelope.payload);
        Some(meridian_changes::read_tail(kind, payload).unwrap())
    };
    let kept = tokio::task::block_in_place(|| Kept::of(&member.url));
    let mut published = 0;
    for n in 0..LOST {
        assessed(format!("lost-{n}")).await;
        published = told().await.expect("told as committed").head;
    }

    // Failed over, the epoch raised, and a reader reconciled with it.
    let (reader, at) = tokio::task::block_in_place(|| {
        failed_over(kept, &member.store);
        member.store.head_epoch().unwrap();
        let reader = Arc::new(PostgresStore::connect(&member.url, 2).unwrap());
        let reader = HotStore::new(reader as Arc<dyn Store>, Bounds::DEFAULT);
        member.latest(&*reader);
        reader.load_wanted();
        assert!(reader.held().0 .0 > 0, "held");
        let control = member.store.read_changes(CONTROL, i64::MAX as u64, 1);
        (reader, control.unwrap().head)
    });
    assert!(at < published, "{at} of {published}: control lost its end");
    assessed("watched".into()).await;
    let page = told().await.expect("told of the assessment");
    let last = page.changes.last().unwrap();
    assert_eq!((&*last.partition, page.head), (CONTROL, at + 1));
    tokio::task::block_in_place(|| {
        // What a reader does with it: a page after a gap is read first.
        let missed = member
            .store
            .read_changes(CONTROL, at, meridian_changes::PAGE_MOST);
        reader.follow(CONTROL, &missed.unwrap().changes);
        let states = |store: &dyn Store| -> Vec<(String, i32)> {
            let rows = store.read(&member.query()).unwrap();
            rows.iter()
                .map(|row| (row.meta().row_key.clone(), row.meta().quality))
                .collect()
        };
        let read = states(&*reader);
        assert!(read.contains(&("watched".into(), QualityState::Invalid as i32)));
        assert_eq!(read, states(&*member.store));
        drop((lake, bus, reader, member));
    });
}

/// A source switch a failover lost is recorded again by the next default
/// read that passes the source over. Held as recorded still, it was listed
/// by no one, and the switch back stood with no switch before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_switch_a_failover_lost_is_recorded_again() {
    use meridian_domain::v1::{
        DatasetEntitlement, DatasetRef, EntitlementsChangedEvent, ListPricesReply,
        ListPricesRequest, QualityState, SourceChoice, SourcePriority, SourceSwitchReason,
        SubjectRef,
    };
    let (member, second, bus, lake) = tokio::task::block_in_place(|| {
        let member = Member::new("lake-switch-failed-over");
        let second = unique("kraken-1:daily");
        let priority = SourcePriority {
            data_type: "meridian.v1.Price".into(),
            kind: 1,
            datasets: vec![member.dataset.clone(), second.clone()],
            updated_at_ns: 10,
            ..Default::default()
        };
        member.store.set_priority(&priority, 0).unwrap().unwrap();
        let now = SystemClock.now_ns();
        for (dataset, quality) in [
            (&member.dataset, QualityState::Invalid),
            (&second, QualityState::Valid),
        ] {
            let mut row = close(dataset, "latest", &member.subject, "", 1);
            let meta = row.meta_mut();
            (meta.valid_from_ns, meta.valid_until_ns) = (now, 0);
            meta.quality = quality as i32;
            member.hot.record(dataset, vec![row], now).unwrap();
        }
        let price = ["meridian.v1.Price"];
        let (bus, lake) = bounded::serve(member.hot.clone(), &member.dataset, &price, None);
        let both = [&member.dataset, &second];
        lake.configured(&EntitlementsChangedEvent {
            datasets: Vec::from(both.map(|dataset| DatasetRef {
                dataset: dataset.clone(),
                instance_id: dataset.split(':').next().unwrap().into(),
                declaration: Some(meridian_pb::v1::DatasetDeclaration {
                    data_types: price.map(String::from).into(),
                    cadence: 86_400,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            entitlements: Vec::from(both.map(|dataset| DatasetEntitlement {
                dataset: dataset.clone(),
                instance_id: bounded::READER.into(),
                allowed: true,
                ..Default::default()
            })),
            changed_at_ns: now,
            ..Default::default()
        });
        (member, second, bus, lake)
    });
    let passed_over = async || {
        let asked = ListPricesRequest {
            subjects: vec![SubjectRef {
                entity_id: member.subject.clone(),
                ..Default::default()
            }],
            sources: Some(SourceChoice {
                default: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let (topic, kind) = (
            meridian_lake::service::LIST_PRICES,
            "meridian.v1.ListPricesRequest",
        );
        let reply: ListPricesReply = bounded::ask(&bus, topic, kind, asked).await;
        assert_eq!(reply.prices.len(), 1, "{:?}", reply.unanswered);
        let from = reply.prices[0].meta.as_ref().unwrap().source.clone();
        assert_eq!(from.unwrap().dataset, second, "served by the next source");
    };
    let recorded = || {
        let switches = tokio::task::block_in_place(|| member.store.source_switches().unwrap());
        let said = |of: &meridian_domain::v1::SourceSwitched| (of.from_dataset.clone(), of.reason);
        switches.iter().map(said).collect::<Vec<_>>()
    };
    let switched = vec![(
        member.dataset.clone(),
        SourceSwitchReason::Quarantined as i32,
    )];
    let kept = tokio::task::block_in_place(|| Kept::of(&member.url));
    passed_over().await;
    assert_eq!(recorded(), switched);
    tokio::task::block_in_place(|| {
        failed_over(kept, &member.store);
        member.store.head_epoch().unwrap();
    });
    assert_eq!(recorded(), [], "lost");
    passed_over().await;
    assert_eq!(recorded(), switched, "recorded again");
    passed_over().await;
    assert_eq!(recorded(), switched, "once");
    tokio::task::block_in_place(|| drop((lake, bus, member)));
}
