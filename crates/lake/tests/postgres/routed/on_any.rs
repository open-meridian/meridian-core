//! What the lake's writer answers a command the broker delivers on `any`,
//! where no member hands on what it does not own (M5 5.3, 5.4): who the
//! owner is, so that its asker reaches it in one re-route, or that it is to
//! be asked again.

use super::super::moves;
use super::*;
use meridian_bus::routing::{self, Heard, Next, OwnerMap, Retry};
use meridian_changes::groups::{owner as rendezvous, Groups};
use meridian_lake::spread::Spread;

/// Two writer groups over two databases, each group's home its own, both
/// seated in the record: group 0's member, group 1's, a dataset of group
/// 1's written once in its database, and the record. The databases are kept
/// while they are asked.
struct Members {
    _urls: Vec<Scratch>,
    members: Vec<Arc<Spread>>,
    dataset: String,
    record: Scratch,
}

fn members(tag: &str) -> Members {
    let urls = databases(2);
    let stores: Vec<Vec<Arc<PostgresStore>>> = (0..2)
        .map(|group| {
            let of = |(d, url): (usize, &Scratch)| {
                let store = PostgresStore::connect(url, 4).unwrap();
                let store = store.with_groups(Groups::new(group, 2).unwrap());
                Arc::new(store.with_databases(2).in_database(d as u32))
            };
            urls.iter().enumerate().map(of).collect()
        })
        .collect();
    let members: Vec<_> = stores
        .iter()
        .map(|each| Arc::new(Spread::new(each.clone(), each[0].groups())))
        .collect();
    for member in &members {
        member.adopt().unwrap();
    }
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| rendezvous(dataset, 2) == 1)
        .unwrap();
    let row = vec![trade(&dataset, "t0", "BTC-USD", 10)];
    members[1].record(&dataset, row, 1_000).unwrap();
    stores[1][1].pin_owners().unwrap();
    let record = record_of(&format!("{tag}_record"), &dataset, 2, (1, 1));
    for (group, each) in stores.iter().enumerate() {
        let holder = format!("lake-{group}");
        let seat = taken_over(members[group].as_ref(), &record, group as u32, &holder);
        for store in each {
            store.places_through_record(opener(&record), Arc::clone(&seat));
        }
    }
    Members {
        _urls: urls,
        members,
        dataset,
        record,
    }
}

/// A split of `dataset` at `member`, as its service makes it of a request
/// delivered as this thread's is.
fn split_at(member: &Spread, dataset: &str) -> Result<Vec<String>, String> {
    member
        .answers_as_routed(dataset, None)
        .and_then(|()| member.split_partition(dataset, "admin", "busy", 6_000))
        .map(|split| split.children)
        .map_err(|failed| failed.on_the_bus())
}

/// `SplitPartition` delivered on `any` to the member that does not own the
/// range: "not the owner" with the owner and the token its row in the record
/// names, nothing split; and split once, in its owner's database, in the one
/// re-route its asker makes by those facts.
#[test]
fn a_split_on_any_is_told_its_owner_and_made_there_in_one_re_route() {
    let m = members("lakeanysplit");
    let token = token_in(&m.record, &m.dataset);
    let row = routing::row("platform.lake.command.split-partition").unwrap();
    let (map, mut retry) = (OwnerMap::new(), Retry::default());
    let (mut sent, mut asked_of) = (routing::Address::any(), Vec::new());
    let children = loop {
        let routed: Vec<_> = sent.routed.iter().cloned().collect();
        let answered = match sent.owner.as_str() {
            routing::ANY => {
                asked_of.push(0);
                asked::within_any(|| split_at(&m.members[0], &m.dataset))
            }
            owner => {
                let group: usize = owner.trim_start_matches('g').parse().unwrap();
                asked_of.push(group);
                asked::within(Asked::new(owner, &routed), || {
                    split_at(&m.members[group], &m.dataset)
                })
            }
        };
        let refused = match answered {
            Ok(children) => break children,
            Err(refused) => refused,
        };
        let facts = missed(&refused);
        assert_eq!(owner_of(&facts), ("g1", token), "{refused}");
        assert_eq!(facts.item, m.dataset);
        let heard = Heard::Ownership(Some(facts));
        match retry.after(&heard, &map, &row, &m.dataset, false, &sent) {
            Next::Send(to) | Next::ReadFirst(to) => sent = to,
            _ => panic!("not asked again after {asked_of:?}: {refused}"),
        }
    };
    assert_eq!(asked_of, [0, 1], "one re-route");
    assert_eq!(children.len(), 2);
    // Made once: its owner answers a second asking that it is split already.
    let again = asked::within(Asked::new("g1", &[]), || {
        split_at(&m.members[1], &m.dataset)
    });
    assert!(again.is_err(), "split twice: {again:?}");
}

/// A range whose row names a writer group past the count, lowered since: the
/// refusal names the group the count places it in, with no token, since the
/// row's is not that group's.
#[test]
fn a_split_of_a_range_past_the_count_is_told_the_group_that_writes_it() {
    let m = members("lakeanypast");
    let past = "UPDATE ownership_assignment SET writer_group = 2
                 WHERE store = 'lake' AND item = $1";
    let mut record = postgres::Client::connect(&m.record, postgres::NoTls).unwrap();
    assert_eq!(record.execute(past, &[&m.dataset]).unwrap(), 1);
    let refused = asked::within_any(|| split_at(&m.members[0], &m.dataset)).unwrap_err();
    assert_eq!(owner_of(&missed(&refused)), ("g1", Token::new(0, 0)));
    // That group's own, under a token it does not hold: named the same.
    let above = [Token::new(1, 1 << 40).routed(&m.dataset)];
    let refused = asked::within(Asked::new("g1", &above), || {
        split_at(&m.members[1], &m.dataset)
    });
    let facts = missed(&refused.unwrap_err());
    assert_eq!(owner_of(&facts), ("g1", Token::new(0, 0)));
    // By a token it holds, it is asked no other owner of: the split's own
    // look refuses it until the count or the record is put right.
    let refused = asked::within(Asked::new("g1", &[]), || {
        split_at(&m.members[1], &m.dataset)
    });
    let refused = refused.unwrap_err();
    assert!(!routing::is_ownership_refusal(&refused), "{refused}");
}

/// The range's row unread: UNAVAILABLE, to be asked again, naming no owner,
/// and nothing split; the row read, its owner is named.
#[test]
fn a_split_on_any_with_the_record_unread_is_told_to_ask_again() {
    let m = members("lakeanyunread");
    let ask = || asked::within_any(|| split_at(&m.members[0], &m.dataset)).unwrap_err();
    for reads in [&READS[..1], &READS[..]] {
        hold_ended(&unread(&m.record, reads, ask));
    }
    assert_eq!(missed(&ask()).owner_segment, "g1");
    asked::within(Asked::new("g1", &[]), || {
        split_at(&m.members[1], &m.dataset)
    })
    .expect("never split before");
}

/// A command about no dataset, at a member of another group than the control
/// partition's, which has no row in this record: the rule's group, and no
/// token (1225x.5).
#[test]
fn a_control_command_on_any_names_the_rules_group_and_no_token() {
    let m = members("lakeanycontrol");
    let asks = |member: &Spread| {
        asked::within_any(|| {
            member
                .answers_as_routed(meridian_changes::CONTROL, None)
                .map_err(|failed| failed.on_the_bus())
        })
    };
    let refused = missed(&asks(&m.members[1]).unwrap_err());
    assert_eq!(owner_of(&refused), ("g0", Token::new(0, 0)));
    asks(&m.members[0]).expect("its writer's");
}

/// The broker's offers of one member, by topic.
#[derive(Default)]
pub(in super::super) struct Offers {
    inner: meridian_bus::MemoryBackend,
    pub(in super::super) offered:
        std::sync::Mutex<std::collections::BTreeMap<String, meridian_bus::Handler>>,
}

impl meridian_bus::Backend for Offers {
    fn publish(
        &self,
        topic: &str,
        envelope: meridian_bus::Envelope,
    ) -> Result<u64, meridian_bus::BusError> {
        self.inner.publish(topic, envelope)
    }

    fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
        self.inner.subscribe(pattern)
    }

    fn subscribe_shared(&self, pattern: &str, group: &str) -> meridian_bus::Subscription {
        self.inner.subscribe_shared(pattern, group)
    }

    fn dropped(&self) -> u64 {
        self.inner.dropped()
    }

    fn serve(&self, topic: &str, _: &str, handler: meridian_bus::Handler) {
        let mut offered = self.offered.lock().unwrap();
        offered.insert(topic.to_string(), handler);
    }
}

/// The lake's datasets listed, which needs its writer's memory, asked on
/// `any` of a reader of two groups' databases that hands no read on: "not
/// the owner" with the control partition's row in the record, its token
/// beside it; and answered by that writer in the one re-route its asker
/// makes, its map holding that token already. The record unread, the read is
/// to be asked again.
#[test]
fn a_read_on_any_reaches_the_control_partitions_writer_in_one_re_route() {
    use meridian_lake::{hot, reader::ReaderStore, service};
    use prost::Message;
    let m = members("lakeanyread");
    let control = meridian_changes::CONTROL;
    let mut client = postgres::Client::connect(&m.record, postgres::NoTls).unwrap();
    let item = moves::item(control);
    meridian_changes::assignment::seed(&mut client, &item, 0, 0, 1).unwrap();
    drop(client);
    let token = token_in(&m.record, control);

    let groups = Groups::new(0, 2).unwrap();
    let of = |(d, url): (usize, &Scratch)| {
        let store = PostgresStore::connect(url, 4).unwrap();
        let store = store.with_groups(groups).with_databases(2);
        Arc::new(store.in_database(d as u32))
    };
    let stores: Vec<_> = m._urls.iter().enumerate().map(of).collect();
    let unseated: Arc<meridian_changes::assignment::Seated> = Arc::new(|| None);
    PostgresStore::all_through_record(&stores, Some((opener(&m.record), unseated)));
    let primary: Arc<dyn Store> = Arc::new(Spread::new(stores, groups));
    let reading = ReaderStore::new(
        hot::HotStore::new(Arc::clone(&primary), hot::Bounds::DEFAULT),
        primary,
        None,
        Arc::new(Default::default),
    );
    let Members {
        members, record, ..
    } = &m;
    let writing: Arc<dyn Store> = members[0].clone();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let serving = |store: Arc<dyn Store>, reads_only: bool| {
        let offers = Arc::new(Offers::default());
        let clock = Arc::new(SystemClock);
        let bus = meridian_bus::Bus::single("lake-1", offers.clone(), clock.clone());
        let lake = runtime.block_on(async {
            if reads_only {
                bus.serve_only(meridian_bus::read_after::is_read);
                return service::serve(Arc::new(bus), store, clock);
            }
            service::serve_grouped(Arc::new(bus), store, clock, groups)
        });
        lake.configured(&kept(&[&m.dataset]));
        let handler = offers.offered.lock().unwrap()[service::LIST_DATASETS].clone();
        (handler, lake)
    };
    let (reader, _reads) = serving(reading, true);
    let (writer, _writes) = serving(writing, false);
    let envelope = meridian_bus::Envelope {
        meta: Some(meridian_bus::MessageMeta {
            topic: service::LIST_DATASETS.into(),
            publisher_instance_id: "reporting-1".into(),
            ..Default::default()
        }),
        payload_type: "meridian.v1.ListDatasetsRequest".into(),
        payload: Vec::new(),
    };

    let refused = reader(envelope.clone()).unwrap_err();
    let facts = missed(&refused);
    assert_eq!(
        (facts.item.as_str(), owner_of(&facts)),
        (control, ("g0", token))
    );
    let row = routing::row(service::LIST_DATASETS).unwrap();
    let map = OwnerMap::new();
    map.correct(row.store, control, "g0", token, 0);
    let (heard, any) = (Heard::Ownership(Some(facts)), routing::Address::any());
    let next = Retry::default().after(&heard, &map, &row, control, false, &any);
    let Next::Send(to) = next else {
        panic!("not sent to the writer: {next:?}");
    };
    let routed: Vec<_> = to.routed.iter().cloned().collect();
    let asked = Asked::new(&to.owner, &routed);
    let (_, reply) = asked::within(asked, || writer(envelope.clone())).expect("answered there");
    let listed = meridian_domain::v1::ListDatasetsReply::decode(&reply[..]).unwrap();
    assert_eq!(listed.datasets.len(), 1);

    hold_ended(&unread(record, &READS[..1], || {
        reader(envelope.clone()).unwrap_err()
    }));
}
