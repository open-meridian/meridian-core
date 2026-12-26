//! What the lake's writer answers a command the broker delivers on `any`,
//! where no member hands on what it does not own (M5 5.3, 5.4): who the
//! owner is, so that its asker reaches it in one re-route, or that it is to
//! be asked again.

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
    members: Vec<Spread>,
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
    let members: Vec<Spread> = stores
        .iter()
        .map(|each| Spread::new(each.clone(), each[0].groups()))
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
        let seat = taken_over(&members[group], &record, group as u32, &holder);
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
