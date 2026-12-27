use super::*;
use meridian_pb::v1::RefusalReason;

fn entry(store: &str, item: &str, segment: &str, generation: u32, epoch: u64) -> OwnerMapEntry {
    OwnerMapEntry {
        store: store.into(),
        item: item.into(),
        owner_segment: segment.into(),
        read_segment: segment.replacen('g', "r", 1),
        generation,
        epoch,
        map_position: 7,
        ..Default::default()
    }
}

fn row_of(topic: &str) -> Row {
    row(topic).unwrap_or_else(|| panic!("{topic} has no row"))
}

#[test]
fn a_request_subject_is_its_topic_and_the_sender_and_owner_six_tokens_always() {
    assert_eq!(
        request_subject("platform.book.command.record-order", "sidecar-a", "g1").unwrap(),
        "platform.book.command.record-order.sidecar-a.g1"
    );
    assert_eq!(
        request_subject("platform.lake.query.list-prices", "lake", ANY).unwrap(),
        "platform.lake.query.list-prices.lake.any"
    );
    // A store's change-log read, its shard raise and the hand-on rows take
    // both (4.3).
    for internal in [
        "platform.lake.internal.read-changes",
        "platform.book.internal.raise-shard",
        "platform.book.internal.command",
        "platform.lake.internal.record",
    ] {
        let subject = request_subject(internal, "bor", "r0").unwrap();
        assert_eq!(subject.split('.').count(), 6, "{subject}");
    }
    // Events, and the rows that keep their own tail, are left as they are.
    for kept in [
        "platform.book.event.order-recorded",
        "platform.analytics.internal.members",
        "platform.analytics.internal.compute-unit",
        "platform.analytics.internal.standing.m-1",
        // A row bundle 32.1 took away is no request row of core's.
        "platform.lake.internal.read-from-writer",
    ] {
        assert_eq!(request_subject(kept, "x", "g0").unwrap(), kept);
    }
    assert_eq!(
        served_subject("platform.book.command.record-order", "g2"),
        "platform.book.command.record-order.*.g2"
    );
}

#[test]
fn a_shard_raise_row_is_asked_without_its_group_token_which_the_owner_segment_carries() {
    // Its table's row keeps the token (`raise-shard.*`); the request goes
    // on the row less it, the group addressed in the owner segment (4.3).
    for (row, asked) in [
        (
            "platform.lake.internal.raise-shard.*",
            Some("platform.lake.internal.raise-shard"),
        ),
        (
            "platform.book.internal.raise-shard.*",
            Some("platform.book.internal.raise-shard"),
        ),
        (
            "platform.lake.internal.read-changes",
            Some("platform.lake.internal.read-changes"),
        ),
        (
            "platform.book.command.record-order",
            Some("platform.book.command.record-order"),
        ),
        ("platform.analytics.internal.standing.*", None),
        ("platform.lake.internal.changes.*", None),
        ("platform.book.event.order-recorded", None),
    ] {
        assert_eq!(request_row(row), asked, "{row}");
    }
    assert_eq!(
        served_subject("platform.lake.internal.raise-shard", &writer(1)),
        "platform.lake.internal.raise-shard.*.g1"
    );
}

#[test]
fn an_owner_segment_is_a_to_z_0_to_9_and_dash_at_most_32_and_a_sender_one_token() {
    for good in ["g0", "r12", "any", "a-b-3", &"x".repeat(32)] {
        assert!(is_owner(good), "{good}");
    }
    for bad in ["", "G0", "g.0", "g*", "g>", "g_0", &"x".repeat(33)] {
        assert!(!is_owner(bad), "{bad}");
        assert!(request_subject("platform.book.command.record-order", "s", bad).is_err());
    }
    for bad in ["", "a.b", "*", ">", "a b"] {
        assert!(!is_sender(bad), "{bad}");
        assert!(request_subject("platform.book.command.record-order", bad, ANY).is_err());
    }
}

#[test]
fn the_map_is_corrected_only_upward_by_token() {
    let map = OwnerMap::new();
    map.seed(&[entry("bor", "P3", "g1", 1, 4)], 7);
    assert_eq!(map.read_position(), None, "a seed is no listing");
    // Lower and equal change nothing.
    assert_eq!(
        map.correct("bor", "P3", "g2", Token::new(1, 3), 9),
        Corrected::Unchanged
    );
    assert_eq!(
        map.correct("bor", "P3", "g2", Token::new(1, 4), 9),
        Corrected::Unchanged
    );
    assert_eq!(map.item("bor", "P3").unwrap().segment, "g1");
    // A higher epoch, and a higher generation over any epoch, are taken.
    assert_eq!(
        map.correct("bor", "P3", "g2", Token::new(1, 5), 9),
        Corrected::Raised
    );
    assert_eq!(
        map.correct("bor", "P3", "g0", Token::new(2, 1), 11),
        Corrected::Raised
    );
    let owner = map.item("bor", "P3").unwrap();
    assert_eq!(
        (owner.segment.as_str(), owner.token),
        ("g0", Token::new(2, 1))
    );
    assert_eq!(map.read_position(), None, "nor is a correction");
    // A segment that could not stand is never taken.
    assert_eq!(
        map.correct("bor", "P3", "G9", Token::new(9, 9), 12),
        Corrected::Unchanged
    );
    // The stores are kept apart.
    assert!(map.item("lake", "P3").is_none());
}

#[test]
fn each_rows_routing_key_reads_as_one_of_the_four_forms() {
    let mut forms = std::collections::BTreeMap::new();
    for request in REQUESTS.iter() {
        let key = Key::parse(request.routing_key)
            .unwrap_or_else(|| panic!("{}: {}", request.name, request.routing_key));
        *forms.entry(format!("{:?}", key.form())).or_insert(0) += 1;
        assert!(row(request.topic).is_some(), "{}", request.name);
    }
    assert_eq!(Key::parse("one-item:account_id"), Some(Key::Account));
    assert_eq!(
        Key::parse("one-item:partition"),
        Some(Key::Field("partition"))
    );
    assert_eq!(
        Key::parse("partition:control").map(Key::form),
        Some(Form::OneItem)
    );
    assert_eq!(
        Key::parse("account:~control").map(Key::form),
        Some(Form::OneItem)
    );
    assert_eq!(
        Key::parse("every-owner").map(Key::form),
        Some(Form::EveryOwner)
    );
    assert_eq!(Key::parse("bogus"), None);
    assert!(forms.contains_key("OneItem") && forms.contains_key("None"));
    assert!(forms.contains_key("SeveralItems"));
    // M5 5.2 point 5: a book request row routes by exactly one account, or
    // none: never split by the asker.
    for request in REQUESTS.iter().filter(|r| r.queue_group == Some("bor")) {
        assert_ne!(request.routing_key, "several-items", "{}", request.name);
    }
}

#[test]
fn a_one_item_request_is_addressed_to_its_owner_with_its_token_and_a_miss_to_any() {
    let map = OwnerMap::new();
    map.seed(
        &[
            entry("lake", "control", "g1", 1, 3),
            entry("bor", "P3", "g2", 1, 8),
        ],
        7,
    );
    map.seed_account("bor", "ACC-1", "P3");
    let write = row_of("platform.lake.command.register-wants");
    let read = row_of("platform.lake.query.list-prices");
    assert_eq!(read.answerer, Answerer::Readers);
    let to_writer = address(&map, &write, "control", false);
    assert_eq!(to_writer.owner, "g1");
    assert_eq!(to_writer.routed, Some(Token::new(1, 3).routed("control")));
    assert_eq!(address(&map, &read, "control", false).owner, "r1");
    let order = row_of("platform.book.command.record-order");
    assert_eq!(order.key, Key::Account);
    let to_account = address(&map, &order, "ACC-1", true);
    assert_eq!(to_account.owner, "g2");
    // Its partition's token, under the partition's name.
    assert_eq!(to_account.routed, Some(Token::new(1, 8).routed("P3")));
    // Not in the map: `any`, no token.
    assert_eq!(address(&map, &order, "ACC-9", true), Address::any());
    // A row answered by any member: `any` whatever the map holds.
    let none = row_of("platform.book.command.accept-execution");
    assert_eq!(address(&map, &none, "ACC-1", true), Address::any());
}

/// The read segment is the entry's own words, never made of the owner
/// segment; and where it names none that can stand, the owner segment is
/// addressed (M5 5.1).
#[test]
fn a_read_is_addressed_by_its_entrys_read_segment_and_without_one_by_its_owner() {
    let map = OwnerMap::new();
    let named = |item: &str, segment: &str, epoch, read: &str| OwnerMapEntry {
        read_segment: read.into(),
        ..entry("lake", item, segment, 1, epoch)
    };
    let every = row_of("platform.lake.query.list-prices");
    let read = Row {
        key: Key::Control,
        ..every
    };
    let write = Row {
        answerer: Answerer::Writer,
        ..read
    };
    let to = |row: &Row| address(&map, row, "control", false).owner;
    for (epoch, said, addressed) in [
        (3, "readers-7", "readers-7"),
        (4, "", "g1"),
        (5, "R.1", "g1"),
    ] {
        map.seed(&[named("control", "g1", epoch, said)], 7);
        assert_eq!(to(&read), addressed, "{said:?}");
        assert_eq!(to(&write), "g1");
    }
    // A refusal's facts name no read segment: the writer serves reads too.
    map.seed(&[named("control", "g1", 6, "readers-7")], 7);
    map.correct("lake", "control", "g2", Token::new(1, 7), 9);
    assert_eq!(to(&read), "g2");
    // Over every owner, a group's is the one any entry of it names, whichever
    // the map holds first: two entries, each in turn the one that names it.
    // The map may be laid out anew by the first rounds, never by the last.
    for epoch in 1..=6 {
        let mut said = ["", "readers-7"];
        said.rotate_left(epoch as usize % 2);
        let group = [("a-0", said[0]), ("a-1", said[1])];
        map.seed(&group.map(|(item, read)| named(item, "g1", epoch, read)), 7);
        let sent: Vec<String> = every_owner(&map, &every)
            .into_iter()
            .map(|address| address.owner)
            .collect();
        assert_eq!(sent, ["readers-7", "g2"], "round {epoch}, {said:?}");
    }
}

#[test]
fn a_read_over_every_owner_goes_once_to_each_groups_readers() {
    let map = OwnerMap::new();
    let read = row_of("platform.lake.query.list-prices");
    assert_eq!(every_owner(&map, &read), vec![Address::any()]);
    map.seed(
        &[
            entry("lake", "a/0000-7fff", "g0", 1, 1),
            entry("lake", "a/8000-ffff", "g1", 1, 1),
            entry("lake", "b/0000-ffff", "g1", 1, 2),
            entry("bor", "P0", "g5", 1, 1),
        ],
        7,
    );
    let owners: Vec<String> = every_owner(&map, &read)
        .into_iter()
        .map(|a| a.owner)
        .collect();
    assert_eq!(owners, vec!["r0", "r1"]);
}

#[test]
fn a_write_naming_several_owners_is_split_one_part_per_owner_in_order() {
    let map = OwnerMap::new();
    map.seed(
        &[
            entry("lake", "a/0000-7fff", "g0", 1, 1),
            entry("lake", "a/8000-ffff", "g1", 1, 4),
        ],
        7,
    );
    let write = row_of("platform.lake.command.record-prices");
    assert_eq!(write.key.form(), Form::SeveralItems);
    let items: Vec<String> = ["a/0000-7fff", "a/8000-ffff", "a/0000-7fff", "z/0000-ffff"]
        .map(String::from)
        .to_vec();
    let parts = split(&map, &write, &items);
    let said: Vec<(String, Vec<usize>)> = parts
        .iter()
        .map(|part| (part.owner.clone(), part.indices.clone()))
        .collect();
    assert_eq!(
        said,
        vec![
            ("g0".to_string(), vec![0, 2]),
            ("g1".to_string(), vec![1]),
            ("any".to_string(), vec![3]),
        ]
    );
    assert_eq!(
        parts[1].routed,
        vec![Token::new(1, 4).routed("a/8000-ffff")]
    );
}

/// Review b2-part2a F8 (M2 section 5 rule 2: a token stamped per item): a
/// lake write over two ranges of one owner carries both ranges' tokens, not
/// the first's alone; an item the map holds no entry for carries none.
#[test]
fn a_part_carries_every_items_routed_token() {
    let map = OwnerMap::new();
    map.seed(
        &[
            entry("lake", "a/0000-7fff", "g1", 1, 3),
            entry("lake", "a/8000-ffff", "g1", 1, 5),
        ],
        7,
    );
    let write = row_of("platform.lake.command.record-prices");
    let items: Vec<String> = ["a/0000-7fff", "a/8000-ffff", "z/0000-ffff"]
        .map(String::from)
        .to_vec();
    let parts = split(&map, &write, &items);
    assert_eq!(
        parts,
        vec![
            Part {
                owner: "g1".into(),
                indices: vec![0, 1],
                routed: vec![
                    Token::new(1, 3).routed("a/0000-7fff"),
                    Token::new(1, 5).routed("a/8000-ffff"),
                ],
            },
            Part {
                owner: ANY.into(),
                indices: vec![2],
                routed: vec![],
            },
        ]
    );
}

fn facts(segment: &str, generation: u32, epoch: u64) -> OwnershipFacts {
    OwnershipFacts {
        item: "control".into(),
        owner_segment: segment.into(),
        owner_generation: generation,
        owner_epoch: epoch,
        map_position: 9,
        ..Default::default()
    }
}

#[test]
fn an_ownership_refusal_naming_a_higher_owner_is_followed_once_and_the_second_is_unavailable() {
    let map = OwnerMap::new();
    map.seed(&[entry("lake", "control", "g0", 1, 3)], 7);
    let write = row_of("platform.lake.command.register-wants");
    let sent = address(&map, &write, "control", false);
    let mut retry = Retry::default();
    let next = retry.after(
        &Heard::Ownership(Some(facts("g1", 1, 4))),
        &map,
        &write,
        "control",
        false,
        &sent,
    );
    assert_eq!(
        next,
        Next::Send(Address {
            owner: "g1".into(),
            routed: Some(Token::new(1, 4).routed("control")),
        })
    );
    assert_eq!(map.item("lake", "control").unwrap().segment, "g1");
    // The second ownership refusal for the same request.
    assert_eq!(
        retry.after(
            &Heard::Ownership(None),
            &map,
            &write,
            "control",
            false,
            &sent
        ),
        Next::Unavailable
    );
}

#[test]
fn a_lower_named_token_changes_nothing_and_the_maps_own_owner_is_asked_once() {
    let map = OwnerMap::new();
    map.seed(&[entry("lake", "control", "g2", 1, 9)], 7);
    let write = row_of("platform.lake.command.register-wants");
    let sent = Address {
        owner: "g0".into(),
        routed: Some(Token::new(1, 1).routed("control")),
    };
    let next = Retry::default().after(
        &Heard::Ownership(Some(facts("g0", 1, 5))),
        &map,
        &write,
        "control",
        false,
        &sent,
    );
    let held = || Address {
        owner: "g2".into(),
        routed: Some(Token::new(1, 9).routed("control")),
    };
    assert_eq!(next, Next::ReadFirst(held()), "a map never read");
    // Read to 12 under generation 1: an answer from behind it is the one
    // that needs no read. Another generation's position is not compared,
    // and 0 is none said.
    let read = |sequence, generation| ReadPosition {
        sequence,
        generation,
    };
    for (said, position, at, reads) in [
        ((1, 5), 11, read(12, 1), false),
        ((1, 5), 12, read(12, 1), true),
        ((1, 5), 0, read(12, 1), true),
        ((1, 5), 11, read(12, 2), true),
        ((0, 0), 11, read(12, 1), true),
    ] {
        map.held.write().unwrap().read = Some(at);
        let facts = OwnershipFacts {
            map_position: position,
            ..facts("g0", said.0, said.1)
        };
        let heard = Heard::Ownership(Some(facts));
        let next = Retry::default().after(&heard, &map, &write, "control", false, &sent);
        let expected = if reads {
            Next::ReadFirst(held())
        } else {
            Next::Send(held())
        };
        assert_eq!(next, expected, "{said:?} at {position}, read to {at:?}");
    }
    assert_eq!(map.item("lake", "control").unwrap().token, Token::new(1, 9));
    // An equal token naming another segment is followed: a reader naming
    // its writer.
    let read = row_of("platform.lake.query.list-prices");
    let next = Retry::default().after(
        &Heard::Ownership(Some(facts("g2", 1, 9))),
        &map,
        &read,
        "control",
        false,
        &Address {
            owner: "r2".into(),
            routed: None,
        },
    );
    assert!(
        matches!(next, Next::Send(ref to) if to.owner == "g2"),
        "{next:?}"
    );
}

#[test]
fn no_responders_on_an_owner_is_held_and_not_counted_and_no_answer_is_not_known() {
    let map = OwnerMap::new();
    let write = row_of("platform.lake.command.register-wants");
    let to_g1 = Address {
        owner: "g1".into(),
        routed: None,
    };
    let mut retry = Retry::default();
    for _ in 0..3 {
        assert_eq!(
            retry.after(&Heard::NoResponders, &map, &write, "control", false, &to_g1),
            Next::Hold
        );
    }
    // Held re-asks spent no re-route: an ownership refusal still has one.
    assert!(matches!(
        retry.after(
            &Heard::Ownership(Some(facts("g2", 1, 1))),
            &map,
            &write,
            "control",
            false,
            &to_g1
        ),
        Next::Send(_)
    ));
    // `any` with nobody serving is answered as before, at once.
    assert_eq!(
        Retry::default().after(
            &Heard::NoResponders,
            &map,
            &write,
            "control",
            false,
            &Address::any()
        ),
        Next::Return
    );
    assert_eq!(
        Retry::default().after(&Heard::NotKnown, &map, &write, "control", false, &to_g1),
        Next::Return
    );
    assert_eq!(
        hold_budget(Duration::from_secs(5)),
        Duration::from_millis(4750)
    );
    assert_eq!(hold_budget(Duration::from_millis(100)), Duration::ZERO);
}

#[test]
fn fenced_is_known_in_one_place_by_its_value_or_its_prefix_and_not_the_owner_by_its_reason() {
    let not_the_owner = crate::refusal(RefusalReason::NotTheOwner as i32, "not the owner");
    assert!(is_ownership_refusal(&not_the_owner));
    let fenced = crate::refusal_status_retrying(
        crate::RefusalStatus::Unavailable,
        1,
        "fenced: this writer's token (g 1, epoch 3) is no longer control's",
    );
    assert!(is_ownership_refusal(&fenced));
    assert!(is_ownership_refusal("fenced: words alone"));
    // Its writer told to stop, as a store says it (`Fenced::on_the_bus`).
    let stopped = crate::refusal_status_retrying(
        crate::RefusalStatus::Unavailable,
        1,
        "this writer was told to stop and commits nothing more; its group's writer that \
         replaces it commits it: ask again",
    );
    assert!(is_ownership_refusal(&stopped));
    for other in [
        crate::refusal(RefusalReason::ShardFenced as i32, "fenced: a shard"),
        "fenced: this shard's epoch is no longer the instance's".to_string(),
        crate::refusal_status_retrying(crate::RefusalStatus::Unavailable, 1, "not yet"),
        crate::refusal(RefusalReason::Overloaded as i32, "full"),
        "the store could not be reached".to_string(),
    ] {
        // SHARD_FENCED is never re-sent by the bus (5.4).
        assert!(!is_ownership_refusal(&other), "{other}");
    }
    // Contract 32's value, once a member sends it.
    assert!(is_ownership_refusal(&crate::refusal(59, "fenced")));
}

/// M5 5.4: a request nobody served its owner is told apart from a member's
/// own UNAVAILABLE, and from one that tells of another request held out.
#[test]
fn a_request_held_out_is_known_by_its_own_words_and_no_members_refusal_is_one() {
    let held = held_out("platform.lake.query.list-factors", "r0");
    assert!(is_held_out("platform.lake.query.list-factors", &held));
    assert!(!is_ownership_refusal(&held));
    assert!(!is_held_out("platform.lake.query.list-datasets", &held));
    let unavailable =
        |words: &str| crate::refusal_status_retrying(crate::RefusalStatus::Unavailable, 1, words);
    for other in [
        unavailable("its database did not answer"),
        unavailable(
            "platform.lake.query.list-factors was not read: platform.instrument.command.resolve \
             was held for g0, whom nobody served before its deadline",
        ),
        "platform.lake.query.list-factors was held for r0, whom nobody served before its deadline"
            .to_string(),
    ] {
        assert!(
            !is_held_out("platform.lake.query.list-factors", &other),
            "{other}"
        );
    }
}

/// M5 5.3: a store reads the route of a request addressed to an owner value
/// and of no other, and what it says of the owner reaches the asker, on
/// "not the owner" and on "fenced" alike.
#[test]
fn an_addressed_requests_route_and_facts_are_its_own() {
    use super::asked::{self, Asked};
    assert_eq!(asked::now(), None);
    let facts = OwnershipFacts {
        item: "P1".into(),
        owner_segment: "g1".into(),
        owner_generation: 1,
        owner_epoch: 9,
        ..Default::default()
    };
    let asked = Asked::new("g0", &[Token::new(1, 7).routed("P1")]);
    let (missed, fenced) = asked::within(asked, || {
        let now = asked::now().unwrap();
        assert_eq!(now.owner, "g0");
        assert_eq!(now.routed("P1"), Some(Token::new(1, 7)));
        assert_eq!(now.routed("P2"), None);
        asked::note(facts.clone());
        (
            asked::not_the_owner("P1 is writer group 1's"),
            crate::refusal_status_with_facts(
                crate::RefusalStatus::Unavailable,
                1,
                &asked::noted().unwrap(),
                "fenced: a newer writer",
            ),
        )
    });
    for said in [&missed, &fenced] {
        assert!(is_ownership_refusal(said), "{said}");
        assert_eq!(
            crate::backend::refusal_facts(said).and_then(|facts| facts.kind),
            Some(meridian_pb::v1::refusal_facts::Kind::Ownership(
                facts.clone()
            ))
        );
    }
    assert_eq!(crate::backend::refusal_retry_after(&fenced), Some(1));
    assert_eq!(asked::now(), None);
    assert_eq!(asked::noted(), None);
}

/// T18 for the components without writer groups: every request the
/// conductor, the instrument master and the street answer is any member's,
/// so none of theirs is ever answered "not the owner".
#[test]
fn every_request_of_a_component_without_writer_groups_is_any_members() {
    for component in ["conductor", "instrument", "street"] {
        let rows: Vec<_> = crate::bus_tables::REQUESTS
            .iter()
            .filter(|row| row.queue_group == Some(component))
            .collect();
        assert!(!rows.is_empty(), "{component} answers no request");
        for row in rows {
            assert_eq!(row.owner_form, "any", "{component}'s {}", row.name);
        }
    }
}
