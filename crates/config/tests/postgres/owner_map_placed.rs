//! The owner map past a lowered count of writer groups (CTO batch 1226d):
//! a row whose group is at or past its store's count is answered for the
//! group the count places it in, under that group's token, and told again
//! when the count or a seat of its store changes.

use super::*;

fn book() -> Asked {
    Asked {
        stores: vec!["bor".into()],
        ..Default::default()
    }
}

/// `name`'s entry in `page`: its owner, its readers' segment and its epoch.
fn told<'a>(page: &'a Page, name: &str) -> Option<(&'a str, &'a str, u64)> {
    let entry = page.entries.iter().find(|e| e.item == name)?;
    Some((&entry.owner_segment, &entry.read_segment, entry.epoch))
}

/// Two groups, P2 naming group 1, and the count lowered to 1: the map names
/// group 0 for it, at its own epoch until group 0 takes its seat at that
/// count and at the seat's from then, and a follower at an earlier position
/// is told the row at each. Raised to 2 again, the row is told naming
/// group 1.
#[test]
fn a_row_past_a_lowered_count_is_told_for_the_group_the_count_places_it_in() {
    let (_url, _store, mut record) = mapped("map_lowered");
    let whole = read(&mut record, None, &book()).unwrap();
    assert_eq!(told(&whole, "P2"), Some(("g1", "r1", 9)));

    seed(&mut record, "bor", 1, 0, 4).unwrap();
    let lowered = read(&mut record, Some(whole.position), &book()).unwrap();
    assert_eq!(items(&lowered), ["P2"], "the lowering tells the row");
    assert_eq!(
        told(&lowered, "P2"),
        Some(("g0", "r0", 5)),
        "its own epoch, not the going group's seat's"
    );

    let (_, epoch) = take(&mut record, "bor", 0, 1, (None, 4), "bor-0").unwrap();
    let epoch = epoch as u64;
    assert!(epoch > 9, "above the going group's seat");
    for from in [whole.position, lowered.position] {
        let taken = read(&mut record, Some(from), &book()).unwrap();
        assert_eq!(told(&taken, "P2"), Some(("g0", "r0", epoch)), "{from:?}");
    }
    let taken = read(&mut record, None, &book()).unwrap();
    assert_eq!(told(&taken, "P2"), Some(("g0", "r0", epoch)), "read whole");
    assert_eq!(told(&taken, "P0"), Some(("g0", "r0", epoch)));

    seed(&mut record, "bor", 2, 0, 4).unwrap();
    let raised = read(&mut record, Some(taken.position), &book()).unwrap();
    assert_eq!(items(&raised), ["P2"], "the raise tells the row");
    assert_eq!(told(&raised, "P2"), Some(("g1", "r1", 9)));
    let (_, again) = take(&mut record, "bor", 1, 2, (None, 9), "bor-1").unwrap();
    let served = read(&mut record, Some(raised.position), &book()).unwrap();
    assert_eq!(told(&served, "P2"), Some(("g1", "r1", again as u64)));
}

/// A store at one writer group has no row past its count: what the map
/// answers of it, after a take too, is byte for byte what it answered
/// before configuration migration 0051.
#[test]
fn a_one_group_stores_entries_are_what_they_were() {
    let (_url, _store, mut record) = mapped("map_one_group");
    take(&mut record, "lake", 0, 1, (None, 2), "lake-0").unwrap();
    let asked = Asked {
        stores: vec!["lake".into()],
        ..Default::default()
    };
    let page = read(&mut record, None, &asked).unwrap();
    let reply = ReadOwnerMapReply {
        entries: page.entries,
        ..Default::default()
    };
    let bytes: String = reply
        .encode_to_vec()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(bytes, ONE_GROUP);
}

/// The lake's entries of [`mapped`] after its seat's take, as answered at
/// 0b9a11b2, before 0051.
const ONE_GROUP: &str = concat!(
    "0a1f0a046c616b651207636f6e74726f6c1a0267302001280a3001400f4a0272300a2e0a046c616b",
    "651216666565642d313a6461696c792f303030302d376666661a0267302001280a3001400f4a0272",
    "300a2e0a046c616b651216666565642d313a6461696c792f383030302d666666661a026730200128",
    "0a3001400f4a0272300a250a046c616b65120d666565642d313a6d696e7574651a0267302001280a",
    "3001400f4a027230",
);

/// A lake range past the count is placed as its member places it: by its
/// dataset, whose ranges stay with one group, never by its own name.
#[test]
fn a_lake_range_past_the_count_is_placed_by_its_dataset() {
    use meridian_changes::groups::owner;
    let (url, _store) = store_at("map_range_placed");
    let mut record = client(&url);
    for group in 0..3 {
        seed(&mut record, "lake", 3, group, 2).unwrap();
    }
    // A dataset one of whose ranges, hashed by its own name, would go to
    // the other group.
    let (dataset, ranges) = (0..64)
        .map(|n| format!("feed-{n}:daily"))
        .map(|dataset| {
            let ranges = ["0000-7fff", "8000-ffff"].map(|range| format!("{dataset}/{range}"));
            (dataset, ranges)
        })
        .find(|(dataset, ranges)| {
            ranges
                .iter()
                .any(|range| owner(range, 2) != owner(dataset, 2))
        })
        .expect("a dataset with a range hashed apart from it");
    assignment::seed(&mut record, &item("lake", "control"), 0, 0, 1).unwrap();
    for range in &ranges {
        assignment::seed(&mut record, &item("lake", range), 2, 0, 1).unwrap();
    }
    meridian_changes::seat::pass_seed(&mut record, "lake").unwrap();
    answered_here(&mut record);
    seed(&mut record, "lake", 2, 0, 2).unwrap();

    let asked = Asked {
        stores: vec!["lake".into()],
        ..Default::default()
    };
    let page = read(&mut record, None, &asked).unwrap();
    let placed = owner(&dataset, 2);
    for range in &ranges {
        let (owner, readers, _) = told(&page, range).unwrap();
        assert_eq!(
            (owner, readers),
            (&*format!("g{placed}"), &*format!("r{placed}")),
            "{range}"
        );
    }
    assert_eq!(told(&page, "control").map(|told| told.0), Some("g0"));
}

/// 0051's rights: a login that could read the map before it reads both of
/// its functions after, and one that could not reads neither, nor does
/// PUBLIC.
#[test]
fn who_read_the_map_reads_the_seats_too_and_nobody_else() {
    let (url, _store) = store_at("map_placed_acl");
    let mut record = client(&url);
    let tag = unique();
    let (schema, reads, other) = (
        format!("before_51_{tag}"),
        format!("map_reads_{tag}"),
        format!("map_other_{tag}"),
    );
    record
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; CREATE ROLE {reads}; CREATE ROLE {other};
             SET search_path = {schema}"
        ))
        .unwrap();
    let versions = meridian_changes::scratch::OWNERSHIP_RECORD;
    let at = versions
        .iter()
        .position(|(version, _)| *version == 51)
        .expect("the migration");
    for (version, sql) in &versions[..at] {
        record
            .batch_execute(sql)
            .unwrap_or_else(|failed| panic!("{version}: {failed:?}"));
    }
    record
        .batch_execute(&format!(
            "GRANT EXECUTE ON FUNCTION ownership_map_items TO {reads};
             GRANT EXECUTE ON FUNCTION ownership_seat_now TO {other}"
        ))
        .unwrap();
    record
        .batch_execute(versions[at].1)
        .unwrap_or_else(|failed| panic!("50: {failed:?}"));
    let may: Vec<(String, String)> = record
        .query(
            "SELECT login, p.proname::text
               FROM pg_proc p, unnest(ARRAY[$2::text, $3::text, 'public']) AS login
              WHERE p.pronamespace = $1::text::regnamespace
                AND p.proname IN ('ownership_map_items', 'ownership_map_seats')
                AND has_function_privilege(login, p.oid, 'EXECUTE')
              ORDER BY 2",
            &[&schema, &reads, &other],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    record
        .batch_execute(&format!(
            "DROP SCHEMA {schema} CASCADE; DROP OWNED BY {reads}; DROP OWNED BY {other};
             DROP ROLE {reads}; DROP ROLE {other}"
        ))
        .unwrap();
    let both = ["ownership_map_items", "ownership_map_seats"].map(|f| (reads.clone(), f.into()));
    assert_eq!(may, both);
}

/// The account's switch of migration 0048, which names the newest change
/// its move read, beside the map: once made, the account is answered its
/// new partition's entry, and the map's position stays, since no listing
/// shows an account. One refused, the account changed since, leaves the
/// answer.
#[test]
fn an_account_switched_by_its_newest_change_is_answered_where_it_went() {
    use meridian_changes::account;
    let (url, store, mut record) = mapped("map_account_switched");
    let holder = mover(&mut record, "bor-0", (None, 4));
    account::place(&mut record, "ACC-1", "P0").unwrap();
    let position = read(&mut record, None, &all()).unwrap().position;
    let open = crate::assignment::opener(&url);
    let newest = || account::last_change(&mut client(&url), "ACC-1").unwrap();
    let switch = |from: &str, to: &str, read: Option<i64>| {
        account::move_to(&Default::default(), &open, "ACC-1", from, to, &holder, read)
    };
    let held = || {
        let request = ReadOwnerMapRequest {
            store: "bor".into(),
            account_id: "ACC-1".into(),
            ..Default::default()
        };
        let entries = asks(&store, request).unwrap();
        assert_eq!(entries.len(), 1);
        (entries[0].item.clone(), entries[0].owner_segment.clone())
    };
    let entry = |item: &str, owner: &str| (item.to_string(), owner.to_string());
    assert_eq!(held(), entry("P0", "g0"));
    let placed = newest();
    assert_eq!(switch("P0", "P1", placed).unwrap(), "P1");
    assert_eq!(held(), entry("P1", "g0"));
    assert!(
        switch("P1", "P2", placed).is_err(),
        "changed since it was read"
    );
    assert_eq!(held(), entry("P1", "g0"));
    assert_eq!(switch("P1", "P2", newest()).unwrap(), "P2");
    assert_eq!(held(), entry("P2", "g1"));
    assert_eq!(read(&mut record, None, &all()).unwrap().position, position);
}
