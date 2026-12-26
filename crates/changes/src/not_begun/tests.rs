use super::*;

fn named(items: &[(&str, Option<u32>)]) -> BTreeMap<String, Option<u32>> {
    items.iter().map(|(i, d)| (i.to_string(), *d)).collect()
}

fn heads(items: &[(&str, u64)]) -> HashMap<String, u64> {
    items.iter().map(|(i, h)| (i.to_string(), *h)).collect()
}

/// Asked, database 1 does not answer; 0 and 2 answer what `held` says.
fn one_silent(held: [&[(&str, u64)]; 2]) -> impl Fn(u32) -> Result<HashMap<String, u64>, String> {
    let [zero, two] = held.map(heads);
    move |database| match database {
        0 => Ok(zero.clone()),
        1 => Err("no route to it".into()),
        _ => Ok(two.clone()),
    }
}

fn silent(items: &Answered) -> Vec<(&str, u32)> {
    let named = items.silent.iter();
    named.map(|(i, s)| (i.as_str(), s.database)).collect()
}

/// B's head in database 0 is where a move to 1 stopped it: taken, a reader
/// would answer from behind.
#[test]
fn a_silent_databases_items_are_named_and_a_head_a_move_left_elsewhere_is_not_theirs() {
    let named = named(&[("A", Some(0)), ("B", Some(1)), ("C", Some(2))]);
    let ask = one_silent([&[("A", 4), ("B", 7), ("C", 2), ("control", 9)], &[("C", 5)]]);
    let answered = heads_answering(&named, 3, ask).unwrap();
    assert_eq!(
        answered.heads,
        heads(&[("A", 4), ("C", 5), ("control", 9)]),
        "each answering database's, the furthest where a move left two"
    );
    assert_eq!(silent(&answered), [("B", 1)]);
    assert_eq!(&*answered.silent["B"].why, "no route to it");
}

#[test]
fn an_item_the_record_places_nowhere_yet_waits_unless_a_head_of_it_answered() {
    let named = named(&[("held", None), ("unseen", None)]);
    let answered = heads_answering(&named, 3, one_silent([&[("held", 1)], &[]])).unwrap();
    assert_eq!(answered.heads, heads(&[("held", 1)]));
    assert_eq!(silent(&answered), [("unseen", 1)]);
}

#[test]
fn control_waits_for_database_0_alone() {
    let ask = |database| match database {
        0 => Err("silent".into()),
        _ => Ok(heads(&[("control", 3), ("A", 1)])),
    };
    let answered = heads_answering(&named(&[("A", Some(1))]), 2, ask).unwrap();
    assert_eq!(answered.heads, heads(&[("A", 1)]));
    assert_eq!(silent(&answered), [("control", 0)]);
}

#[test]
fn every_database_silent_is_the_first_ones_failure() {
    let ask = |database: u32| Err(format!("{database} is silent"));
    let failed = heads_answering(&named(&[("A", Some(1))]), 2, ask).unwrap_err();
    assert_eq!(failed, "0 is silent");
}

fn left(items: &[(&str, u32)]) -> NotBegun {
    let left = NotBegun::new("lake");
    for (item, database) in items {
        let why = "no route to it".into();
        let silent = Silent {
            database: *database,
            why,
        };
        assert!(left.leave(item, &silent, || false));
    }
    left
}

/// The page past the head read is the begin's to say: let go before it, it
/// is heard by nobody again.
#[test]
fn an_item_is_begun_at_the_head_read_with_the_furthest_page_let_go_before() {
    let waiting = left(&[("A", 1), ("B", 1), ("C", 1), ("D", 2), ("E", 1)]);
    assert!(
        waiting.let_go("A", 6, || {})
            && waiting.let_go("A", 5, || {})
            && waiting.let_go("E", 2, || {})
    );
    assert!(!waiting.let_go("Z", 1, || {}), "an item begun is followed");
    // Read before 6 of A was committed; C and E had no head there, and E's
    // first page was let go.
    let still = Silent {
        database: 2,
        why: "still silent".into(),
    };
    let answered = Answered {
        heads: heads(&[("A", 4), ("B", 3)]),
        silent: [("D".to_string(), still)].into(),
    };
    let mut begun = Vec::new();
    assert_eq!(waiting.begin(&answered, |item| begun.push(item)), 1);
    let at = |item: &str, head, heard| Begun {
        item: item.into(),
        head,
        heard,
    };
    assert_eq!(
        begun,
        [at("A", 4, Some(6)), at("B", 3, None), at("E", 0, Some(2))]
    );
    assert_eq!(waiting.names(), ["D".to_string()].into());
    assert!(!waiting.let_go("A", 7, || {}) && !waiting.let_go("C", 1, || {}));
    assert!(waiting.refuses("A").is_none());
    let why = waiting.refuses("D").unwrap();
    assert!(why.starts_with("D is in database 2") && why.contains("still silent"));
}

#[test]
fn an_item_begun_is_not_left_again() {
    let waiting = NotBegun::new("lake");
    let silent = Silent {
        database: 1,
        why: "silent".into(),
    };
    assert!(!waiting.leave("A", &silent, || true));
    assert!(waiting.is_empty());
}
