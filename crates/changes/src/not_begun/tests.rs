use super::*;

fn named(items: &[(&str, Option<u32>)]) -> BTreeMap<String, Option<u32>> {
    items.iter().map(|(i, d)| (i.to_string(), *d)).collect()
}

fn heads(items: &[(&str, u64)]) -> HashMap<String, Head> {
    let heads = items.iter().map(|(i, h)| (i.to_string(), (*h).into()));
    heads.collect()
}

/// Asked, database 1 does not answer; 0 and 2 answer what `held` says.
fn one_silent(
    held: [&[(&str, u64)]; 2],
) -> impl Fn(u32) -> Result<HashMap<String, Head>, Withheld> {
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
        heads(&[("A", 4), ("C", 5)]),
        "each answering database's, the furthest where a move left two"
    );
    assert_eq!(answered.control, Some(9.into()), "said apart from the rest");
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
    assert_eq!(answered.control, None, "not database 1's");
}

#[test]
fn every_database_silent_is_the_first_ones_failure() {
    let ask = |database: u32| Err(format!("{database} is silent").into());
    let failed = heads_answering::<u64>(&named(&[("A", Some(1))]), 2, ask).unwrap_err();
    assert_eq!(failed.why, "0 is silent");
    assert_eq!(failed.unheard, Some([0, 1].into()));
}

/// Each of the two silent says whether the other was asked before its own
/// wait ran out: asked one after another, the first never hears of it.
#[test]
fn two_silent_databases_of_three_cost_one_wait() {
    let asked = (Mutex::new(0), std::sync::Condvar::new());
    let ask = |database| {
        if database == 0 {
            return Ok(heads(&[("A", 4)]));
        }
        *asked.0.lock().unwrap() += 1;
        asked.1.notify_all();
        let waited = std::time::Duration::from_secs(2);
        let both = asked.0.lock().unwrap();
        let (_both, waited) = (asked.1)
            .wait_timeout_while(both, waited, |both| *both < 2)
            .unwrap();
        Err(Withheld::Silent(match waited.timed_out() {
            true => "asked alone".into(),
            false => format!("{database} asked beside the other"),
        }))
    };
    let named = named(&[("B", Some(1)), ("C", Some(2))]);
    let answered = heads_answering(&named, 3, ask).unwrap();
    assert_eq!(answered.heads, heads(&[("A", 4)]));
    let why = |item: &str| answered.silent[item].why.to_string();
    assert_eq!(
        [why("B"), why("C")],
        ["1 asked beside the other", "2 asked beside the other"]
    );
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
        unheard: [1].into(),
        heads: heads(&[("A", 4), ("B", 3)]),
        silent: [("D".to_string(), still)].into(),
        control: None,
    };
    let mut begun = Vec::new();
    assert_eq!(waiting.begin(&answered, |item| begun.push(item)), 1);
    let at = |item: &str, head: u64, heard| Begun {
        item: item.into(),
        head: head.into(),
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

/// Two databases' heads of one item: the later token's, whatever its sequence.
#[test]
fn an_item_in_two_databases_is_at_the_head_of_the_later_token() {
    let at = |generation, epoch, sequence| Head {
        generation,
        epoch,
        sequence,
    };
    let answered = heads_answering(&named(&[("A", Some(1))]), 2, |database| {
        let head = [at(1, 5, 100), at(2, 5, 90)][database as usize];
        Ok([("A".to_string(), head)].into())
    });
    assert_eq!(answered.unwrap().heads["A"], at(2, 5, 90));
}
