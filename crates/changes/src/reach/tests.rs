use super::*;
use crate::not_begun::Answered;

fn silent(database: u32) -> Silent {
    Silent {
        database,
        why: "no route to it".into(),
    }
}

/// A record followed, with nothing past the count.
fn followed() -> Reach {
    let reach = Reach::new("lake");
    *reach.out.write().unwrap() = Some(Arc::new(Out {
        store: "lake",
        ..Out::default()
    }));
    reach
}

#[test]
fn what_a_reader_has_not_begun_is_refused_by_name_until_it_is() {
    let reach = followed();
    let left = Arc::new(NotBegun::new("lake"));
    reach.refuse_not_begun(Arc::clone(&left));
    assert!(reach.known().unwrap().is_empty());
    left.leave("quotes/0", &silent(1), || false);
    left.leave("quotes/1", &silent(1), || false);

    let out = reach.known().unwrap();
    assert_eq!(out.len(), 2);
    let why = out.refuses("quotes/0").expect("refused");
    assert!(why.contains("quotes/0 is in database 1") && why.contains("no route to it"));
    assert!(why.ends_with("ask again"), "{why}");
    assert!(out.refuses("trades/0").is_none());
    let several = out
        .refuses_among(|item| item.starts_with("quotes"))
        .unwrap();
    assert!(several.contains("quotes/0") && several.contains("1 more"));
    assert!(out.refuses_among(|item| item == "trades/0").is_none());

    // Begun: nothing is refused, and what was read before is one moment's.
    left.begin(&Answered::default(), |_| {});
    assert!(reach.known().unwrap().is_empty());
    assert_eq!(out.len(), 2);
}

/// A writer's, and a store's of one database: nothing left to begin, and
/// the record's own answer is given as it was.
#[test]
fn a_member_that_begins_everything_as_it_starts_reaches_what_it_did() {
    let reach = followed();
    let held = reach.out.read().unwrap().clone().unwrap();
    assert!(Arc::ptr_eq(&reach.known().unwrap(), &held));
    reach.refuse_not_begun(Arc::new(NotBegun::new("lake")));
    assert!(Arc::ptr_eq(&reach.known().unwrap(), &held));
}

#[test]
fn a_record_never_read_names_nothing() {
    assert!(Reach::new("lake").named().is_none());
}
