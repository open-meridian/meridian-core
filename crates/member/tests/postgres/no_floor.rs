//! A deployment that keeps no generation floor (a compose file's), over the
//! real record.

use meridian_changes::seat::Seat;
use meridian_member::floor::Look;
use meridian_member::record::Seats;

use super::floor::{as_a_member, generation_and_cause, plant_named, record_at, seeded};

fn seats(url: &str, store: &str, look: Look) -> Seats {
    let url = url.to_string();
    Seats::through(
        Seat {
            store: store.into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string()),
        look,
    )
}

/// The conductor raises once for the identity it starts on, and a start
/// after raises nothing: the record says it is answered, with no floor to
/// list it. A store waits for that raise, then takes its seat. A new
/// timeline is raised for once more.
#[test]
fn with_no_floor_the_conductor_raises_once_and_a_store_waits_for_it() {
    let url = record_at("no_floor");
    plant_named(&url, None);
    seeded(&url, "conductor", 1);
    seeded(&url, "bor", 1);
    let store = seats(&url, "bor", Look::waiting());
    let early = as_a_member(|| store.take("bor-1_1", "start")).expect_err("no raise yet");
    assert!(early.not_yet() || !early.refused(), "{early:?}");
    assert_eq!(generation_and_cause(&url), (1, None));

    // Its own identity: the one a store's session is compared to.
    let own = || Look::keeping_none(&url).unwrap();
    for start in ["conductor-1_1", "conductor-1_2"] {
        as_a_member(|| seats(&url, "conductor", own()).take(start, "start")).unwrap();
        let first = Some("control-first-identity".to_string());
        assert_eq!(generation_and_cause(&url), (2, first), "{start}");
    }
    as_a_member(|| store.take("bor-1_1", "start")).unwrap();
}

/// A record already raised, met on another timeline.
#[test]
fn with_no_floor_a_new_control_timeline_is_raised_for() {
    let url = record_at("no_floor_timeline");
    plant_named(&url, None);
    seeded(&url, "conductor", 1);
    let own = Look::keeping_none(&url).unwrap();
    as_a_member(|| seats(&url, "conductor", own).take("conductor-1_1", "start")).unwrap();
    plant_named(&url, Some("1/00000001"));
    let own = Look::keeping_none(&url).unwrap();
    as_a_member(|| seats(&url, "conductor", own).take("conductor-1_2", "start")).unwrap();
    let raised = Some("control-timeline".to_string());
    assert_eq!(generation_and_cause(&url), (3, raised));

    // In recovery there is no identity to answer.
    let unnamed = Look::keeping_none(&url)
        .unwrap()
        .reading_identity(|_| Ok(String::new()));
    let refused = as_a_member(|| seats(&url, "conductor", unnamed).take("conductor-1_3", "start"));
    assert!(refused.is_err());
}

/// A database made before the record was kept there holds no seat of its
/// stores: refused by name, saying what to run. Seeded, it is not.
#[test]
fn with_no_floor_a_database_made_before_the_record_is_refused_by_name() {
    let url = record_at("no_floor_before");
    let bor = seats(&url, "bor", Look::waiting());
    let said = bor.seeded_where_no_floor_is_kept().expect_err("no seat");
    assert!(
        said.contains("no seat of bor") && said.contains("docker compose down -v"),
        "{said}"
    );
    seeded(&url, "bor", 1);
    assert_eq!(bor.seeded_where_no_floor_is_kept(), Ok(()));
    // A record that doesn't answer is waited for by the take.
    let away = seats("postgres://127.0.0.1:1/none", "bor", Look::waiting());
    assert_eq!(away.seeded_where_no_floor_is_kept(), Ok(()));
}
