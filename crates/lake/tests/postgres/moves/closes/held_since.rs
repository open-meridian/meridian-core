//! A source's latest versions are let go only where the range is served
//! elsewhere by the read of its row there, not by what was held before it:
//! that read's connection may look at a new timeline first.

use super::*;
use meridian_changes::timeline::Timeline;

/// A range moved back to database 0, which fails over to before its close
/// as the source's let-go begins: the connection the row is read on raises
/// the seat's items there and holds the range short of its close. Nothing
/// goes in the source its copy is made again from. Before, whether the
/// range was held was asked first, so it counted as served and they went.
#[test]
fn a_source_lets_nothing_go_once_a_look_holds_its_target_short() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let component = "lake-close-test-held-since";
    let (a, record, partition) = across_recorded("lake-held-since");
    let zero = Arc::new(
        PostgresStore::connect(&a.urls[0], 4)
            .unwrap()
            .with_groups(Groups::new(0, 2).unwrap())
            .retaking_as(component),
    );
    zero.take_over(&take_items_of(&record, 0, "lake-0"))
        .expect("its take raised");
    let mover = Mover::new(
        vec![Arc::clone(&zero), Arc::clone(&a.zeros[1])],
        zero.groups(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), mover_of(&record));
    let moved = |to| {
        let ended = mover.run(&partition, to, &Asked::default());
        assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    };
    moved(1);
    let held = latest_held(&a.urls[1], &partition);
    assert!(!held.is_empty());
    // Its first look finds its seat not taken again, so its next connection
    // looks, as one between two asks of the mover's does.
    let retakes = Arc::new(AtomicU64::new(0));
    meridian_changes::seat::retake_through(component, {
        let (record, retakes) = (record.to_string(), Arc::clone(&retakes));
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            if retakes.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err("the record is silent".into());
            }
            let by = take_items_of(&record, 0, "lake-0-again");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    points::arm("lake.copies.let-go", &partition, {
        let (url, of, zero) = (a.urls[0].to_string(), partition.clone(), Arc::clone(&zero));
        Arc::new(move |_: &str| -> Result<(), String> {
            back_at(&url, &of, head_of(&url, &of) - 1, "open");
            zero.known_by("another/00000001");
            let look = zero
                .follow_timeline()
                .map_err(|failed| failed.to_string())?;
            assert!(matches!(look, Timeline::NotRetaken(_)), "{look:?}");
            Ok(())
        })
    });
    moved(0);
    points::disarm("lake.copies.let-go", &partition);
    assert_eq!(retakes.load(Ordering::SeqCst), 2, "looked at while asked");
    assert_eq!(latest_held(&a.urls[1], &partition), held, "none let go");
}
