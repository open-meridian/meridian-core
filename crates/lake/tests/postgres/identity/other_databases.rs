//! A seat taken again for one of the lake's databases, and what that take
//! is in the seat's other databases (M2 4.6): held there from the moment
//! the record answers it, and raised at each one's own next look.

use super::*;
use meridian_changes::assignment::{Assigned, ItemToken};

/// Group 1's two ranges as a take at `epoch` answers them: `idle` in
/// database 0, `written` in database 1, the group's home.
fn items(epoch: u64, idle: &str, written: &str) -> Vec<ItemToken> {
    [(idle, 0), (written, 1)]
        .into_iter()
        .map(|(item, database)| ItemToken {
            item: item.to_string(),
            assigned: Assigned {
                writer_group: 1,
                moving_to: None,
                token: at(epoch),
                database: Some(database),
                closed_sequence: None,
                item_epoch: None,
            },
        })
        .collect()
}

/// PR 261 (decisions of 2026-12-25): writer group 1 of two holds a range it
/// writes in database 1 and one it leaves idle in database 0. Database 1
/// fails over, and the member's own look there takes the seat again. The
/// take is handed to database 0's store, which raises it at its own next
/// look: when that comes is not promised, so not asserted. By the idle
/// range's first write its head is raised, the write commits under the new
/// token, and nothing commits in database 0 under the old one after the
/// re-take. Without the hand-over, that write commits at the old epoch.
#[test]
fn an_idle_range_in_another_database_is_raised_at_its_first_write_after_a_re_take() {
    let component = "lake-identity-other-databases";
    clocked();
    let urls = databases(2);
    // A pool of one each: the store whose database fails over looks on the
    // connection it holds (`seated`).
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            Arc::new(
                PostgresStore::connect(url, 1)
                    .unwrap()
                    .with_groups(Groups::new(1, 2).unwrap())
                    .with_databases(2)
                    .in_database(d as u32)
                    .retaking_as(component),
            )
        })
        .collect();
    let spread = meridian_lake::spread::Spread::new(stores.clone(), Groups::new(1, 2).unwrap());
    let (idle, written) = (dataset_of(1, 2), dataset_of(1, 2));
    // The seat's first take, raised in both databases; each range written
    // once where the record places it, and each store's look settled.
    let first = meridian_changes::TookOver {
        items: items(41, &idle, &written),
        ..token(41)
    };
    meridian_lake::Store::take_over(&spread, &first).expect("the first take, raised in both");
    write(&stores[0], &idle, "before").unwrap();
    write(&stores[1], &written, "before").unwrap();
    for store in &stores {
        store.follow_timeline().unwrap();
    }
    let (mut zero, mut one) = (session(&urls[0]), session(&urls[1]));
    assert_eq!(
        (epoch_of(&mut zero, &idle), epoch_of(&mut one, &written)),
        (41, 41)
    );
    let old = "SELECT count(*) FROM lake_row WHERE epoch = 41";
    let before = number(&mut zero, old);
    assert_eq!(before, 1, "the idle range's one row, from before");

    // Database 1 on a new timeline, and the seat taken again by its own
    // store's look: never by the spread, which raises every database.
    let retaken = Arc::new(AtomicU64::new(0));
    meridian_changes::seat::retake_through(component, {
        let (idle, written, retaken) = (idle.clone(), written.clone(), Arc::clone(&retaken));
        let retake: Arc<Retake> = Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            retaken.fetch_add(1, Ordering::SeqCst);
            Ok(Taken {
                token: at(60),
                items: items(60, &idle, &written),
            })
        });
        retake
    });
    failed_over(&stores[1], &mut one);
    assert_eq!(stores[1].follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(
        epoch_of(&mut one, &written),
        60,
        "raised where it failed over"
    );

    // The idle range's first write: its head raised first, the row under
    // the new token.
    write(&stores[0], &idle, "after").expect("served under the re-take");
    assert_eq!(
        epoch_of(&mut zero, &idle),
        60,
        "the idle range's head raised to the re-take by its first write"
    );
    let row = "SELECT epoch FROM lake_row WHERE row_key = 'after'";
    assert_eq!(
        number(&mut zero, row),
        60,
        "the first write in database 0 after the re-take, under the new token"
    );
    assert_eq!(
        number(&mut zero, old),
        before,
        "a commit in database 0 under the old token after the re-take"
    );
    assert_eq!(
        retaken.load(Ordering::SeqCst),
        1,
        "the seat taken again once"
    );
    assert!(!meridian_changes::fenced_seen());
}
