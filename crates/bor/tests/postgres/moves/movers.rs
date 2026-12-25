//! The movers the tests of a move run: over a book's stores, through the
//! ownership record, at group 0's seat.

use super::*;

/// A mover over `stores` through `record`, at `seat`, its groups `groups`,
/// started as a member starts: its take of the seat raised first (M2 4.1
/// step 2).
pub(in super::super) fn mover_over(
    stores: Vec<Arc<PostgresStore>>,
    groups: Groups,
    record: &Scratch,
    seat: assignment::Mover,
) -> Mover {
    take_raised(&stores, record, &seat);
    mover_unraised(stores, groups, record, seat)
}

/// The take `seat` was taken by, raised in each of `stores` where the
/// record names an item of its group whose head there, open or moving, is
/// below the row's token: a store just seeded, or a take since.
pub(crate) fn take_raised(
    stores: &[Arc<PostgresStore>],
    record: &Scratch,
    seat: &assignment::Mover,
) {
    let mine = stores[0].groups().mine();
    let mut client = opener(record)().unwrap();
    let items = assignment::list(&mut client, "bor", Some(mine))
        .unwrap()
        .items;
    let by = meridian_changes::TookOver {
        member: seat.holder.clone(),
        token: Some(seat.seat),
        items: items.clone(),
        ..meridian_changes::TookOver::unnamed("a test's mover")
    };
    for (d, store) in stores.iter().enumerate() {
        // A database the record names for none is not asked: it may be silent.
        let named = |held: &&meridian_changes::assignment::ItemToken| {
            held.assigned.database == Some(d as u32)
        };
        let here: Vec<_> = items.iter().filter(named).collect();
        let heads = match here.is_empty() {
            true => continue,
            false => store.heads_held().unwrap(),
        };
        let below = here.iter().any(|held| {
            let row = &held.assigned;
            heads.get(&held.item).is_some_and(|head| {
                head.token < row.token && (!head.let_go || row.moving_to.is_some())
            })
        });
        if below {
            store.take_over(&by).expect("its take raised");
        }
    }
}

/// [`mover_over`], the take of its seat not raised yet.
pub(super) fn mover_unraised(
    stores: Vec<Arc<PostgresStore>>,
    groups: Groups,
    record: &Scratch,
    seat: assignment::Mover,
) -> Mover {
    Mover::new(
        stores,
        groups,
        Settings {
            switch: std::time::Duration::from_secs(2),
            ..Default::default()
        },
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(opener(record), fixed(seat))
}
