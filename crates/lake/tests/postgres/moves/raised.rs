//! What a writer's take leaves of the heads a test's lake was seeded with:
//! each raised to its row's token in the ownership record (M2 4.1 step 2).
//! A move lets go of no source held below it (4.2 step 2).

use std::cell::RefCell;

use super::*;

thread_local! {
    /// The lake databases this test made, each by its number in its lake.
    /// Their addresses alone: a database is dropped with its test's own.
    static MADE: RefCell<Vec<(u32, String)>> = const { RefCell::new(Vec::new()) };
}

/// `url`, made as database `database` of this test's lake.
pub(in super::super) fn made(database: usize, url: Scratch) -> Scratch {
    MADE.with_borrow_mut(|made| made.push((database as u32, url.to_string())));
    url
}

/// Each head of this test's lakes below its row's token in `record` raised
/// to it as a take does, in the database the row names, open or let go still:
/// one of writer group `taker`'s, whose seat was just taken, and one no take
/// has ever raised, its group's writer having taken over in the record since.
/// An open one naming another group, or short of its last move's close, is
/// passed by. No trigger a test watches its rows with sees it.
pub(super) fn raised(record: &str, taker: Option<u32>) {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let listed = assignment::list(&mut client, "lake", None).unwrap();
    MADE.with_borrow(|made| {
        for (database, url) in made {
            let Ok(mut lake) = postgres::Client::connect(url, postgres::NoTls) else {
                continue;
            };
            // One dropped since, the database or its schema, has no head.
            let there = lake.query_one("SELECT to_regclass('lake_partition') IS NOT NULL", &[]);
            if !there.unwrap().get::<_, bool>(0) {
                continue;
            }
            lake.batch_execute("SET session_replication_role = replica")
                .unwrap();
            for held in &listed.items {
                let row = &held.assigned;
                if row.database != Some(*database) {
                    continue;
                }
                lake.execute(
                    "UPDATE lake_partition SET generation = $2, epoch = $3
                      WHERE dataset = $1 AND closed_at IS NULL
                        AND (generation, epoch) < ($2, $3)
                        AND (generation = 0 OR $4)
                        AND (state = 'let-go'
                             OR coalesce(writer_group, $5) = $5 AND head >= $6)",
                    &[
                        &held.item,
                        &(row.token.generation as i32),
                        &(row.token.epoch as i64),
                        &(Some(row.writer_group) == taker),
                        &(row.writer_group as i32),
                        &(row.closed_sequence.unwrap_or(0) as i64),
                    ],
                )
                .unwrap();
            }
        }
    });
}

/// Group 0's seat taken in the record by `holder`, once, and answered at
/// each ask, the lake's writer groups `writer_groups` in all; the heads that
/// take raises raised.
pub(super) fn taken_of(
    record: &Scratch,
    holder: &str,
    writer_groups: u32,
) -> Arc<assignment::Seated> {
    let seated = seat_of(record, holder, writer_groups);
    raised(record, Some(0));
    seated
}

/// [`taken_of`], no head raised but those no take ever has: for a test that
/// sets its heads by hand.
pub(super) fn seat_of(
    record: &Scratch,
    holder: &str,
    writer_groups: u32,
) -> Arc<assignment::Seated> {
    let open = opener(record);
    let seat = Seat {
        store: "lake".into(),
        writer_group: 0,
        writer_groups,
    };
    let token = meridian_changes::seat::take(&*open, &seat, holder, "a test's mover").unwrap();
    raised(record, None);
    let holder = holder.to_string();
    Arc::new(move || {
        Some(assignment::Mover {
            holder: holder.clone(),
            seat: token,
        })
    })
}
