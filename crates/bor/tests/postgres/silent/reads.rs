//! Reads naming one account, answered while a database that is not the
//! account's is silent (M2 6.2: items in other databases are served; DL
//! 2026-12-25 01:49).

use super::super::crossed::one::reads_of_one;
use super::*;

/// A partition of group 1's the record places in database 0, database 1 --
/// its owner's home -- silent: each read naming its account is answered
/// within the bound, by either group's member, no database but the one the
/// record names asked for it.
#[test]
fn each_read_naming_an_account_is_answered_while_another_database_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let late = runtime.block_on(async {
        let (h, _swept, account) = beside_a_silent_database("ACC-SILENT-R").await;
        let mut late = Vec::new();
        for (who, member) in [("its owner's", &h.one), ("the other group's", &h.zero)] {
            for (name, read) in reads_of_one() {
                let (spread, account) = (Arc::clone(&member.1), account.clone());
                let began = Instant::now();
                let answered = tokio::time::timeout(
                    SERVED_WITHIN,
                    tokio::task::spawn_blocking(move || read(spread.as_ref(), &account)),
                )
                .await;
                if !matches!(&answered, Ok(Ok(Ok(given))) if *given > 0) {
                    let took = began.elapsed();
                    late.push(format!("{name} by {who} member, {took:?}: {answered:?}"));
                    break;
                }
            }
        }
        late
    });
    runtime.shutdown_background();
    assert!(late.is_empty(), "{late:?}");
}

/// The book of [`an_item_in_the_first_database_is_served_while_its_owners_home_is_silent`]:
/// an account in group 1's partition in database 0, written once, and
/// database 1 fallen silent since.
pub(super) async fn beside_a_silent_database(
    tag: &str,
) -> (std::mem::ManuallyDrop<TwoDatabases>, Swept, String) {
    let away = partition_of(1, 0);
    let silence = Arc::new(Silence::before(&url()));
    // Never dropped: each store's pool would wait for its silent sessions.
    let h = std::mem::ManuallyDrop::new(blocking({
        let placed = [(away.clone(), 0)];
        let silence = Arc::clone(&silence);
        move || {
            databases_reached(2, None, &placed, &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let swept = Swept::after(&h);
    assert_eq!(h.one.1.of(&away), 0);
    let account = accounts_in(tag, &away, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &account, "before", SERVED_WITHIN)
        .await
        .unwrap();
    silence.falls();
    (h, swept, account)
}
