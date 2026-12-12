//! The suite's tests share one database and run at once, each in a process
//! of its own. A `store()` that migrated in every test applied the schema's
//! files again while another test wrote. Migration 0011 alters `instrument`
//! and then `instrument_replacement` in one transaction; a merge locks
//! `instrument_replacement` and then updates `instrument`. Each held the
//! table the other waited on, and Postgres ended one of them (40P01, the
//! instrument suite at 3a1c8737). `store()` migrates once in a run of the
//! suite (`meridian_changes::scratch::migrate_once`).

use super::{entry, minted, store};
use meridian_instrument::store::{MergeWrite, Store};

/// Each thread's rounds: enough that a migration in every `store()` meets a
/// merge.
const ROUNDS: usize = 30;

#[test]
fn a_write_never_meets_another_tests_migration() {
    let held = store();
    let (kept, gone) = (minted(&held, "KEEP"), minted(&held, "GONE"));
    // Refused at its versions, so it writes nothing, after taking the
    // replacement's lock and updating the records' table as any merge does.
    let refused = || MergeWrite {
        stays: kept.clone(),
        stays_expected: 7,
        stays_entry: entry(&kept.instrument_id, 8, "merge"),
        merged: gone.clone(),
        merged_expected: 7,
        merged_entry: entry(&gone.instrument_id, 8, "merged-into"),
        replaced_at_ns: 300,
    };
    std::thread::scope(|threads| {
        for _ in 0..3 {
            threads.spawn(|| {
                for _ in 0..ROUNDS {
                    drop(store());
                }
            });
            threads.spawn(|| {
                let store = store();
                for _ in 0..ROUNDS * 10 {
                    assert!(!store.write_merge(refused()).unwrap());
                }
            });
        }
    });
}
