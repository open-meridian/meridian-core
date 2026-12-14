//! The `ownership` model's runs: M2 as written holds every invariant in
//! each scope, but for its named readings (`known_readings`); and each
//! planted variant is red on its own invariant in a scope where M2 as
//! written holds it.

use std::collections::BTreeSet;
use std::time::Instant;

use stateright::{Checker, HasDiscoveries, Model};

use super::*;

const NONE: Budget = Budget {
    takes: 0,
    crashes: 0,
    commits: 0,
    moves: 0,
    not_known: 0,
    db_silences: 0,
    ctl_silences: 0,
    ctl_failovers: 0,
    backups: 0,
    restores: 0,
    timelines: 0,
    shape_writes: 0,
};

/// The scopes run at PR hold about a million unique states each. With
/// `SIM_WIDE` set (NIGHT, or by hand), each runs at its wider budget.
fn wide() -> bool {
    std::env::var_os("SIM_WIDE").is_some()
}

fn scope(name: &'static str, shape_world: bool, pr: Budget, wide_budget: Budget) -> Scope {
    Scope {
        name,
        shape_world,
        epochs: 15,
        budget: if wide() { wide_budget } else { pr },
    }
}

/// Takeovers: a seat read and taken (won, refused, not known) by either
/// member at any time, and a crash.
fn failover() -> Scope {
    let pr = Budget {
        takes: 2,
        crashes: 1,
        commits: 2,
        not_known: 1,
        ..NONE
    };
    scope(
        "failover",
        false,
        pr,
        Budget {
            db_silences: 1,
            ctl_silences: 1,
            ..pr
        },
    )
}

/// A store and the control database silent and back, over a move.
fn silence() -> Scope {
    let pr = Budget {
        takes: 1,
        commits: 1,
        moves: 1,
        db_silences: 1,
        ctl_silences: 1,
        ..NONE
    };
    scope(
        "silence",
        false,
        pr,
        Budget {
            takes: 2,
            commits: 2,
            ..pr
        },
    )
}

/// One move (4.2) with a takeover, a crash and a not-known answer.
fn moving() -> Scope {
    let pr = Budget {
        takes: 1,
        crashes: 1,
        commits: 1,
        moves: 1,
        not_known: 1,
        ..NONE
    };
    scope(
        "move",
        false,
        pr,
        Budget {
            takes: 2,
            commits: 2,
            ..pr
        },
    )
}

/// The control database: a seat change answered not known, its failover
/// with the tail lost, the generation raise of 6.4, reconcile and the
/// re-takes (6.4; T21).
fn control() -> Scope {
    let pr = Budget {
        takes: 2,
        not_known: 1,
        ctl_failovers: 1,
        ..NONE
    };
    scope(
        "control",
        false,
        pr,
        Budget {
            commits: 1,
            crashes: 1,
            ..pr
        },
    )
}

/// As `control`, with a commit on either side of the raise (I9).
fn control_commit() -> Scope {
    let pr = Budget {
        takes: 1,
        commits: 1,
        not_known: 1,
        ctl_failovers: 1,
        ..NONE
    };
    scope(
        "control commit",
        false,
        pr,
        Budget {
            takes: 2,
            commits: 2,
            ..pr
        },
    )
}

/// A move whose change is lost with the control database's tail, then
/// the raise and reconcile (4.7 step 5's "a lost `moving` commit").
fn lost_move() -> Scope {
    let pr = Budget {
        takes: 1,
        moves: 1,
        not_known: 1,
        ctl_failovers: 1,
        ..NONE
    };
    scope(
        "lost move",
        false,
        pr,
        Budget {
            takes: 2,
            commits: 1,
            ..pr
        },
    )
}

/// A backup and a restore to it (4.7), with a commit on either side.
fn restore() -> Scope {
    let pr = Budget {
        takes: 1,
        commits: 1,
        backups: 1,
        restores: 1,
        ..NONE
    };
    scope(
        "restore",
        false,
        pr,
        Budget {
            takes: 2,
            commits: 2,
            moves: 1,
            ..pr
        },
    )
}

/// A backup and two restores to it (4.7; "a restore to before an earlier
/// restore", I3).
fn restore_twice() -> Scope {
    let pr = Budget {
        takes: 2,
        backups: 1,
        restores: 2,
        ..NONE
    };
    scope("restore twice", false, pr, Budget { commits: 1, ..pr })
}

/// A store database on a new timeline (4.6).
fn timeline() -> Scope {
    let pr = Budget {
        takes: 1,
        commits: 1,
        timelines: 1,
        ..NONE
    };
    scope(
        "timeline",
        false,
        pr,
        Budget {
            takes: 2,
            commits: 2,
            ..pr
        },
    )
}

/// From one writer group: a raise and a lowering or cancel, the moves the
/// new count calls for, and members restarted at either count (4.3).
fn shape() -> Scope {
    let pr = Budget {
        takes: 2,
        crashes: 2,
        moves: 1,
        shape_writes: 2,
        ..NONE
    };
    scope(
        "shape",
        true,
        pr,
        Budget {
            takes: 3,
            crashes: 3,
            commits: 1,
            ..pr
        },
    )
}

/// From one writer group, no target ever written: members restarted at
/// either count, a stale-count member refused (4.3 step 5, 6.6).
fn stale() -> Scope {
    let pr = Budget {
        takes: 2,
        crashes: 2,
        commits: 1,
        ..NONE
    };
    scope(
        "stale",
        true,
        pr,
        Budget {
            takes: 3,
            crashes: 3,
            commits: 2,
            ..pr
        },
    )
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(2, |n| n.get())
}

/// M2 as written in `scope`: no invariant broken on any interleaving.
fn holds(scope: Scope) {
    let start = Instant::now();
    let checker = Ownership {
        design: Design::Record,
        scope,
    }
    .checker()
    .threads(threads())
    .finish_when(HasDiscoveries::AnyFailures)
    .spawn_bfs()
    .join();
    eprintln!(
        "ownership Record, {}: {} states ({} unique), depth {}, {:.1?}",
        scope.name,
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed()
    );
    checker.assert_properties();
}

/// M2 as written in `scope`, where its own text, read literally, breaks
/// each named property: every other invariant holds on every
/// interleaving, and each named one is red, its trace printed. Not
/// silenced: the day M2 changes so that one holds, this test fails and its
/// reading is struck.
fn known_readings(scope: Scope, readings: &[(&'static str, &str)]) {
    let start = Instant::now();
    let checker = Ownership {
        design: Design::Record,
        scope,
    }
    .checker()
    .threads(threads())
    .spawn_bfs()
    .join();
    eprintln!(
        "ownership Record, {}: {} states ({} unique), depth {}, {:.1?}",
        scope.name,
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed()
    );
    let mut found = checker.discoveries();
    for &(property, reading) in readings {
        let path = found.remove(property).unwrap_or_else(|| {
            panic!(
                "{property} holds in {}: strike the reading ({reading})",
                scope.name
            )
        });
        eprintln!(
            "known reading, {property} ({reading}): {}",
            trace(path.into_actions())
        );
    }
    let others: Vec<_> = found
        .into_iter()
        .map(|(name, path)| format!("{name}: {}", trace(path.into_actions())))
        .collect();
    assert!(
        others.is_empty(),
        "M2 as written red in {}:\n{}",
        scope.name,
        others.join("\n")
    );
}

fn trace(actions: Vec<Action>) -> String {
    actions
        .iter()
        .map(|a| format!("{a:?}"))
        .collect::<Vec<_>>()
        .join(" -> ")
}

#[test]
fn record_failover() {
    holds(failover());
}

#[test]
fn record_silence() {
    holds(silence());
}

#[test]
fn record_move() {
    holds(moving());
}

#[test]
fn record_control() {
    holds(control());
}

#[test]
fn record_lost_move() {
    holds(lost_move());
}

/// I9 read literally is red on M2's own 6.4: the raise stamps nothing, so
/// an old-generation holder commits on until its head is raised.
#[test]
fn record_control_commit_with_the_i9_reading() {
    known_readings(
        control_commit(),
        &[(
            "I9 the generation",
            "M2 6.4 raises the generation and stamps nothing (4.7 step 3a); 4.7 step 4's refusal rests on the stamp",
        )],
    );
}

#[test]
fn record_restore() {
    holds(restore());
}

#[test]
fn record_restore_twice() {
    holds(restore_twice());
}

#[test]
fn record_timeline() {
    holds(timeline());
}

/// Two readings of 4.3, each red read literally. I5: a member at the
/// target counts takes a seat of the target shape (step 5), the rollback
/// writes the old counts as the new target (step 3), and the member owns
/// that seat's items at counts neither current nor target until the
/// rollout replaces it (6.6). I8: a lowering (step 8) written after the
/// group that goes was handed an item, its last current-count member
/// restarted at the target counts: no member may take that group's seat
/// (step 5), so the item's head is never opened again.
#[test]
fn record_shape_with_the_i5_and_i8_readings() {
    known_readings(
        shape(),
        &[
            (
                "I5 shape order",
                "a cancel (4.3 step 3) leaves a target-count member holding a seat it took (step 5)",
            ),
            (
                "I8 every move ends",
                "a lowering (4.3 step 8) with no current-count member left for the group that goes (step 5)",
            ),
        ],
    );
}

#[test]
fn record_stale() {
    holds(stale());
}

/// A planted variant, run until it breaks `invariant`.
fn planted(design: Design, scope: Scope, invariant: &'static str) {
    let start = Instant::now();
    let checker = Ownership { design, scope }
        .checker()
        .threads(threads())
        .finish_when(HasDiscoveries::AnyOf(BTreeSet::from([invariant])))
        .spawn_bfs()
        .join();
    let found = checker.discovery(invariant);
    eprintln!(
        "ownership {design:?}, {}: {} after {} states, {:.1?}",
        scope.name,
        if found.is_some() { "red" } else { "GREEN" },
        checker.unique_state_count(),
        start.elapsed()
    );
    let path =
        found.unwrap_or_else(|| panic!("{design:?} not red on {invariant} in {}", scope.name));
    eprintln!("{}", trace(path.into_actions()));
}

#[test]
fn cached_max_is_red() {
    planted(Design::CachedMax, moving(), "I2 no stale write");
}

#[test]
fn a_store_minting_its_own_epoch_is_red() {
    planted(Design::StoreMints, timeline(), "I3 no token twice");
}

#[test]
fn a_generation_from_the_restored_record_alone_is_red() {
    planted(Design::FloorIgnored, restore_twice(), "I3 no token twice");
}

#[test]
fn no_generation_raise_after_a_lost_tail_is_red() {
    planted(Design::NoGenerationRaise, control(), "I3 no token twice");
}

#[test]
fn no_generation_at_all_is_red() {
    planted(Design::NoGeneration, restore(), "I9 the generation");
}

#[test]
fn held_apart_and_newer_are_red() {
    planted(Design::CountTakes, stale(), "I5 shape order");
}

#[test]
fn the_lazy_raise_is_red() {
    planted(Design::Lazy, failover(), "E2 no stale fold");
}

#[test]
fn no_held_state_check_is_red() {
    planted(Design::NoHeldCheck, failover(), "E2 no stale fold");
}

#[test]
fn the_pointer_first_switch_is_red() {
    planted(Design::PointerFirst, moving(), "I1 one owner");
}

#[test]
fn the_target_first_switch_is_red() {
    planted(Design::TargetFirst, moving(), "I8 every move ends");
}

#[test]
fn a_lost_moving_commit_served_without_reconcile_is_red() {
    planted(Design::NoReconcile, lost_move(), "I10 reconcile");
    planted(Design::NoReconcile, lost_move(), "I8 every move ends");
}
