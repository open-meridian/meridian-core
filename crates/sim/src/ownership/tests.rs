//! The `ownership` model's runs: M2 with every amendment under review
//! holds every invariant in each scope; M2 without one amendment is red on
//! that reading's invariant, its trace showing the reading's actions; and
//! each planted variant is red on its own invariant in a scope where M2
//! holds it.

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
    lapses: 0,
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
        honest_lease: false,
        within_db: false,
        shared_db: false,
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
        commits: 1,
        not_known: 1,
        ctl_failovers: 1,
        ..NONE
    };
    scope(
        "control",
        false,
        pr,
        Budget {
            commits: 2,
            crashes: 1,
            ..pr
        },
    )
}

/// Two control-database failovers: the 6.4 raise answered not known and
/// lost with the second's tail, then raised again (open line 10.3).
fn control_twice() -> Scope {
    let pr = Budget {
        takes: 1,
        commits: 1,
        not_known: 2,
        ctl_failovers: 2,
        ..NONE
    };
    scope("control twice", false, pr, Budget { takes: 2, ..pr })
}

/// As `control twice`, with a second take and no commit: a seat taken
/// under a raise that is then lost, and taken again by the other member.
fn retake_after_a_lost_raise() -> Scope {
    Scope {
        name: "retake after a lost raise",
        budget: Budget {
            takes: 2,
            commits: 0,
            ..control_twice().budget
        },
        ..one_group(control_twice())
    }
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
    // Its commit is in the wide budget only: one at PR makes it 10.2M
    // unique states, 45 s on 12 threads (review finding 13).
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

/// A backup and a restore to it (4.7), with a commit on either side and a
/// move (its target's step-3 head stamped).
fn restore() -> Scope {
    let pr = Budget {
        commits: 1,
        moves: 1,
        backups: 1,
        restores: 1,
        ..NONE
    };
    scope(
        "restore",
        false,
        pr,
        Budget {
            takes: 1,
            commits: 2,
            ..pr
        },
    )
}

/// Review finding 7: the record and each store database backed up by
/// separate steps, so a restore can leave them disagreeing; reconcile then
/// names an item (a witness, not an invariant: it is found, or this fails).
#[test]
fn a_restore_can_leave_a_mismatch() {
    let witness = "witness: reconcile names after a restore";
    let checker = run(Design::Record, restore(), Amend::all(), Some(witness));
    let path = checker
        .discovery(witness)
        .unwrap_or_else(|| panic!("no restore in {} leaves a mismatch", restore().name));
    eprintln!("{witness}: {}", trace(&path.into_actions()));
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

/// `timeline` with a second take and commit: a seat re-taken after the new
/// timeline, and a commit on either side of it (review finding 8).
fn timeline_retake() -> Scope {
    Scope {
        name: "timeline, a re-take",
        budget: Budget {
            takes: 2,
            commits: 2,
            ..timeline().budget
        },
        ..timeline()
    }
}

/// From one writer group: a raise and a lowering or cancel, the moves the
/// new count calls for, and members restarted at either count (4.3).
fn shape() -> Scope {
    let pr = Budget {
        takes: 2,
        crashes: 2,
        commits: 1,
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
            commits: 2,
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

/// `s` with every move within its database (review finding 11): the source's
/// head is the target's, so only A5's group and epoch see a lost switch.
fn one_db(s: Scope) -> Scope {
    Scope {
        name: Box::leak(format!("{}, one database", s.name).into_boxed_str()),
        within_db: true,
        ..s
    }
}

/// `s` from one writer group. Under A8 a member takes only its own
/// group's seat, so a takeover by the other member (a standby) needs one
/// group: the variants whose fault is a takeover run here.
fn one_group(s: Scope) -> Scope {
    Scope {
        name: Box::leak(format!("{}, one group", s.name).into_boxed_str()),
        shape_world: true,
        ..s
    }
}

/// `s` with both items in database 0 from the start: one group's two
/// items share a database (the lazy raise's two-partition act, E5).
fn shared(s: Scope) -> Scope {
    Scope {
        name: Box::leak(format!("{}, items in one database", s.name).into_boxed_str()),
        shared_db: true,
        ..s
    }
}

/// `shape` with a third restart: under A8 each member restarts to its own
/// group's seat, so a lowering after a raise needs three (A3's reading).
fn shape_three_restarts() -> Scope {
    Scope {
        name: "shape, three restarts",
        budget: Budget {
            crashes: 3,
            ..shape().budget
        },
        ..shape()
    }
}

/// An honest Lease (A4): from one writer group, a seat taken only under a
/// grant, and a grant only after a lapse or a crash.
fn lapse() -> Scope {
    let pr = Budget {
        takes: 2,
        crashes: 1,
        commits: 1,
        lapses: 1,
        ..NONE
    };
    Scope {
        honest_lease: true,
        ..scope("lapse", true, pr, Budget { lapses: 2, ..pr })
    }
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(2, |n| n.get())
}

/// One breadth-first run, to the end or until `until` is found.
fn run(
    design: Design,
    scope: Scope,
    amends: u16,
    until: Option<&'static str>,
) -> impl Checker<Ownership> {
    let start = Instant::now();
    let checker = Ownership {
        design,
        scope,
        amends,
    }
    .checker()
    .threads(threads());
    let checker = match until {
        Some(p) => checker.finish_when(HasDiscoveries::AnyOf(BTreeSet::from([p]))),
        None => checker.finish_when(HasDiscoveries::AnyFailures),
    }
    .spawn_bfs()
    .join();
    eprintln!(
        "ownership {design:?} amends {amends:#010b}, {}: {} states ({} unique), depth {}, {:.1?}",
        scope.name,
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed()
    );
    checker
}

/// M2 in `scope`, with every amendment under review: no invariant broken
/// on any interleaving. Each invariant is checked whole; no reading
/// removes one.
fn holds(scope: Scope) {
    holds_as(Design::Record, scope);
}

/// As [`holds`], for `design`.
fn holds_as(design: Design, scope: Scope) {
    let checker = run(design, scope, Amend::all(), None);
    let found: Vec<_> = checker
        .discoveries()
        .into_iter()
        .filter(|(name, _)| !name.starts_with("witness"))
        .map(|(name, path)| format!("{name}: {}", trace(&path.into_actions())))
        .collect();
    assert!(
        found.is_empty(),
        "{design:?} red in {}:\n{}",
        scope.name,
        found.join("\n")
    );
}

/// A reading: M2 with every amendment but `amend` is red on `property` in
/// `scope`, and the red trace (returned) holds `shows` in order (each the
/// start of an action's name). The day M2 changes so that it holds, this
/// test fails and its reading is struck.
fn reading(scope: Scope, amend: Amend, property: &'static str, shows: &[&str]) -> Vec<Action> {
    let checker = run(
        Design::Record,
        scope,
        Amend::all() & !amend.bit(),
        Some(property),
    );
    let path = checker.discovery(property).unwrap_or_else(|| {
        panic!(
            "{property} holds in {} without {amend:?}: strike the reading",
            scope.name
        )
    });
    let actions = path.into_actions();
    eprintln!("reading {amend:?}, {property}: {}", trace(&actions));
    assert!(
        shown(&actions, shows),
        "{property} red in {} without {amend:?}, but not by the reading ({shows:?}): {}",
        scope.name,
        trace(&actions)
    );
    actions
}

/// `shows` in order in `actions`.
fn shown(actions: &[Action], shows: &[&str]) -> bool {
    let mut names = actions.iter().map(|a| format!("{a:?}"));
    shows.iter().all(|want| names.any(|n| n.starts_with(want)))
}

fn trace(actions: &[Action]) -> String {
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
fn record_control_commit() {
    holds(control_commit());
}

#[test]
fn record_control_twice() {
    holds(control_twice());
}

#[test]
fn record_control_twice_one_group() {
    holds(one_group(control_twice()));
}

#[test]
fn record_move_one_db() {
    holds(one_db(moving()));
}

#[test]
fn record_lost_move_one_db() {
    holds(one_db(lost_move()));
}

#[test]
fn record_lost_move() {
    holds(lost_move());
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

#[test]
fn record_shape() {
    holds(shape());
}

#[test]
fn record_stale() {
    holds(stale());
}

#[test]
fn record_lapse() {
    holds(lapse());
}

#[test]
fn record_failover_one_group() {
    holds(one_group(failover()));
}

#[test]
fn record_failover_one_group_shared() {
    holds(shared(one_group(failover())));
}

#[test]
fn record_control_one_group() {
    holds(one_group(control()));
}

#[test]
fn record_restore_twice_one_group() {
    holds(one_group(restore_twice()));
}

#[test]
fn record_timeline_one_group() {
    holds(one_group(timeline()));
}

/// A1: I9 as written is red on M2's own 6.4. The raise stamps
/// nothing (4.7 step 3a), so a member holding an old-generation token
/// commits on until a re-take raises its head; 4.7 step 4's refusal rests
/// on the stamp.
#[test]
fn reading_i9_on_a_64_raise() {
    reading(
        control_commit(),
        Amend::I9AtRaisedHeads,
        "I9 the generation",
        &["CtlFailover", "RaiseGeneration", "Commit"],
    );
}

/// A2: a member at the target counts takes a seat of the target shape
/// (4.3 step 5), the rollback writes the old counts as the new target (step
/// 3), and it holds that seat at counts neither current nor target until
/// the rollout replaces it (6.6): red on I5's clause as written ("owns").
#[test]
fn reading_i5_on_a_cancel() {
    reading(
        shape(),
        Amend::StaleCountsTakeNothing,
        "I5b stale counts",
        &["SetTarget(2)", "TakeSeat", "SetTarget(1)"],
    );
}

/// A4: with a Lease that lies (7.4), the other member takes the seat and
/// the first takes it back: two takeovers in one group, no item moved,
/// against I5's bound as written ("at most one per group plus one per
/// moved item").
#[test]
fn reading_i5_takeovers_with_a_lying_lease() {
    reading(
        one_group(failover()),
        Amend::TakeoversPerGrant,
        "I5d takeover bound",
        &["TakeSeat(1, 0", "TakeSeat(0, 0"],
    );
}

/// A3: a lowering (4.3 step 8) written after a move toward the
/// group that goes, its current-count members restarted at the target
/// counts: the move ends in that group (4.2; 10.9 moves it again only from
/// there), and no member may take its seat (step 5), so the item's head is
/// never opened again.
#[test]
fn reading_i8_on_a_lowering() {
    reading(
        shape_three_restarts(),
        Amend::LoweringRefusedWhileHeld,
        "I8 every move ends",
        &["SetTarget(2)", "HandOver", "Intent", "SetTarget(1)"],
    );
}

/// As `control commit`, with a second take: a member holds both seats
/// (reading (11)). Its own reading test only; the wide `control commit`
/// holds it.
fn cross_group() -> Scope {
    Scope {
        name: "cross group",
        budget: Budget {
            takes: 2,
            commits: 2,
            ..control_commit().budget
        },
        ..control_commit()
    }
}

const E2: &str = "E2 no stale fold";

/// The cross-database act's deposed side (2026-12-19, the reading): member
/// 1 takes group 0's seat, raises database 1 only and commits there an act
/// on item 1 alone; member 0, never told, commits a group-wide act at
/// database 0, deciding from a fold of item 1 that lacks member 1's
/// acknowledged commit. No control-database failover.
const DEPOSED: [Action; 5] = [
    Action::ReadSeat(1, 0),
    Action::TakeSeat(1, 0, Outcome::Won),
    Action::Serve(1, 1),
    Action::Commit(1, 1, Reads::Item),
    Action::Commit(0, 0, Reads::Group),
];

/// Its new owner's side (the CTO's addition 1): member 0 commits item 0;
/// member 1 takes the seat, raises database 1 only, and decides a
/// group-wide act there without database 0's item.
const NEW_OWNER: [Action; 5] = [
    Action::Commit(0, 0, Reads::Item),
    Action::ReadSeat(1, 0),
    Action::TakeSeat(1, 0, Outcome::Won),
    Action::Serve(1, 1),
    Action::Commit(1, 1, Reads::Group),
];

/// The red the wide `control, one group` found at de91c418: the deposed
/// side, the take lost with a control-database failover.
const CONTROL: [Action; 7] = [
    Action::ReadSeat(1, 0),
    Action::TakeSeat(1, 0, Outcome::NotKnown),
    Action::ReadBack(1),
    Action::Serve(1, 1),
    Action::Commit(1, 1, Reads::Item),
    Action::CtlFailover,
    Action::Commit(0, 0, Reads::Group),
];

/// `actions` run in order from the initial state, each enabled: the state
/// after the last.
fn replay(design: Design, scope: Scope, amends: u16, actions: &[Action]) -> World {
    let model = Ownership {
        design,
        scope,
        amends,
    };
    let mut w = model.init_states().remove(0);
    for (n, &a) in actions.iter().enumerate() {
        w = model.next_state(&w, a).unwrap_or_else(|| {
            panic!(
                "step {n}, {a:?}, not enabled in {}: {}",
                scope.name,
                trace(actions)
            )
        });
    }
    w
}

fn e2_red(w: &World) -> bool {
    w.ghost.violations & V_E2 != 0
}

/// `one_group(control_commit())` with a second commit: the reading's scope
/// for the act after the failover (its own test only).
fn cross_database() -> Scope {
    let s = one_group(control_commit());
    Scope {
        name: "cross database",
        budget: Budget {
            commits: 2,
            ..s.budget
        },
        ..s
    }
}

/// E2 as reworded (2026-12-19, (b)): in `failover, one group`, with no
/// control-database failover, a member decides from a fold of its seat's
/// item in another database missing an acknowledged commit. The primary
/// witness: no `CtlFailover` in the red, and the deposed side's own trace
/// red when replayed.
#[test]
fn reading_e2_on_a_cross_database_act_without_a_failover() {
    let scope = one_group(failover());
    let shows = ["TakeSeat(1", "Serve(1", "Commit(1"];
    let actions = reading(scope, Amend::DecidesInItsDatabase, E2, &shows);
    assert!(!shown(&actions, &["CtlFailover"]), "{}", trace(&actions));
    let without = Amend::all() & !Amend::DecidesInItsDatabase.bit();
    assert!(e2_red(&replay(Design::Record, scope, without, &DEPOSED)));
    // With (a), member 0's act at database 0 is admitted (the window ruled
    // on 2026-12-08), item 1 read under rule 5's bound.
    assert!(!e2_red(&replay(
        Design::Record,
        scope,
        Amend::all(),
        &DEPOSED
    )));
}

/// The second witness: the wide `control, one group` red, its take lost
/// with a control-database failover, replayed.
#[test]
fn reading_e2_on_a_cross_database_act() {
    let without = Amend::all() & !Amend::DecidesInItsDatabase.bit();
    assert!(e2_red(&replay(
        Design::Record,
        cross_database(),
        without,
        &CONTROL
    )));
    assert!(!e2_red(&replay(
        Design::Record,
        cross_database(),
        Amend::all(),
        &CONTROL
    )));
}

/// The new owner's side: raised at database 1 and not at 0, it decides
/// there without item 0, which member 0 committed before the take. With (a)
/// the act is refused (`UNAVAILABLE`, naming database 0).
#[test]
fn a_new_owner_never_decides_without_an_unraised_databases_item() {
    let scope = one_group(failover());
    let without = Amend::all() & !Amend::DecidesInItsDatabase.bit();
    assert!(e2_red(&replay(Design::Record, scope, without, &NEW_OWNER)));
    let (last, before) = NEW_OWNER.split_last().unwrap();
    let w = replay(Design::Record, scope, Amend::all(), before);
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    assert!(model.next_state(&w, *last).is_none(), "{last:?} admitted");
}

/// 7.2's plant (2026-12-19): an act reads its seat's item in another
/// database from memory, that database not having confirmed its token. With
/// every amendment on, red on E2 by the new owner's side.
#[test]
fn another_databases_item_read_from_memory_is_red() {
    planted_by(
        Design::OtherDatabaseFromMemory,
        one_group(failover()),
        E2,
        &["TakeSeat(1", "Serve(1", "Commit(1"],
    );
}

/// A8's reading: member 0 takes group 1's seat as well, and acts on item 1
/// from the fold of group 0's item 0, after a control-database failover
/// lost the take that deposed it from group 0 and before the 6.4 raise.
const CROSS_GROUP: [Action; 10] = [
    Action::ReadSeat(0, 1),
    Action::TakeSeat(0, 1, Outcome::Won),
    Action::ReadSeat(1, 0),
    Action::TakeSeat(1, 0, Outcome::NotKnown),
    Action::ReadBack(1),
    Action::Serve(1, 0),
    Action::Commit(1, 0, Reads::Item),
    Action::CtlFailover,
    Action::Serve(0, 1),
    Action::Commit(0, 1, Reads::Group),
];

/// A8, re-seated 2026-12-19. With each group's item in its own database
/// (`cross group` moves nothing), a cross-group input is always another
/// database's: with (a) on it is read under rule 5's bound, and without A8
/// nothing is red on E2 (the trace above red with both off, green with (a);
/// the exhaustive check runs wide). With the groups' items in one database
/// (the build's `g mod count` at one database), A8's reading is red.
#[test]
fn reading_e2_on_a_cross_group_act() {
    let both = Amend::OwnGroupOnly.bit() | Amend::DecidesInItsDatabase.bit();
    let s = cross_group();
    assert!(e2_red(&replay(
        Design::Record,
        s,
        Amend::all() & !both,
        &CROSS_GROUP
    )));
    assert!(!e2_red(&replay(
        Design::Record,
        s,
        Amend::all() & !Amend::OwnGroupOnly.bit(),
        &CROSS_GROUP
    )));
    // Where the groups share a database, A8 is what keeps E2 green: a
    // member holding both seats decides from the other group's item there.
    reading(
        shared(cross_group()),
        Amend::OwnGroupOnly,
        E2,
        &["TakeSeat(0, 1", "Commit(1", "Commit(0"],
    );
    // Exhaustive (11.8M unique states): wide only.
    if !wide() {
        return;
    }
    let checker = run(
        Design::Record,
        s,
        Amend::all() & !Amend::OwnGroupOnly.bit(),
        Some(E2),
    );
    if let Some(path) = checker.discovery(E2) {
        panic!("{E2} red without A8 alone: {}", trace(&path.into_actions()));
    }
}

/// A6: between a control-database failover that lost a seat's take and
/// its raise, the record's token for the item is below the token the lost
/// take's holder, answered before the failover, raises a head to in the
/// window: I1's third clause as written is red.
#[test]
fn reading_i1_before_a_64_raise() {
    reading(
        control(),
        Amend::I1I2BeforeRaise,
        "I1 record above heads",
        &["TakeSeat", "ReadBack", "CtlFailover", "Serve"],
    );
}

/// A6: in the same window, the lost take's holder presents its token (a
/// raise, or a commit), above the reverted record's: I2's second clause as
/// written is red.
#[test]
fn reading_i2_before_a_64_raise() {
    reading(
        control_commit(),
        Amend::I1I2BeforeRaise,
        "I2 no stale write",
        &["TakeSeat", "ReadBack", "CtlFailover", "Serve"],
    );
}

/// AbsentHeadNamed, ruled 2026-12-18 (4.7 step 5's fourth bullet) and
/// re-seated after N1 as the ruling says. The record backed up after a
/// move's switch and the target's database before its copy leave the named
/// head absent at the restore. Before N1, a member the restore's stop missed
/// made that head under its old token and committed: red on I9 (the
/// `MakerUnchecked` run below). With N1 the store fences it, and with the
/// amendment off an honest owner opens the head from the let-go copy with
/// its chain: no invariant is red. The amendment stands on "never guessed";
/// the model has no red for it.
#[test]
fn an_absent_head_is_fenced_by_n1_not_by_reconcile() {
    planted_by(
        Design::MakerUnchecked,
        restore(),
        "I9 the generation",
        &[
            "Intent",
            "TakeBackup(Some",
            "Copy",
            "Switch",
            "TakeBackup(None)",
            "Restore",
            "Serve",
            "Commit",
        ],
    );
    let checker = run(
        Design::Record,
        restore(),
        Amend::all() & !Amend::AbsentHeadNamed.bit(),
        None,
    );
    let red: Vec<_> = checker
        .discoveries()
        .into_iter()
        .filter(|(name, _)| !name.starts_with("witness"))
        .map(|(name, path)| format!("{name}: {}", trace(&path.into_actions())))
        .collect();
    assert!(
        red.is_empty(),
        "red without AbsentHeadNamed: a reading again\n{}",
        red.join("\n")
    );
}

/// A5: 4.7 step 5 as written ("exactly one open head, where the record
/// names it") names a move in flight at a 6.4 raise whose source has let
/// go, in a history where no record commit was lost: I8 is red.
#[test]
fn reading_i8_on_a_move_in_flight_at_a_raise() {
    reading(
        lost_move(),
        Amend::ReconcileByRowState,
        "I8 every move ends",
        &["Intent", "LetGo", "CtlFailover"],
    );
}

/// A7: a lost `moving` commit leaves an item reconcile holds unserved and
/// named (4.7 step 5); I8 as written ("exactly one open head") is red.
#[test]
fn reading_i8_on_a_named_item() {
    reading(
        lost_move(),
        Amend::HeldNamedWhereLost,
        "I8 every move ends",
        &["Intent", "CtlFailover"],
    );
}

/// A planted variant, run until it breaks `invariant`, with every
/// amendment on (so no reading can be its red).
fn planted(design: Design, scope: Scope, invariant: &'static str) {
    let checker = run(design, scope, Amend::all(), Some(invariant));
    let path = checker
        .discovery(invariant)
        .unwrap_or_else(|| panic!("{design:?} not red on {invariant} in {}", scope.name));
    eprintln!(
        "{design:?} red on {invariant}: {}",
        trace(&path.into_actions())
    );
}

/// As [`planted`], and the red trace holds `shows` in order: the planted
/// fault itself, not a path that only reaches the invariant.
fn planted_by(design: Design, scope: Scope, invariant: &'static str, shows: &[&str]) {
    let checker = run(design, scope, Amend::all(), Some(invariant));
    let path = checker
        .discovery(invariant)
        .unwrap_or_else(|| panic!("{design:?} not red on {invariant} in {}", scope.name));
    let actions = path.into_actions();
    eprintln!("{design:?} red on {invariant}: {}", trace(&actions));
    assert!(
        shown(&actions, shows),
        "{design:?} red on {invariant} in {}, but not by its fault ({shows:?}): {}",
        scope.name,
        trace(&actions)
    );
}

/// 10.3's first variant: a raise answered not known, a token answered
/// under it, the raise lost with a second failover's tail, and the raise
/// from the row alone minting that generation again: the epoch re-minted
/// for another member (two holders, one token).
#[test]
fn a_raise_from_the_row_alone_is_red() {
    planted_by(
        Design::RaiseFromRow,
        retake_after_a_lost_raise(),
        "I3 no token twice",
        &[
            "CtlFailover",
            "RaiseGeneration(NotKnown)",
            "WriteFloor",
            "CtlFailover",
            "RaiseGeneration",
        ],
    );
}

/// 10.3's second variant: no 6.4 raise; every read a member takes a token
/// from commits clean on the standby. Its result, recorded for 10.3 (the
/// model's review): green on I3, and on every invariant, in each scope with
/// a control-database failover, a raise lost with a second's tail
/// included. 6.4 may take the narrower trigger, as far as this model sees.
#[test]
fn the_clean_commit_rule_holds() {
    for s in [
        one_group(control_twice()),
        control_twice(),
        control_commit(),
        lost_move(),
    ] {
        holds_as(Design::CleanCommitOnly, s);
    }
}

#[test]
fn cached_max_is_red() {
    planted(Design::CachedMax, moving(), "I2 no stale write");
}

#[test]
fn a_store_minting_its_own_epoch_is_red() {
    planted(
        Design::StoreMints,
        one_group(timeline()),
        "I3 no token twice",
    );
}

#[test]
fn a_generation_from_the_restored_record_alone_is_red() {
    planted(
        Design::FloorIgnored,
        one_group(restore_twice()),
        "I3 no token twice",
    );
}

#[test]
fn no_generation_raise_after_a_lost_tail_is_red() {
    planted(
        Design::NoGenerationRaise,
        one_group(control()),
        "I3 no token twice",
    );
}

/// No generation: a survivor holding a token answered before the restore
/// commits at an unstamped head (I9 by provenance, finding 10).
#[test]
fn no_generation_at_all_is_red() {
    planted_by(
        Design::NoGeneration,
        restore(),
        "I9 the generation",
        &["Restore", "Commit"],
    );
}

/// Today's member-row `Newer`, planted apart: a member restarted at counts
/// neither current nor target takes a seat below them.
#[test]
fn newer_is_red() {
    planted_by(
        Design::Newer,
        stale(),
        "I5b stale counts",
        &["Crash(", "TakeSeat"],
    );
}

/// Today's `held_apart`, planted apart from `Newer` (the shape check
/// kept): green on every invariant where it can act. A member at one group
/// takes a seat only while one group is current or the target, and then
/// (A3) no item is in another group, so taking every item takes nothing
/// the record does not give it. 7.2's red for the pair is `Newer`'s.
#[test]
fn held_apart_alone_holds() {
    for s in [stale(), shape()] {
        holds_as(Design::HeldApart, s);
    }
}

/// E5's two-partition act, within one database: with (a), another
/// database's item is read under rule 5's bound, so the lazy raise's red
/// needs the group's two items in one database (2026-12-19).
#[test]
fn the_lazy_raise_is_red() {
    planted(
        Design::Lazy,
        shared(one_group(failover())),
        "E2 no stale fold",
    );
}

#[test]
fn no_held_state_check_is_red() {
    planted(
        Design::NoHeldCheck,
        one_group(failover()),
        "E2 no stale fold",
    );
}

/// Pointer-first is red on I1's third clause, and on I8 by #129's fault:
/// the target opened by the pointer once the source lets go, then the move
/// aborted, so the source opens too. Since the continuation runs in every
/// order (review finding 14), the open and the abort can be its own steps
/// (abort first), and the shortest red is the let-go and the copy.
#[test]
fn the_pointer_first_switch_is_red() {
    planted(Design::PointerFirst, moving(), "I1 record above heads");
    planted_by(
        Design::PointerFirst,
        moving(),
        "I8 every move ends",
        &["Intent", "LetGo", "Copy"],
    );
}

#[test]
fn the_target_first_switch_is_red() {
    planted(Design::TargetFirst, moving(), "I8 every move ends");
}

#[test]
fn a_lost_moving_commit_served_without_reconcile_is_red() {
    // I10 as written is red at any serve before reconcile (definitional);
    // I8 is red only through the lost `moving` commit served.
    planted(Design::NoReconcile, lost_move(), "I10 reconcile");
    planted_by(
        Design::NoReconcile,
        lost_move(),
        "I8 every move ends",
        &["Switch", "CtlFailover", "RaiseGeneration", "Serve"],
    );
}

/// Review finding 8: a member holding both seats (A8 off, so it can) whose
/// items in one database went to a new timeline re-takes the other group's
/// seat, which holds nothing there; that clears nothing, and it serves and
/// commits there only after re-taking the items' own seat (4.6).
#[test]
fn a_retake_clears_only_its_own_items() {
    let property = "4.6 re-taken before a commit";
    let checker = run(
        Design::Record,
        timeline_retake(),
        Amend::all() & !Amend::OwnGroupOnly.bit(),
        Some(property),
    );
    if let Some(path) = checker.discovery(property) {
        panic!("{property} red: {}", trace(&path.into_actions()));
    }
}

/// Review finding 8: the held-state check removed, with a store database
/// that lost a tail. A member keeps the fold it had before it was deposed;
/// the store loses its newest commit; the member takes the seat back and
/// decides from a fold ahead of the head (3.3's second direction). Red on
/// 3.3's own clause, not on E2 or I7 as written: the lost commit's
/// acknowledgement goes with the tail (I7 covers failovers that keep the
/// synchronous standby), so neither sees it.
#[test]
fn no_held_state_check_folds_forward() {
    planted_by(
        Design::NoHeldCheck,
        one_group(timeline_retake()),
        "3.3 never folded forward",
        &["NewTimeline", "Commit"],
    );
}

/// N1's first variant (7.2): a move's target made by a copy after a
/// restore at (0, 0), not (g', 0), and switched again: a member answered
/// before the restore (it learned the switch the restore cut away) opens it
/// under its old token and commits.
#[test]
fn a_head_made_at_zero_is_red() {
    planted_by(
        Design::MadeAtZero,
        restore(),
        "I9 the generation",
        &["Restore", "Copy", "Commit"],
    );
}

/// N1's second variant (7.2): the store makes a head under any generation;
/// a member the restore's stop missed makes the absent target's head under
/// its old token and commits.
#[test]
fn the_makers_generation_unchecked_is_red() {
    planted_by(
        Design::MakerUnchecked,
        restore(),
        "I9 the generation",
        &["Restore", "Serve", "Commit"],
    );
}
