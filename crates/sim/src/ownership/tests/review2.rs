//! The second review's runs (reports/2026-12-19-review-ownership-model-2.md;
//! decisions log 2026-12-19, "CONSENSUS: the second ownership-model
//! review"): the default deployment's scopes with a control-database
//! failover, and the replays of its findings.

use super::*;

/// The default deployment (one database) with a control-database
/// failover (review 2, finding 3; decisions log 2026-12-19, "CONSENSUS: the
/// second ownership-model review", F3): one group's two items in one
/// database, the raise there one transaction over both.
#[test]
fn record_control_commit_shared() {
    holds(shared(one_group(control_commit())));
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn record_control_twice_shared() {
    holds(shared(one_group(control_twice())));
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn record_lost_move_shared_item_0() {
    holds(item(0, shared(lost_move())));
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn record_lost_move_shared_item_1() {
    holds(item(1, shared(lost_move())));
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn record_lost_move_one_db_shared() {
    holds(shared(one_db(lost_move())));
}

/// `restore` with both items in database 0: database 1 holds no head until
/// a move's copy makes one, so before the database generation row N1 had
/// nothing to compare there (open line 10.14, "a database added and never
/// written"). With the row (decisions log 2026-12-19, "CONSENSUS: M2 batch
/// 1219b", item 2), green.
/// This and the next were one test, `record_restore_shared`, split by item.
#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn record_restore_shared_item_0() {
    holds(item(0, shared(restore())));
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn record_restore_shared_item_1() {
    holds(item(1, shared(restore())));
}

/// Open line 10.14 as the model reached it at 57b65e56: item 1 moves to
/// database 1, which held no head at the backup; member 0 learns the switch
/// the restore cuts away, and the restore's stop missed it. It makes item
/// 1's head there under its old token and commits (red on I9).
const NEVER_WRITTEN: [Action; 12] = [
    Action::TakeBackup(None),
    Action::Intent(0, 1, Outcome::Won, true),
    Action::Learn(1),
    Action::LetGo(1, 1),
    Action::TakeBackup(Some(0)),
    Action::TakeBackup(Some(1)),
    Action::Copy(1),
    Action::Switch(0, 1, Outcome::Won),
    Action::Learn(0),
    Action::Restore,
    Action::Serve(0, 1),
    Action::Commit(0, 1, Reads::Group),
];

/// The restore stamps database 1's generation row; N1 reads it, and the
/// straggler's make is fenced: its held item dropped, the head not made,
/// the commit refused. Without the row (`NoDatabaseGeneration`) the trace
/// replays to its end, red on I9.
#[test]
fn a_database_never_written_is_fenced_by_its_generation_row() {
    let scope = shared(restore());
    let w = replay(
        Design::NoDatabaseGeneration,
        scope,
        Amend::all(),
        &NEVER_WRITTEN,
    );
    assert!(w.ghost.violations & V_I9 != 0, "{}", trace(&NEVER_WRITTEN));
    let (last, before) = NEVER_WRITTEN.split_last().unwrap();
    let w = replay(Design::Record, scope, Amend::all(), before);
    assert_eq!(w.dbs[1].generation, w.record.generation);
    assert_eq!(w.dbs[1].heads[1].state, State::Absent, "the head made");
    assert!(w.members[0].held[1].is_none(), "the make not fenced");
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    assert!(
        model.next_state(&w, *last).is_none(),
        "{last:?} admitted: {}",
        trace(&NEVER_WRITTEN)
    );
}

/// The planted variant's own red, by search (7.2).
#[test]
fn no_database_generation_row_is_red() {
    planted_by(
        Design::NoDatabaseGeneration,
        shared(restore()),
        "I9 the generation",
        &["Copy", "Switch", "Restore", "Serve", "Commit"],
    );
    planted_by(
        Design::NoDatabaseGeneration,
        shared(restore()),
        "no head made beside another",
        &["Restore", "Serve"],
    );
}

#[test]
fn record_timeline_shared() {
    holds(shared(one_group(timeline())));
}

/// Review 2, finding 7 (F7 as ruled): once its member lets an item go, its
/// group-wide act needs the item and is refused (held unserved until the
/// switch is learned), never decided without it. Item 0 moved into group 1,
/// then moved back: member 1 lets it go and acts on group 1. At d7b11c4c
/// the act was admitted, the item dropped at the let-go.
#[test]
fn an_act_is_refused_between_the_let_go_and_the_switch() {
    let scope = Scope {
        budget: Budget {
            moves: 2,
            commits: 2,
            ..moving().budget
        },
        ..moving()
    };
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    let w = replay(
        Design::Record,
        scope,
        Amend::all(),
        &[
            Action::Intent(0, 0, Outcome::Won, true),
            Action::LetGo(0, 0),
            Action::Copy(0),
            Action::Switch(0, 0, Outcome::Won),
            Action::Learn(1),
            Action::Serve(1, 1),
            Action::Intent(0, 0, Outcome::Won, true),
            Action::Learn(1),
            Action::LetGo(1, 0),
        ],
    );
    let h = w.members[1].held[0].expect("the let-go item is still held");
    assert!(!h.served && h.moving, "{h:?}");
    let act = Action::Commit(1, 1, Reads::Group);
    assert!(model.next_state(&w, act).is_none(), "{act:?} admitted");
    // An act on its own item alone goes on.
    assert!(model
        .next_state(&w, Action::Commit(1, 1, Reads::Item))
        .is_some());
}

/// Review 2, finding 4, with the model honest (F4 as ruled: a member opens
/// from what it learned; reconcile reads each database by its own step).
/// A switch answered not known is learned by the target's member and lost
/// with the control database's tail; after the 6.4 raise reconcile passes
/// the reverted `moving` row (the target let go, nothing open elsewhere);
/// the target's member opens its head from its learned answer and commits;
/// the source's seat is re-taken and the move aborted. Without the undo's
/// fence the source reopens: two open heads, and the acknowledged commit
/// not in the named chain (red on I7 and I8, as the review traced; red at
/// the parent commit). With it, the reopen waits for the check at the
/// target's database, which finds the copy open and names the item.
const STRAGGLER: [Action; 17] = [
    Action::Intent(0, 0, Outcome::Won, true),
    Action::LetGo(0, 0),
    Action::Copy(0),
    Action::Switch(0, 0, Outcome::NotKnown),
    Action::Learn(1),
    Action::CtlFailover,
    Action::RaiseGeneration(Outcome::Won),
    Action::WriteFloor,
    Action::Reconcile(0, 0),
    Action::Reconcile(0, 1),
    Action::Serve(1, 1),
    Action::Commit(1, 0, Reads::Item),
    Action::ReadSeat(0, 0),
    Action::TakeSeat(0, 0, Outcome::Won),
    Action::Abort(0, 0, Outcome::Won),
    Action::Learn(0),
    Action::Serve(0, 0),
];

/// The `always` properties `w` breaks.
fn broken(model: &Ownership, w: &World) -> Vec<&'static str> {
    model
        .properties()
        .into_iter()
        .filter(|p| p.expectation == stateright::Expectation::Always && !(p.condition)(model, w))
        .map(|p| p.name)
        .collect()
}

#[test]
fn a_straggler_after_a_64_raise_never_has_the_source_reopened() {
    let scope = Scope {
        budget: Budget {
            takes: 2,
            commits: 1,
            ..lost_move().budget
        },
        ..lost_move()
    };
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    let (last, before) = STRAGGLER.split_last().unwrap();
    let w = replay(Design::Record, scope, Amend::all(), before);
    // The reopen waits for the check at the target's database.
    assert!(
        model.next_state(&w, *last).is_none(),
        "{}",
        trace(&STRAGGLER)
    );
    let w = model
        .next_state(&w, Action::Serve(0, 1))
        .expect("the check");
    assert!(w.named & 1 != 0, "item 0 not named");
    assert!(model.next_state(&w, *last).is_none(), "the source reopened");
    let red = broken(&model, &w);
    assert!(red.is_empty(), "{red:?}: {}", trace(&STRAGGLER));
}

/// The lost-abort straggler (decisions log 2026-12-19, "CONSENSUS: M2 batch
/// 1219b", item 1; the CTO's item-1 trace): item 1 moves toward group 0;
/// member 1 lets it go and learns an abort answered not known; the
/// control database's failover loses the abort (the row `moving` again);
/// after the 6.4 raise member 0 re-takes group 0's seat and finishes the
/// move from the record. Member 1, still acting on the abort it learned,
/// reopens the let-go source between reconcile's two reads, and reconcile
/// passes on its earlier read. Without the finishing side's fence the
/// target opens too: two open heads (red on I8 at 57b65e56). With it, the
/// target's open waits on the source's database, where the fence finds the
/// source open and names the item.
const LOST_ABORT: [Action; 16] = [
    Action::Intent(0, 1, Outcome::Won, true),
    Action::Learn(1),
    Action::LetGo(1, 1),
    Action::Copy(1),
    Action::Abort(0, 1, Outcome::NotKnown),
    Action::Learn(1),
    Action::CtlFailover,
    Action::RaiseGeneration(Outcome::Won),
    Action::WriteFloor,
    Action::ReadSeat(0, 0),
    Action::TakeSeat(0, 0, Outcome::Won),
    Action::Switch(0, 1, Outcome::Won),
    Action::Reconcile(1, 1),
    Action::Serve(1, 1),
    Action::Reconcile(1, 0),
    Action::Learn(0),
];

#[test]
fn a_move_finished_after_a_lost_abort_fences_the_source_first() {
    let scope = lost_move();
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    let w = replay(Design::Record, scope, Amend::all(), &LOST_ABORT);
    // The straggler reopened the source under the copy's generation.
    assert_eq!(
        w.dbs[1].heads[1].state,
        State::Open,
        "{}",
        trace(&LOST_ABORT)
    );
    // The target's open waits on the source's database.
    let open = Action::Serve(0, 0);
    assert!(
        model.next_state(&w, open).is_none(),
        "the target opened beside the reopened source: {}",
        trace(&LOST_ABORT)
    );
    // The fence there finds the source open: the item named, the source
    // fenced at (g', 0), state and group unchanged.
    let w = model
        .next_state(&w, Action::Serve(0, 1))
        .expect("the fence");
    assert!(w.named & 2 != 0, "item 1 not named");
    let source = w.dbs[1].heads[1];
    assert_eq!(source.state, State::Open);
    assert_eq!(source.group, Some(1));
    assert_eq!(
        source.token,
        Token {
            generation: w.record.generation,
            epoch: 0
        }
    );
    assert!(model.next_state(&w, open).is_none(), "the target opened");
    // The straggler's next commit is refused there.
    let w = model
        .next_state(&w, Action::Commit(1, 1, Reads::Item))
        .map_or(w, |next| next);
    assert_eq!(w.ghost.next_commit, 0, "the straggler committed");
    let red = broken(&model, &w);
    assert!(red.is_empty(), "{red:?}: {}", trace(&LOST_ABORT));
}

/// 57b65e56's fence planted (`UndoFenceOnly`: the undo's side alone): the
/// lost abort's straggler leaves two open heads, red on I8. The replayed
/// trace above, its target opened; and the search's own red in `lost move`
/// at PR budget, its trace holding the abort answered not known, the
/// failover and a switch after the raise.
#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn the_undo_side_fence_alone_is_red() {
    let scope = lost_move();
    let model = Ownership {
        design: Design::UndoFenceOnly,
        scope,
        amends: Amend::all(),
    };
    let w = replay(Design::UndoFenceOnly, scope, Amend::all(), &LOST_ABORT);
    let w = model
        .next_state(&w, Action::Serve(0, 0))
        .expect("the target opens");
    let red = broken(&model, &w);
    assert!(red.contains(&"I8 every move ends"), "{red:?}");

    let property = "I8 every move ends";
    let checker = run(Design::UndoFenceOnly, scope, Amend::all(), Some(property));
    let path = checker
        .discovery(property)
        .unwrap_or_else(|| panic!("UndoFenceOnly not red on I8 in {}", scope.name));
    let actions = path.into_actions();
    eprintln!("UndoFenceOnly red on I8: {}", trace(&actions));
    let at = |f: &dyn Fn(&Action) -> bool| actions.iter().position(f);
    let lost = at(&|a| matches!(a, Action::Abort(_, _, Outcome::NotKnown)));
    let failover = at(&|a| matches!(a, Action::CtlFailover));
    let raise = at(&|a| matches!(a, Action::RaiseGeneration(_)));
    let switch = actions
        .iter()
        .rposition(|a| matches!(a, Action::Switch(..)));
    assert!(
        matches!((lost, failover, raise, switch), (Some(l), Some(f), Some(r), Some(s)) if l < f && f < r && r < s),
        "UndoFenceOnly red on I8, but not by a lost abort: {}",
        trace(&actions)
    );
}

/// The fence both ways reaches both of its cases in `lost move` at PR
/// budget: the other database's head let go (raised to (g', 0)), and open
/// (the item named). Each part finds both, whichever item moves.
fn the_fence_finds_both(scope: Scope) {
    for witness in [
        "witness: the fence finds the other head let go",
        "witness: the fence finds the other head open",
    ] {
        let checker = run(Design::Record, scope, Amend::all(), Some(witness));
        let path = checker
            .discovery(witness)
            .unwrap_or_else(|| panic!("{witness}: not found in {}", scope.name));
        eprintln!("{witness}: {}", trace(&path.into_actions()));
    }
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn the_fence_finds_the_other_head_let_go_and_open_item_0() {
    the_fence_finds_both(item(0, lost_move()));
}

#[test]
#[ignore = "a search too big for the lib tier at its PR budget, each run alone: make test-sim-ownership"]
fn the_fence_finds_the_other_head_let_go_and_open_item_1() {
    the_fence_finds_both(item(1, lost_move()));
}

/// The move's compare-and-sets (intent, switch, abort) are won only by the
/// record's current holder of the mover's seat (decisions log 2026-12-19,
/// "CONSENSUS: M2 batch 1219b", item 1, the seat compare). A member that
/// believes it holds group 0's seat after a 6.4 raise cleared every holder
/// is refused: at dba278e4 the model's `Intent`, `Switch` and `Abort` read
/// the member's belief alone, and the lost abort's mover finished the move
/// without re-taking its seat. (With A8 a member takes only its own group's
/// seat, so in a world with moves only a raise or a lost tail deposes the
/// mover.)
#[test]
fn a_deposed_mover_wins_no_compare_and_set_of_the_move() {
    let model = |scope| Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    // A 6.4 raise cleared every holder: the old mover's intent refused
    // (item 0 passed by reconcile), until it re-takes its seat.
    let cleared = [
        Action::CtlFailover,
        Action::RaiseGeneration(Outcome::Won),
        Action::WriteFloor,
        Action::Reconcile(0, 0),
        Action::Reconcile(0, 1),
    ];
    let w = replay(Design::Record, lost_move(), Amend::all(), &cleared);
    assert!(w.members[0].seats & 1 != 0, "member 0 believes it moves");
    let intent = Action::Intent(0, 0, Outcome::Won, true);
    assert!(
        model(lost_move()).next_state(&w, intent).is_none(),
        "{intent:?} won by a deposed mover: {}",
        trace(&cleared)
    );
    let mut retaken = cleared.to_vec();
    retaken.extend([Action::ReadSeat(0, 0), Action::TakeSeat(0, 0, Outcome::Won)]);
    let w = replay(Design::Record, lost_move(), Amend::all(), &retaken);
    assert!(model(lost_move()).next_state(&w, intent).is_some());
    // The same after a lost abort: the switch and the abort refused.
    // A 6.4 raise cleared every holder: the switch and the abort refused
    // until the mover re-takes its seat.
    let raised = [
        Action::Intent(0, 0, Outcome::Won, true),
        Action::LetGo(0, 0),
        Action::Copy(0),
        Action::Abort(0, 0, Outcome::NotKnown),
        Action::Learn(0),
        Action::CtlFailover,
        Action::RaiseGeneration(Outcome::Won),
        Action::WriteFloor,
    ];
    let w = replay(Design::Record, lost_move(), Amend::all(), &raised);
    for act in [
        Action::Switch(0, 0, Outcome::Won),
        Action::Abort(0, 0, Outcome::Won),
    ] {
        assert!(
            model(lost_move()).next_state(&w, act).is_none(),
            "{act:?} won with no seat: {}",
            trace(&raised)
        );
    }
    let mut retaken = raised.to_vec();
    retaken.extend([Action::ReadSeat(0, 0), Action::TakeSeat(0, 0, Outcome::Won)]);
    let w = replay(Design::Record, lost_move(), Amend::all(), &retaken);
    assert!(model(lost_move())
        .next_state(&w, Action::Switch(0, 0, Outcome::Won))
        .is_some());
}

/// `lost move` at its wide budget: two takes and a commit.
fn lost_move_wide() -> Scope {
    Scope {
        budget: Budget {
            takes: 2,
            commits: 1,
            ..lost_move().budget
        },
        ..lost_move()
    }
}

/// s2a's wide red (A) in `lost move` (decisions log 2026-12-19, "CONSENSUS:
/// M2 s2a's two wide reds"): member 0 reopens database 0 after the abort it
/// learned and commits; the failover loses the abort; it lets go again, re-
/// takes, aborts. Database 1's copy, fenced to (g', 0) by `Serve(0, 1)`,
/// carries a higher token than database 0's own let-go head, which holds
/// the acknowledged commit.
const REOPEN_OVER_A_COPY: [Action; 19] = [
    Action::Intent(0, 0, Outcome::Won, true),
    Action::LetGo(0, 0),
    Action::Copy(0),
    Action::Abort(0, 0, Outcome::NotKnown),
    Action::Learn(0),
    Action::Serve(0, 0),
    Action::Commit(0, 0, Reads::Group),
    Action::CtlFailover,
    Action::RaiseGeneration(Outcome::Won),
    Action::WriteFloor,
    Action::ReadSeat(0, 0),
    Action::LetGo(0, 0),
    Action::TakeSeat(0, 0, Outcome::Won),
    Action::Abort(0, 0, Outcome::Won),
    Action::Reconcile(0, 0),
    Action::Reconcile(0, 1),
    Action::Learn(0),
    Action::Serve(0, 1),
    Action::Serve(0, 0),
];

/// The same in `lost move, items in one database`, with no fence: the copy
/// made after the raise, at (g', 0) under N1, outranks the source's own
/// newer let-go head.
const REOPEN_OVER_A_COPY_SHARED: [Action; 19] = [
    Action::ReadSeat(0, 1),
    Action::Intent(0, 0, Outcome::Won, true),
    Action::LetGo(0, 0),
    Action::Abort(0, 0, Outcome::NotKnown),
    Action::Learn(0),
    Action::CtlFailover,
    Action::RaiseGeneration(Outcome::Won),
    Action::Copy(0),
    Action::Serve(0, 0),
    Action::Commit(0, 0, Reads::Group),
    Action::WriteFloor,
    Action::ReadSeat(0, 0),
    Action::LetGo(0, 0),
    Action::TakeSeat(0, 0, Outcome::Won),
    Action::Abort(0, 0, Outcome::Won),
    Action::Reconcile(0, 0),
    Action::Reconcile(0, 1),
    Action::Learn(0),
    Action::Serve(0, 0),
];

/// (A)'s two recorded traces (decisions log 2026-12-19, "CONSENSUS: M2
/// s2a's two wide reds", (A)), proven at (A)'s commit: a let-go head
/// reopens from its own chain, and `OpenByToken` opens the copy's older
/// chain (red on I7). Both reach the token inversion through a let-go on
/// the live record's `moving` by a member that never learned it, which
/// (B) closes: under `Record` and `OpenByToken` alike each trace now stops
/// at that let-go. No other path reaches it: `OpenByToken` holds in `lost
/// move` at its wide budget (281,105,792 unique states, depth 36).
#[test]
fn a_source_reopens_from_its_own_let_go_head() {
    for (scope, actions) in [
        (lost_move_wide(), &REOPEN_OVER_A_COPY),
        (shared(lost_move_wide()), &REOPEN_OVER_A_COPY_SHARED),
    ] {
        for design in [Design::Record, Design::OpenByToken] {
            let model = Ownership {
                design,
                scope,
                amends: Amend::all(),
            };
            let mut w = model.init_states().remove(0);
            let stop = actions.iter().position(|&a| match model.next_state(&w, a) {
                Some(next) => {
                    w = next;
                    false
                }
                None => true,
            });
            assert!(
                stop.is_some_and(|n| matches!(actions[n], Action::LetGo(..))),
                "{design:?} in {}: the trace not stopped at a let-go ({stop:?}): {}",
                scope.name,
                trace(actions)
            );
        }
        let w = replay(Design::LetGoFromLiveRow, scope, Amend::all(), actions);
        assert!(w.ghost.reopened_below_a_copy, "{}", trace(actions));
    }
}

/// `shape` at its wide budget: three takes, three crashes, two commits.
fn shape_wide() -> Scope {
    Scope {
        budget: Budget {
            takes: 3,
            crashes: 3,
            commits: 2,
            ..shape().budget
        },
        ..shape()
    }
}

/// AbsentHeadNamed, ruled 2026-12-18 (4.7 step 5's fourth bullet), with
/// N1 beside it (decisions log 2026-12-19, "CONSENSUS: (A)'s absent head is
/// made at its own database under N1"). The record backed up after a move's
/// switch and the target's database before its copy leave the named head
/// absent at the restore. A serve finding no head row at its own database
/// makes it empty there, under N1's check: a member the restore's stop
/// missed is fenced by N1 (with the maker's generation unchecked it makes
/// the head under its old token and commits, red on I9: `MakerUnchecked`
/// below). An honest owner is kept from making it by reconcile's hold
/// alone: with the amendment off it takes the seat after reconcile and makes
/// the head empty beside the let-go source (`ABSENT_MADE_BESIDE`, found by
/// `restore` at its wide budget, one take), which the ghost check "no head
/// made beside another" names. No other invariant is red there, because a
/// restore resets `acked` (the commits it cut away are no longer
/// acknowledged), so I7 and I8 cannot see the empty chain; I9 and I10
/// catch a serve before reconcile. At the PR budget (no take) the search
/// with the amendment off finds no red.
const ABSENT_MADE_BESIDE: [Action; 13] = [
    Action::Intent(0, 0, Outcome::Won, true),
    Action::LetGo(0, 0),
    Action::TakeBackup(Some(0)),
    Action::TakeBackup(Some(1)),
    Action::Copy(0),
    Action::Switch(0, 0, Outcome::Won),
    Action::TakeBackup(None),
    Action::Restore,
    Action::ReadSeat(1, 1),
    Action::Reconcile(0, 0),
    Action::Reconcile(0, 1),
    Action::TakeSeat(1, 1, Outcome::Won),
    Action::Serve(1, 1),
];

#[test]
fn an_absent_head_is_named_by_reconcile_and_fenced_by_n1() {
    planted_by(
        Design::MakerUnchecked,
        restore(),
        "I9 the generation",
        &["Intent", "Copy", "Switch", "Restore", "Serve", "Commit"],
    );
    let property = "no head made beside another";
    let scope = Scope {
        budget: Budget {
            takes: 1,
            commits: 2,
            ..restore().budget
        },
        ..restore()
    };
    let off = Amend::all() & !Amend::AbsentHeadNamed.bit();
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: off,
    };
    let w = replay(Design::Record, scope, off, &ABSENT_MADE_BESIDE);
    let red: Vec<_> = model
        .properties()
        .into_iter()
        .filter(|p| p.expectation == stateright::Expectation::Always && !(p.condition)(&model, &w))
        .map(|p| p.name)
        .collect();
    assert_eq!(red, [property], "{}", trace(&ABSENT_MADE_BESIDE));
    // With the amendment, reconcile names the head and the serve waits.
    let named = replay(
        Design::Record,
        scope,
        Amend::all(),
        &ABSENT_MADE_BESIDE[..ABSENT_MADE_BESIDE.len() - 1],
    );
    let model = Ownership {
        amends: Amend::all(),
        ..model
    };
    let made = model
        .next_state(&named, Action::Serve(1, 1))
        .is_some_and(|w| w.ghost.violations & V_MADE_BESIDE != 0);
    assert!(!made, "{}", trace(&ABSENT_MADE_BESIDE));
}

/// s2a's wide red (B) in `shape` (decisions log 2026-12-19, "CONSENSUS: M2
/// s2a's two wide reds"): member 0 re-takes group 0's seat and, as mover,
/// writes the intent; member 1, deposed from that seat before the intent
/// and never told, lets item 1 go on the live record's `moving`; member 0,
/// whose belief predates the intent, reopens the let-go source while the
/// switch has moved the item: two open heads.
const LET_GO_DEPOSED: [Action; 18] = [
    Action::ReadSeat(0, 0),
    Action::Crash(1, 2),
    Action::ReadSeat(1, 1),
    Action::SetTarget(2),
    Action::TakeSeat(1, 1, Outcome::Won),
    Action::Crash(1, 1),
    Action::ReadSeat(1, 0),
    Action::Crash(0, 2),
    Action::TakeSeat(1, 0, Outcome::Won),
    Action::ReadSeat(0, 0),
    Action::TakeSeat(0, 0, Outcome::Won),
    Action::Serve(1, 1),
    Action::HandOver,
    Action::Intent(0, 1, Outcome::Won, true),
    Action::LetGo(1, 1),
    Action::Copy(1),
    Action::Switch(0, 1, Outcome::Won),
    Action::Serve(0, 1),
];

/// (B): a member lets an item go only on the `moving` it learned (4.2 step
/// 2; review 2, F7), never on the live record: the deposed member, which
/// cannot have read an intent written after its deposal, does not let go.
#[test]
fn a_let_go_follows_the_members_own_reading_of_moving() {
    let scope = shape_wide();
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    let at = LET_GO_DEPOSED
        .iter()
        .position(|a| matches!(a, Action::LetGo(..)))
        .unwrap();
    let w = replay(Design::Record, scope, Amend::all(), &LET_GO_DEPOSED[..at]);
    assert!(
        model.next_state(&w, LET_GO_DEPOSED[at]).is_none(),
        "{:?} by a member that never read the intent: {}",
        LET_GO_DEPOSED[at],
        trace(&LET_GO_DEPOSED)
    );
    let plant = Ownership {
        design: Design::LetGoFromLiveRow,
        scope,
        amends: Amend::all(),
    };
    let w = replay(
        Design::LetGoFromLiveRow,
        scope,
        Amend::all(),
        &LET_GO_DEPOSED,
    );
    let red = broken(&plant, &w);
    assert!(
        red.contains(&"I8 every move ends"),
        "LetGoFromLiveRow not red on I8: {red:?}"
    );
}

/// `LetGoFromLiveRow` by search (7.2), red on I8: three takes and three
/// crashes, `shape` at its wide budget only. At the PR budget the replay
/// above is its red.
#[test]
fn the_let_go_from_the_live_row_is_red() {
    if wide() {
        planted(Design::LetGoFromLiveRow, shape(), "I8 every move ends");
    }
}

/// (B)'s witness (the CTO's, decisions log 2026-12-19, "CONSENSUS: M2 s2a's
/// two wide reds"): a member that learned the item afresh after an abort,
/// never having read the row `moving`, still reopens the let-go source. An
/// abort mints no epoch, so a "saw it moving" flag would leave such an item
/// unserved for good; this is found, or this fails.
#[test]
fn a_member_seated_after_an_abort_reopens_the_source() {
    let witness = "witness: a member seated after an abort reopens the let-go source";
    let found = [moving(), lost_move(), shape()]
        .into_iter()
        .find_map(|scope| {
            let checker = run(Design::Record, scope, Amend::all(), Some(witness));
            checker
                .discovery(witness)
                .map(|path| (scope.name, trace(&path.into_actions())))
        });
    let (name, path) = found.expect("no member seated after an abort reopens the source");
    eprintln!("{witness} in {name}: {path}");
}
