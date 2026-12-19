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
fn record_control_twice_shared() {
    holds(shared(one_group(control_twice())));
}

#[test]
fn record_lost_move_shared() {
    holds(shared(lost_move()));
}

#[test]
fn record_lost_move_one_db_shared() {
    holds(shared(one_db(lost_move())));
}

/// `restore` with both items in database 0: database 1 holds no head until
/// a move's copy makes one, so N1 has nothing to compare there (open line
/// 10.14, "a database added and never written"). The model reaches it: a
/// member the restore's stop missed makes the moved item's head there under
/// its old token and commits (red on I9). 10.14 says a per-database
/// generation row would close it and is a mechanism: the proposal path.
/// Recorded, not fixed (the brief: a red the ruling did not foresee).
#[test]
fn a_database_never_written_is_open_line_10_14() {
    let scope = shared(restore());
    let checker = run(Design::Record, scope, Amend::all(), Some("I9 the generation"));
    let path = checker
        .discovery("I9 the generation")
        .unwrap_or_else(|| panic!("10.14 not reached in {}: strike the test", scope.name));
    let actions = path.into_actions();
    eprintln!("10.14: {}", trace(&actions));
    assert!(
        shown(&actions, &["Copy", "Switch", "Restore", "Serve", "Commit"]),
        "{}",
        trace(&actions)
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
            Action::LetGo(1, 0),
        ],
    );
    let h = w.members[1].held[0].expect("the let-go item is still held");
    assert!(!h.served && h.moving, "{h:?}");
    let act = Action::Commit(1, 1, Reads::Group);
    assert!(model.next_state(&w, act).is_none(), "{act:?} admitted");
    // An act on its own item alone goes on.
    assert!(model.next_state(&w, Action::Commit(1, 1, Reads::Item)).is_some());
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
    assert!(model.next_state(&w, *last).is_none(), "{}", trace(&STRAGGLER));
    let w = model.next_state(&w, Action::Serve(0, 1)).expect("the check");
    assert!(w.named & 1 != 0, "item 0 not named");
    assert!(model.next_state(&w, *last).is_none(), "the source reopened");
    let red = broken(&model, &w);
    assert!(red.is_empty(), "{red:?}: {}", trace(&STRAGGLER));
}
