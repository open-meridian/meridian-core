"""The cases of a Lease taken by a pod already going (rolls_going.py). Run
by `rollout.py --self-test`, beside rolls_self_test.py, which is at its
size.

The planted fault is PR CI 52650467725's (the ha upgrade job,
162943495527), the rollback: launcher-794d579bf9-grl94, this checkout's
standby, was seen going 15 s into the roll and held the launcher's Lease at
the next look that changed, 19 s in, its writer kw7vl going; it was gone at
43 s, and launcher-57b685bb4f-kfxlr, the published release's, held the
Lease at 47 s. The one-look case is PR CI 52519737531's (162497587064), the
rollback: launcher-794d579bf9-nkk2r seen going and holding at one look.
"""

import pathlib
from unittest import mock

import rolls
import rolls_going
from rolls_self_test import FULL, OURS, THEIRS, driven, pod

WRITER, STANDBY = f"{FULL}-launcher-794d579bf9-kw7vl", f"{FULL}-launcher-794d579bf9-grl94"
NEW, LATER = f"{FULL}-launcher-57b685bb4f-kfxlr", f"{FULL}-launcher-57b685bb4f-ptkxc"
RULE = "no pod of this checkout's release took a Lease once the watch saw it going"


def rolled_back(image=OURS, one_look=False, taker=STANDBY, kept=True, gone=False):
    """The launcher's rollback as the watch saw it, a look each: its
    standby going, then (`one_look`: at that same look) holding the Lease
    its writer let go, then gone, and a published pod holding. `image` is
    the standby's; `taker` who took the Lease the writer let go; `kept`
    false and it gave the Lease up by the look after its take, a published
    pod holding; `gone` and it was gone by that look, the Lease naming it."""
    def old(name, going=False):
        return pod(name, image if name == STANDBY else OURS, going=going, component="launcher")
    new = [pod(NEW, THEIRS, component="launcher"), pod(LATER, THEIRS, component="launcher")]
    looks = [([old(WRITER), old(STANDBY)], WRITER),
             ([old(WRITER), old(STANDBY, going=True), *new], taker if one_look else WRITER),
             ([old(WRITER, going=True), old(STANDBY, going=True), *new], taker),
             (new if gone else [old(STANDBY, going=True), *new], taker if kept else NEW),
             (new, taker if kept else NEW),
             (new, NEW)]
    with mock.patch.object(rolls, "Rolls", rolls_going.Rolls):
        return driven([(pods, {"launcher": holder}) for pods, holder in looks], leased=("launcher",), stepping=())[0]


def judged(s):
    return [(ok, what) for ok, what in s.checked if RULE in what]


def a_pod_of_this_release_that_takes_a_lease_while_going_is_a_fault(holds):
    """The planted fault, through `Rolls` as the run drives it."""
    said = judged(rolled_back())
    holds(len(said) == 1 and not said[0][0]
          and f"{STANDBY} took the launcher's Lease between +1s and +2s, seen going +1s, and gone +4s, the Lease still naming it" in said[0][1],
          True,
          f"the rollback of 162943495527: grl94, seen going, then holding the launcher's Lease, is a fault ({said})")


def a_take_in_flight_when_the_stop_lands_is_given_up_and_no_fault(holds):
    """Ruled 2026-11-15: the take finishes and the Lease is given up."""
    s = rolled_back(kept=False)
    told = [note for note in s.noted if STANDBY in note and "gave it up by the next look" in note
            and note.endswith("; not judged")]
    holds(judged(s) == [(True, f"the roll: {RULE}")] and len(told) == 1, True,
          f"seen going, then holding at one look alone: a take in flight, printed, not judged ({judged(s)} {s.noted})")
    said = judged(rolled_back(gone=True))
    holds(len(said) == 1 and not said[0][0] and "gone +3s, the Lease still naming it" in said[0][1], True,
          f"gone at the look after its take, the Lease still naming it, is a fault ({said})")


def only_what_the_watch_shows_is_judged(holds):
    s = rolled_back(one_look=True)
    told = [note for note in s.noted if STANDBY in note and "in one look" in note and note.endswith("; not judged")]
    holds(judged(s) == [(True, f"the roll: {RULE}")] and len(told) == 1, True,
          f"seen going and holding in one look, the order is not seen: printed, not judged ({judged(s)} {s.noted})")
    s = rolled_back(image=THEIRS)
    holds(judged(s) == [(True, f"the roll: {RULE}")] and not [n for n in s.noted if "in one look" in n], True,
          f"a pod of the published release is not this checkout's to mend: nothing said of it here ({judged(s)})")
    s = rolled_back(taker=NEW)
    holds(judged(s) == [(True, f"the roll: {RULE}")], True,
          f"a pod not going that takes the Lease its writer let go is the roll as ruled ({judged(s)})")


def a_pod_made_again_under_its_name_is_a_new_pod(holds):
    """A StatefulSet's pod: going, gone, made again, then holding."""
    first = {"at": 100.0, "pods": {"lake-0": {"going": True}}}
    events = [{"at": 101.0, "what": "made", "who": "lake-0", "images": [OURS], "after": 100.0},
              {"at": 103.0, "what": "holder", "who": f"{FULL}-lake", "held": "lake-0", "after": 102.0}]
    roll = {"first": first, "events": events, "pods": {"lake-0": {"images": [OURS]}}, "last": {"at": 104.0}}
    holds(rolls_going.taken_while_going(roll, ["lake"], OURS, FULL) == ([], []), True,
          "a pod made again since it was seen going is not that pod")
    roll["events"] = events[1:]
    faults, unsure = rolls_going.taken_while_going(roll, ["lake"], OURS, FULL)
    holds(len(faults) == 1 and "seen going +0s" in faults[0] and not unsure, True,
          f"one going at the roll's first look, holding later, is judged ({faults} {unsure})")
    holds(rolls_going.taken_while_going(roll, ["bor"], OURS, FULL) == ([], []), True,
          "a Lease no leased store's is not asked")


def the_ha_upgrade_run_holds_every_roll_to_it(holds):
    """The run's rolls are this module's: each `ROLLS.end` judges it."""
    run = (pathlib.Path(__file__).parents[1] / "failover" / "run.py").read_text()
    holds("ROLLS = rolls_going.Rolls(" in run and "rolls.Rolls(" not in run.replace("rolls_going.Rolls(", ""), True,
          "e2e/failover/run.py makes its rolls with rolls_going.Rolls, and no other")


def self_test(holds):
    a_pod_of_this_release_that_takes_a_lease_while_going_is_a_fault(holds)
    a_take_in_flight_when_the_stop_lands_is_given_up_and_no_fault(holds)
    only_what_the_watch_shows_is_judged(holds)
    a_pod_made_again_under_its_name_is_a_new_pod(holds)
    the_ha_upgrade_run_holds_every_roll_to_it(holds)
