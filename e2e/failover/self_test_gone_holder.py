"""The harness's own tests of the published release's gone holder of a
Lease, at the check after the upgrade (e2e/cluster/rolls_published.py,
`gone_holder`; broker_logins.py, `Logins._seated`); no cluster. Run by
self_test.py.

The lines are merge queue run 52657159698's (the ha upgrade job,
162960782736), the upgrade, watched from 02:08:59.8: launcher-57b685bb4f-q947z,
the published release's standby, seen going 19 s in; the Lease held by
nobody at 25 s, its writer m2ccf having let it go; held by q947z at 28 s;
q947z gone at 50 s. The check read the Lease at 02:09:53.65, still naming
q947z, and n4hhv, of this checkout, held it by the rollback's start.
"""

import json
import unittest

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import broker_logins as logins  # noqa: E402
import rolls  # noqa: E402
import rolls_published  # noqa: E402

FULL = "fo-meridian-runtime"
LEASE = f"{FULL}-launcher"
WRITER, STANDBY = f"{LEASE}-57b685bb4f-m2ccf", f"{LEASE}-57b685bb4f-q947z"
NEW = f"{LEASE}-794d579bf9-n4hhv"
OURS, THEIRS = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:e3dd285"
BEGAN = rolls.said_at("2026-12-30T02:08:59.800Z ")
LOOKED = rolls.said_at("2026-12-30T02:09:53.650Z ")
RENEWED = "2026-12-30T02:09:48.800000Z"
RULE = "after the upgrade: every Lease is held by a pod of this release"


def pod(name, image=OURS, going=False):
    return {"metadata": {"name": name, **({"deletionTimestamp": "now"} if going else {})},
            "spec": {"containers": [{"image": image}]}}


def lease(holder, renewed=RENEWED, lasts=6, name=LEASE):
    spec = {"holderIdentity": holder and f"{holder}_18f5", "leaseTransitions": 7, "renewTime": renewed,
            "leaseDurationSeconds": lasts}
    return {"metadata": {"name": name}, "spec": {k: v for k, v in spec.items() if v is not None}}


def watched(going=19, took=28, image=THEIRS, name=LEASE):
    """The upgrade's roll as the watch kept it: the standby seen going
    `going` s in, and holding `took` s in, the look before 3 s earlier."""
    events = [{"at": BEGAN + going, "what": "going", "who": STANDBY},
              {"at": BEGAN + 25, "what": "holder", "who": name, "held": "", "after": BEGAN + 23},
              {"at": BEGAN + took, "what": "holder", "who": name, "held": STANDBY, "after": BEGAN + took - 3},
              {"at": BEGAN + 50, "what": "gone", "who": STANDBY, "after": BEGAN + 49}]
    return {"first": {"at": BEGAN, "pods": {WRITER: {"going": False}, STANDBY: {"going": False}}},
            "events": sorted(events, key=lambda e: e["at"]), "pods": {STANDBY: {"images": [image]}}}


def judged(roll="red", version=rolls_published.LACKING, at=LOOKED, first=None, then=NEW, there=(), handed=True):
    """The check after the upgrade, the Lease as `first` at the look and held
    by `then` once the check has waited: `(passed, its words, the allowed
    lines, the seconds it waited)`. `there` are pods beside this checkout's."""
    s, now, read = Checks(), {"at": at, "waited": 0.0}, []
    first = lease(STANDBY) if first is None else first

    def kubectl(*asked):
        if "leases.coordination.k8s.io" in asked:
            read.append(now["at"])
            return json.dumps({"items": [first if now["waited"] == 0 else
                                         lease(then, name=first["metadata"]["name"])]})
        return json.dumps({"data": {"runtime": "u", "runtime-password": "p"}}) if asked[2] == "b" else ""
    pods = [pod(NEW), pod(f"{LEASE}-794d579bf9-j4vkg"), *there]
    each = logins.Logins(s, kubectl, lambda: [], lambda: pods, "b", "v3")
    each.theirs = {THEIRS}
    each.clock = lambda: now["at"]
    each.wait = lambda seconds: now.update(at=now["at"] + seconds, waited=now["waited"] + seconds)
    each._seated("after the upgrade", (watched() if roll == "red" else roll, version) if handed else None)
    (ok, what), = [(ok, what) for ok, what in s.said if RULE in what]
    return ok, what, [note for note in s.notes if "allowed, for the published release alone" in note], now["waited"]


class ThePublishedReleasesGoneHolder(unittest.TestCase):
    def test_the_red_runs_own_lines_are_allowed_by_name_and_judged_again(self):
        ok, what, allowed, waited = judged()
        self.assertTrue(ok, what)
        # 02:09:48.8, the Lease's 6 s and two looks: 02:09:56.8, 3.15 s after the check's look.
        self.assertAlmostEqual(waited, 3.15, places=2)
        self.assertEqual(len(allowed), 1)
        for said in (STANDBY, f"of the published release {rolls_published.LACKING} and gone", "seen going +19s",
                     "holding +28s", f"its own renewTime {RENEWED} and 6s", "waited 3.1s and judged again"):
            self.assertIn(said, allowed[0])

    def refused(self, why, lease=LEASE, **how):
        ok, what, allowed, waited = judged(**how)
        self.assertFalse(ok, f"{why}: {what}")
        self.assertIn(f"{lease} is held by", what)
        self.assertEqual((allowed, waited), ([], 0.0), f"{why}: a fault at once, nothing waited for")

    def test_each_term_broken_is_a_fault_at_once(self):
        self.refused("its holder still there, going", there=[pod(STANDBY, THEIRS, going=True)])
        self.refused("a pod of this checkout's image", roll=watched(image=OURS))
        self.refused("an image the watch did not keep", roll={**watched(), "pods": {}})
        self.refused("a chart newer than the last known to lack the fix", version="0.1.1049")
        self.refused("a chart not known", version="")
        self.refused("not seen going when it took the Lease", roll=watched(going=40))
        self.refused("the watch not handed over", handed=False)
        self.refused("held by nobody", first=lease(""))
        self.refused("past its own renewTime, its duration and two looks, and still naming it",
                     at=rolls.said_at("2026-12-30T02:09:57.300Z "))
        self.refused("seen going and holding first at one look", roll=watched(going=28))
        self.refused("the book's Lease, the same in all else", first=lease(STANDBY, name=f"{FULL}-bor"),
                     roll=watched(name=f"{FULL}-bor"), lease=f"{FULL}-bor")
        self.refused("a Lease that says no renewTime", first=lease(STANDBY, renewed=None))
        self.refused("a Lease that says no duration", first=lease(STANDBY, lasts=None))
        other = watched()
        other["events"].append({"at": BEGAN + 51, "what": "holder", "who": LEASE, "held": WRITER, "after": BEGAN + 50})
        self.refused("another holder since the take the watch saw", roll=other)

    def test_past_its_duration_and_inside_the_two_looks_it_still_waits(self):
        """A standby counts the lapse from when it saw the last renewal, a
        look late at most, and finds it at a look."""
        for at, waits in (("2026-12-30T02:09:54.900Z ", 1.9), ("2026-12-30T02:09:56.000Z ", 0.8)):
            ok, what, allowed, waited = judged(at=rolls.said_at(at))
            self.assertTrue(ok, what)
            self.assertAlmostEqual(waited, waits, places=2)
            self.assertEqual(len(allowed), 1)

    def test_judged_again_a_pod_of_this_release_holds_it_or_it_is_a_fault(self):
        for then in (STANDBY, "", WRITER):
            ok, what, allowed, waited = judged(then=then)
            self.assertFalse(ok, what)
            self.assertIn(f"{LEASE} is held by {then or 'nobody'}", what)
            self.assertEqual(len(allowed), 1, "what it waited for is said, beside the fault")
            self.assertGreater(waited, 0)

    def test_the_run_hands_the_upgrades_watch_and_chart_over(self):
        import pathlib
        run = (pathlib.Path(__file__).parent / "run.py").read_text()
        self.assertIn('logins.upgraded((roll, next(iter(PUBLISHED[2:]), "")))', run)
