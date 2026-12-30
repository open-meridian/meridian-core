"""e2e-cluster-reconfigure's two parts against its whole run, no cluster
(reconfigure_parts.py): run.main() driven as each, every wait and command
stood in for. The moves' own checks are the run's; each other step says one
check in its name. Imported by self_test.py."""

import contextlib
import io
import types
import unittest
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import reconfigure_parts  # noqa: E402
import run  # noqa: E402  (it puts tools/ on the path)
import ci_tier  # noqa: E402

# The steps run.py makes in a function of their own.
STEPS_OWN = {"internal TLS": "tls_turned_on", "the archive": "archived_in_tolerant",
             "the group counts": "group_counts", "the start setting lowered": "start_setting_lowered",
             "two groups, two databases": "two_groups_two_databases", "the restore": "restored_to_a_time"}
# What the run waits for or asks the cluster, answered as a run that holds.
ANSWERED = {
    "nodes": [{"metadata": {"labels": {"topology.kubernetes.io/zone": zone}}} for zone in run.ZONES],
    "install": None, "first_run": None, "driver_fixtures": None, "page_entitled": None, "properties": None,
    "driver_history": None, "floor_written": None, "floor_stands": None, "shape_marked": None, "migrated": None,
    "upgrade_rolled_out": None, "connections_held": None, "member_now": None, "figure": None, "claim": None,
    "cluster_said": None, "settled_everywhere": True, "acks_again": True, "wait_for": None,
    "driver_rpo_held": {}, "rpo_extra": {}, "store_rpo": {}, "record_now": {}, "write_ahead_last": 0,
    "write_ahead_points": {}, "jetstream_servers": [], "psql": "0",
}


class Hook:
    seen = ()

    def __init__(self, _):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def told(self):
        return ""


def taken(part, steps=None):
    """The steps a run of `part` takes, in order, its checks' texts, and
    those that did not hold."""
    order, said = [], Checks()
    said.failures = []
    upgrades = []

    def upgrade(*sets):
        target = sets[0].partition("=")[2]
        # The first move to ha is two upgrades: the chart asks for the second.
        if not upgrades or upgrades[-1] != target or target != "ha":
            order.append(("back to ha" if "tolerant" in upgrades else "to ha") if target == "ha" else "to tolerant")
        upgrades.append(target)
        return types.SimpleNamespace(returncode=0, stdout=b"upgrade again with the same values", stderr=b"")

    def own(step):
        def act(s):
            order.append(step)
            s.check(True, f"{step}: its own checks")
        return act

    def claims():
        later = "9999-01-01T00:00:00Z"
        return {f"jetstream-{n}": later for n in range(3)} if run.SHAPE == "ha" else {}

    stood = {name: (lambda *_, _is=answer, **__: _is) for name, answer in ANSWERED.items()}
    stood |= {function: own(step) for step, function in STEPS_OWN.items()}
    stood |= {"upgrade": upgrade, "jetstream_claims": claims, "HookLog": Hook, "Scorecard": lambda: said,
              "happens": lambda ready, *_, **__: ready(), "verdict": lambda s: s,
              "under_patroni": lambda: bool(upgrades),
              # A stream made again by each move to ha, under its own identity.
              "write_ahead_places": lambda: {str(at): 0 for at, step in enumerate(order) if step.endswith("to ha")},
              "PROFILE": "reconfigure", "DRIVEN": True, "REBALANCED": False, "TLS": False, "SHAPE": "tolerant",
              "UPGRADE_FROM": "", "RECONFIGURE_PART": part}
    with contextlib.ExitStack() as stack:
        for name, stand_in in stood.items():
            stack.enter_context(mock.patch.object(run, name, stand_in))
        stack.enter_context(mock.patch.object(run.chart_restricted, "cluster", lambda *_: 0))
        stack.enter_context(mock.patch.object(reconfigure_parts, "STEPS", steps or reconfigure_parts.STEPS))
        stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        run.main()
    return order, {what for _, what in said.said}, [what for ok, what in said.said if not ok]


def faults(steps=None):
    """Why the two parts are not the whole run cut in two, or nothing."""
    whole, texts, _ = taken("", steps)
    parts = {part: taken(part, steps) for part in reconfigure_parts.PARTS}
    # The setup alone: what both parts may say.
    only_setup = {step: ("1",) * (step in reconfigure_parts.SETUP) for step in reconfigure_parts.STEPS}
    shared = taken("1", only_setup)[1]
    found = [f"{step} is in no part" for step in whole if not any(step in order for order, _, _ in parts.values())]
    found += [f"{step} is in both parts" for step in whole if step not in reconfigure_parts.SETUP
              and all(step in order for order, _, _ in parts.values())]
    found += [f"part {part} takes its steps out of the whole run's order: {order}"
              for part, (order, _, _) in parts.items() if order != [step for step in whole if step in order]]
    said = set().union(*(texts_ for _, texts_, _ in parts.values()))
    found += [f"no part checks: {what}" for what in sorted(texts - said)]
    found += [f"a part alone checks: {what}" for what in sorted(said - texts)]
    both = set.intersection(*(texts_ for _, texts_, _ in parts.values()))
    found += [f"both parts check: {what}" for what in sorted(both - shared)]
    return found


class TheTwoPartsHoldTheWholeRun(unittest.TestCase):
    """The settings run hit its limit in PR 277's CI with every check ok, and
    was cut in two: every check it makes is made in one part or the other."""

    def test_the_whole_run_takes_every_step_in_its_order(self):
        order, _, missed = taken("")
        self.assertEqual(order, list(reconfigure_parts.STEPS))
        self.assertEqual(missed, [])

    def test_every_step_and_check_is_in_one_part_but_the_setup_both_need(self):
        self.assertEqual(faults(), [])
        for part in reconfigure_parts.PARTS:
            self.assertEqual(taken(part)[2], [])

    def test_a_step_in_neither_part_or_in_both_is_refused(self):
        for step in reconfigure_parts.STEPS:
            self.assertIn(f"{step} is in no part", faults(reconfigure_parts.STEPS | {step: ()}))
        in_both = faults(dict.fromkeys(reconfigure_parts.STEPS, reconfigure_parts.PARTS))
        for step in reconfigure_parts.STEPS:
            self.assertEqual(f"{step} is in both parts" in in_both, step not in reconfigure_parts.SETUP, step)

    def test_the_restore_is_with_the_base_backup_it_starts_from(self):
        self.assertEqual(reconfigure_parts.STEPS["the restore"], reconfigure_parts.STEPS["the archive"])

    def test_ci_runs_every_part_once_and_tells_each_which_it_is(self):
        ran = [str(job.get("part")) for job in ci_tier.CLUSTERS if job["target"] == "e2e-cluster-reconfigure"]
        self.assertEqual(ran, list(reconfigure_parts.PARTS))
        with open(ci_tier.ROOT / ".github/workflows/ci.yaml", encoding="utf-8") as workflow:
            steps = workflow.read()
        self.assertIn("RECONFIGURE_PART: ${{ matrix.target == 'e2e-cluster-reconfigure' && matrix.part || '' }}", steps)
        self.assertIn('${RECONFIGURE_PART:+E2E_RECONFIGURE_PART="$RECONFIGURE_PART"}', steps)

    def test_a_part_of_another_run_or_a_third_part_is_refused(self):
        self.assertEqual([reconfigure_parts.refused(p, "reconfigure") for p in ("", "1", "2")], ["", "", ""])
        self.assertIn("not '3'", reconfigure_parts.refused("3", "reconfigure"))
        self.assertIn("not of PROFILE=ha", reconfigure_parts.refused("1", "ha"))
        self.assertEqual(reconfigure_parts.refused("", "ha"), "")
