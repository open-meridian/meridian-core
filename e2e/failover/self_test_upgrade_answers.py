"""The harness's own tests of upgrade_answers.py: how long each component went
unanswered in the ha upgrade, over asks and rolls made here; no cluster. Run by
self_test.py."""

import threading
import unittest
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402
import upgrade_answers as answers  # noqa: E402


def ask(asked, component, pod=None, told=None, said=""):
    """One ask; `pod` None is one not answered, "" one answered by a pod not known."""
    return answers.Ask(asked, asked + 1 if told is None else told, component, pod is not None, pod or "", said)


def roll(*events):
    pods = {"broker-0": {"component": "broker"}, "bor-0": {"component": "bor"}}
    return {"events": [{"at": at, "after": at - 1, "who": who, "what": what} for at, who, what in events], "pods": pods}


class HowLongAComponentWentUnanswered(unittest.TestCase):
    def test_the_first_answer_after_the_broker_began_by_this_release(self):
        kept = [ask(90, "instrument", "new"), ask(101, "instrument", "old"), ask(104, "launcher", "new"),
                ask(105, "instrument"), ask(109, "instrument", "new", told=111), ask(113, "instrument", "new")]
        first = answers.first_answer(kept, "instrument", 100, {"new"})
        # From the ask before it, not answered at 105, to its answer at 111.
        self.assertEqual((first.seconds, first.within, first.pod), (11, 6, "new"))
        self.assertIsNone(answers.first_answer(kept[:4], "instrument", 100, {"new"}))
        self.assertIsNone(answers.first_answer(kept, "dashboard", 100, {"new"}))

    def test_an_answer_by_a_pod_not_known_counts_and_the_first_ask_is_good_to_the_rolls_start(self):
        first = answers.first_answer([ask(103, "dashboard", "")], "dashboard", 100, {"new"})
        self.assertEqual((first.seconds, first.within, first.pod), (4, 4, ""))

    def test_an_ask_made_before_the_broker_began_is_no_answer_after_it(self):
        self.assertIsNone(answers.first_answer([ask(99, "instrument", "new", told=102)], "instrument", 100, {"new"}))

    def test_when_the_broker_began_to_roll(self):
        self.assertEqual(answers.broker_began(roll((5, "bor-0", "going"), (7, "broker-0", "going"), (9, "broker-0", "made"))), 7)
        self.assertIsNone(answers.broker_began(roll((5, "bor-0", "going"))))

    def test_a_job_held_again_is_by_a_pod_of_this_release(self):
        lines = [("a", 99_000), ("b", 103_000), ("c", 108_000), ("d", 120_000)]
        held = answers.first_held(lines, 100, {"b": "old", "c": "new", "d": "new"}.get, {"new"})
        self.assertEqual((held.seconds, held.pod), (8, "new"))
        self.assertIsNone(answers.first_held(lines[:2], 100, lambda job: "", {"new"}))

    def test_the_notes_say_each_and_hold_nothing(self):
        s = Checks()
        kept = [ask(101, "instrument", said="nobody"), ask(103, "instrument", "new"), ask(105, "launcher", "new"),
                ask(106, "dashboard", said="503"), ask(110, "dashboard", said="503")]
        notes = answers.told(kept, roll((100, "broker-0", "going")), 130, [("j", 112_000)], lambda job: "new", {"new"})
        self.assertEqual(s.said, [])
        said = "\n".join(notes)
        self.assertIn("instrument: from the broker's roll to its first answer: 4 s, measured, good to about 3 s "
                      "(new; 1 asks before it not answered, the last said: nobody)", said)
        self.assertIn("launcher (writer and ready, no request asked)", said)
        self.assertIn("dashboard (a sign-in): not answered while asked (2 asks, the last said: 503)", said)
        self.assertIn("analytics", said)
        self.assertIn("an upper limit", said)
        self.assertIn("30 s", notes[0])
        self.assertEqual(len(notes), 5)
        self.assertEqual(len(answers.told(kept, roll(), None, [], lambda job: "", {"new"})), 1)


class WhatIsAsked(unittest.TestCase):
    def pods(self, *images):
        return mock.patch.object(run, "pods", lambda component: [
            {"metadata": {"name": f"{component}-{i}"}, "spec": {"containers": [{"image": image}]}} for i, image in enumerate(images)])

    def test_the_dashboard_is_asked_once_each_pod_is_of_this_release(self):
        class Refused(run.DashboardAsked):
            status, closed = 303, 0

            def forwarded(self):
                return True

            def send(self, *asked, **fields):
                return Refused.status, "", None

            def close(self):
                Refused.closed += 1
        with mock.patch.object(run, "DashboardAsked", Refused):
            with self.pods(run.IMAGE, "theirs"):
                self.assertEqual(run.signed_in_at_this_release()[0], False)
            self.assertEqual(Refused.closed, 0)
            with self.pods(run.IMAGE):
                self.assertEqual(run.signed_in_at_this_release(), (True, "dashboard-0", ""))
            with self.pods(run.IMAGE, run.IMAGE):
                self.assertEqual(run.signed_in_at_this_release(), (True, "", ""))
                Refused.status = 503
                answered, _, said = run.signed_in_at_this_release()
            self.assertFalse(answered)
            self.assertIn("503, for the conductor's sake", said)
            self.assertEqual(Refused.closed, 3)

    def test_a_component_is_asked_at_each_pod_of_this_release(self):
        def answering(serving):
            return mock.patch.object(run, "answering", lambda component, avoid: {} if f"{component}-{serving}" in avoid else {"ok": 1})
        with self.pods("theirs", run.IMAGE, run.IMAGE):
            with answering(2):
                self.assertEqual(run.answered_by_this_release("launcher"), (True, "launcher-2", ""))
            with answering(0):
                self.assertEqual(run.answered_by_this_release("launcher")[0], False)

    def test_the_standing_job_is_held_by_a_coordinator_of_this_release(self):
        ours = "docker.io/library/meridian-analytics:local"

        def judged(held, holders, now=ours):
            s = Checks()
            with self.pods("ghcr.io/open-meridian/meridian-analytics:0.31.0", now), \
                    mock.patch.object(run, "NODE_IMAGES", [run.IMAGE, ours]), mock.patch.object(run, "standing_held", lambda: held), \
                    mock.patch.object(run, "standing_holder", lambda job: holders.get(job, "")), \
                    mock.patch.object(run, "coordinators_said", lambda: "their lines"), \
                    mock.patch.object(run, "happens", lambda ready, seconds, every: ready()):
                run.standing_by_this_release(s)
            return [ok for ok, _ in s.said]
        holders = {"a": "analytics-coordinator-0", "b": "analytics-coordinator-1"}
        self.assertEqual(judged(["a", "b"], holders), [True])
        self.assertEqual(judged(["b", "a"], holders), [False])
        self.assertEqual(judged(["b", "c"], holders), [False])
        self.assertEqual(judged([], holders), [False])
        # A coordinator on the runtime's image is not of this release's own.
        self.assertEqual(judged(["a", "b"], holders, now=run.IMAGE), [False])

    def test_each_component_is_of_its_own_image(self):
        named = ["registry:5000/meridian-runtime:local", "registry:5000/meridian-analytics:local"]
        for component, own in (("analytics-coordinator", named[1]), ("analytics-worker", named[1]), ("launcher", named[0]),
                               ("dashboard", named[0]), ("lake", named[0])):
            self.assertEqual(answers.own_image(component, named[0], named), own, component)
        # None named: the runtime's, as every component's, and analytics is then of no release this run knows.
        self.assertEqual(answers.own_image("analytics-coordinator", named[0], []), named[0])


class TheAskingThread(unittest.TestCase):
    def test_an_ask_that_raises_is_kept_and_the_next_is_asked(self):
        asked, enough = [], threading.Event()

        def stopped():
            asked.append("stopped")
            raise SystemExit("not signed in")

        def broken():
            asked.append("broken")
            raise ValueError("no JSON")

        def answered():
            asked.append("answered")
            if len(asked) >= 6:
                enough.set()
            return True, "new", ""
        asks = answers.Asking({"dashboard": stopped, "launcher": broken, "instrument": answered}, every=0.001).start()
        self.assertTrue(enough.wait(10))
        kept = asks.stop()
        self.assertEqual(asked[:6], ["stopped", "broken", "answered"] * 2)
        self.assertEqual([(a.component, a.answered) for a in kept[:3]],
                         [("dashboard", False), ("launcher", False), ("instrument", True)])
        self.assertIn("not signed in", kept[0].said)
        self.assertFalse(asks.thread.is_alive())
        count = len(asked)
        self.assertIs(asks.stop(), kept)
        self.assertEqual(len(asked), count)

    def test_one_ask_a_second_at_most(self):
        times, enough = [], threading.Event()

        def answered():
            times.append(answers.time.monotonic())
            if len(times) == 3:
                enough.set()
            return True, "new", ""
        asks = answers.Asking({"instrument": answered}, every=0.05).start()
        self.assertTrue(enough.wait(10))
        asks.stop()
        self.assertTrue(all(b - a >= 0.045 for a, b in zip(times, times[1:])))

    def test_stopped_before_it_was_started(self):
        self.assertEqual(answers.Asking({}).stop(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
