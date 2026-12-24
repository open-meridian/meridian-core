"""rolls.py's own tests, no cluster: run by `python3 e2e/cluster/rollout.py
--self-test` (make e2e-harness-check). Each roll is a run of looks a
stand-in for kubectl answers, watched by the Watch the cluster runs use,
and each rule is held to planted violations."""

import json
import time
from types import SimpleNamespace

import rolls

FULL = "fo-meridian-runtime"
OURS, THEIRS = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:e3dd285"
CAUSE = ('ERROR meridian_member::member: stepping down: this member no longer writes component="bor" '
         'why="the broker refuses this writer\'s subscriptions"')
# A refused writer's last lines, whole: the bus's refusal on its connection,
# the connection made again, the refusal there, and its cause.
REFUSAL = "ERROR meridian_bus::nats::refused: the broker refused a subscription error=permissions violation"
AGAIN = (" WARN meridian_member::member::asked: the broker has refused this member on this connection for a "
         "lease duration: making its connection again component=\"bor\" connection=1")
STEPPED = [REFUSAL, AGAIN, REFUSAL, CAUSE]
BROKERS = [f"broker-{n}" for n in range(3)]


def stamped(at, line):
    """A log line as `kubectl logs --timestamps` gives it, said `at` seconds
    into a roll whose first look is at 100 on the watch's clock."""
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(100 + at)) + f".{round(at % 1 * 1000):03}Z {line}"


def word(at, why, connection=1, level=" INFO"):
    """A standby's word of its readiness (crates/member/src/member/asked.rs),
    as tracing prints it."""
    return stamped(at, f"{level} meridian_member::member::asked: a standby: {why} connection={connection}")


def brokers(rolled=0, ready=True):
    """The broker's three servers, the first `rolled` of them rolled back."""
    return [pod(name, THEIRS if n < rolled else OURS, ready=ready or n >= rolled, component="broker")
            for n, name in enumerate(BROKERS)]


def pod(name, image=OURS, ready=True, going=False, restarts=0, ended=None, component=None):
    component = component or name.split("-")[0]
    last = {"lastState": {"terminated": {"exitCode": ended}}} if ended is not None else {}
    return {"metadata": {"name": name, "labels": {"meridian.dev/component": component},
                         **({"deletionTimestamp": "2026-12-23T00:00:00Z"} if going else {})},
            "spec": {"containers": [{"name": component, "image": image}]},
            "status": {"conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                       "containerStatuses": [{"name": component, "restartCount": restarts, **last}]}}


def watched(looks, before=(), last=()):
    """The roll a Watch keeps of `looks`, each `(pods, {component: holder})`
    a second apart; `before` what a restarted container said, by pod, and
    `last` what a going pod said."""
    now = {"at": 0}

    def kubectl(args, **_):
        pods, holders = looks[min(now["at"], len(looks) - 1)]
        if "pods" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": pods}))
        if "leases" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{component}"}, "spec": {"holderIdentity": held and f"{held}_17"}}
                for component, held in holders.items()]}))
        said = dict(before if "--previous" in args else last).get(args[4], [])
        return SimpleNamespace(returncode=0 if said else 1, stdout="\n".join(said))
    watch = rolls.Watch("ns", "fo", run=kubectl, clock=lambda: 100.0 + now["at"])
    for at in range(len(looks)):
        now["at"] = at
        watch.look()
    return watch.stop()


def rolled_back(stepped=None, held="bor-old-1", extra=()):
    """The book's rollback across the grammar change as it is ruled to go:
    its standby deleted first, its kept writer `bor-new-w` refused, stepped
    down (`stepped`: its restarts and exit as each look after sees them)
    and a published pod its Lease's holder."""
    count, ended = stepped or (1, 75)
    old = [pod("bor-old-1", THEIRS, ready=False), pod("bor-old-2", THEIRS, ready=False)]
    return [
        ([pod("bor-new-w"), pod("bor-new-s"), *brokers(0), *extra], {"bor": "bor-new-w"}),
        ([pod("bor-new-w"), pod("bor-new-s", going=True), pod("bor-old-1", THEIRS), *brokers(1), *extra],
         {"bor": "bor-new-w"}),
        ([pod("bor-new-w"), *old, *brokers(3), *extra], {"bor": "bor-new-w"}),
        ([pod("bor-new-w", ready=False, restarts=count, ended=ended), *old, *brokers(3), *extra], {"bor": ""}),
        ([pod("bor-new-w", going=True, restarts=count, ended=ended), pod("bor-old-1", THEIRS),
          pod("bor-old-2", THEIRS), *brokers(3), *extra], {"bor": held}),
        ([pod("bor-old-1", THEIRS), pod("bor-old-2", THEIRS), *brokers(3), *extra], {"bor": held}),
    ]


def a_rollback_across_the_grammar_allows_the_kept_writers_one_step_down_and_no_other_restart(holds):
    """M2 4.1.2: the kept writer of the upgraded release, refused by the
    rolled-back broker, ends once with 75 saying why. Allowed across the
    grammar change alone; every other restart stays a fault."""
    said = {"bor-new-w": ["a line before", *STEPPED]}

    def judged(looks, across=True, before=said, leased=("bor",)):
        return rolls.restarts_as_ruled(watched(looks, before=before.items()), leased, OURS, FULL, across=across)
    faults, allowed = judged(rolled_back())
    holds(not faults and len(allowed) == 1 and "bor-new-w/bor" in allowed[0], True,
          f"across the grammar change the kept writer's one exit with 75, saying why, is allowed ({faults}; {allowed})")
    for what, (faults, allowed) in (
            ("in a rollback not across the grammar change", judged(rolled_back(), across=False)),
            ("ended with 1", judged(rolled_back(stepped=(1, 1)))),
            ("restarted twice between two looks", judged(rolled_back(stepped=(2, 75)))),
            ("not saying why it ended", judged(rolled_back(), before={"bor-new-w": STEPPED[:3]})),
            ("its log, whole, showing no refusal by the broker",
             judged(rolled_back(), before={"bor-new-w": ["a line before", CAUSE]})),
            ("its log showing the broker's refusal on its first connection only",
             judged(rolled_back(), before={"bor-new-w": [REFUSAL, AGAIN, CAUSE]})),
            ("its last words not read", judged(rolled_back(), before={})),
            ("of a store with no Lease", judged(rolled_back(), leased=()))):
        holds(len(faults) == 1 and not allowed, True, f"the same exit {what} is a fault ({faults}; {allowed})")
    # The same pod a second time, the standby that never held the Lease, a
    # published pod, and another component's: each a fault beside the one.
    again = rolled_back()
    again[4] = ([pod("bor-new-w", ready=False, restarts=2, ended=75), *again[3][0][1:]], {"bor": ""})
    again[5] = again[4]
    faults, allowed = judged(again)
    holds(len(faults) == 1 and "since its step-down before" in faults[0] and len(allowed) == 1, True,
          f"a second step-down of the same pod, the roll not seeing it hold the Lease between, is a fault ({faults})")
    # Its last lines read to their limit and not reaching back to the
    # refusals: allowed, and said.
    long = {"bor-new-w": ["a line"] * (rolls.BEFORE - 1) + [CAUSE]}
    faults, allowed = judged(rolled_back(), before=long)
    holds(not faults and len(allowed) == 1 and "not reaching back" in allowed[0], True,
          f"a step-down whose last lines do not reach back to its refusals is allowed, and said ({faults}; {allowed})")
    # With no server of the broker seen at the roll's start, none is allowed.
    faults, allowed = judged([([p for p in pods if p["metadata"]["name"] not in BROKERS], holders)
                              for pods, holders in rolled_back()])
    holds(len(faults) == 1 and "the broker has 0 server(s)" in faults[0], True,
          f"a step-down is counted against the broker's servers as the roll first saw them ({faults})")
    standby = rolled_back()
    standby[1] = ([pod("bor-new-w"), pod("bor-new-s", ready=False, restarts=1, ended=75)], {"bor": "bor-new-w"})
    faults, _ = judged(standby[:2], before={"bor-new-s": [CAUSE]})
    holds(len(faults) == 1 and "did not see it hold" in faults[0], True,
          f"a pod that never held the Lease ending so is a fault ({faults})")
    for what, extra, after in (
            ("a published pod", pod("bor-old-9", THEIRS), pod("bor-old-9", THEIRS, restarts=1, ended=75)),
            ("another component's pod", pod("dashboard-a"), pod("dashboard-a", restarts=1, ended=75))):
        looks = rolled_back(extra=[extra])
        looks[3:] = [([after if p is extra else p for p in pods], holders) for pods, holders in looks[3:]]
        faults, allowed = judged(looks, before={**said, after["metadata"]["name"]: [CAUSE]})
        holds(len(faults) == 1 and after["metadata"]["name"] in faults[0] and len(allowed) == 1, True,
              f"{what} restarting beside the kept writer is a fault ({faults})")
    looks = rolled_back(stepped=(0, None), extra=[pod("bor-old-9", THEIRS)])
    looks[3:] = [([p if p["metadata"]["name"] != "bor-old-9" else pod("bor-old-9", THEIRS, restarts=3, ended=1)
                   for p in pods], holders) for pods, holders in looks[3:]]
    for refusing, want in ((("bor",), 0), ((), 1)):
        faults, _ = rolls.restarts_as_ruled(watched(looks), ("bor",), OURS, FULL, refusing=refusing)
        holds(len(faults) == want, True, f"a rolled-back pod ending on a schema ahead of it is judged here only "
              f"where its store's rollback is not ruled ({refusing}: {faults})")
    faults, _ = rolls.restarts_as_ruled(rolls.Watch("ns", "fo", run=lambda *a, **k: SimpleNamespace(
        returncode=1, stdout="")).stop(), ("bor",), OURS, FULL, across=True)
    holds(len(faults) == 1 and "never looked at" in faults[0], True, f"a roll never looked at is a fault ({faults})")
    # And then a published pod holds the Lease, ready.
    for held, want in (("bor-old-1", True), ("bor-new-w", False), ("", False), ("bor-gone", False)):
        last = rolls.look(*[[pod("bor-new-w"), pod("bor-old-1", THEIRS)], [
            {"metadata": {"name": f"{FULL}-bor"}, "spec": {"holderIdentity": held and f"{held}_1"}}]], 0)
        left = rolls.seats_passed(last["holders"], last["pods"], ("bor",), OURS, FULL)
        holds(not left, want, f"the book's seat passed to the published release, its Lease held by "
              f"{held or 'nobody'} ({left or 'passed'})")
    last = rolls.look([pod("bor-old-1", THEIRS, ready=False)], [
        {"metadata": {"name": f"{FULL}-bor"}, "spec": {"holderIdentity": "bor-old-1_1"}}], 0)
    holds(bool(rolls.seats_passed(last["holders"], last["pods"], ("bor",), OURS, FULL)), True,
          "a published holder that is not ready has not passed for serving")


def an_upgrade_holds_each_standby_ready_beside_a_published_holder(holds):
    """The third round of 2026-12-23: a standby is ready exactly when it
    could take the seat, answered or not. One of the upgraded release that
    turned not ready while a published pod held the Lease, its ask not
    refused, is the stall of run 51472980591."""
    def upgraded(first_ready=True):
        return [
            ([pod("instrument-old-w", THEIRS), pod("instrument-old-s", THEIRS)], {"instrument": "instrument-old-w"}),
            ([pod("instrument-old-w", THEIRS), pod("instrument-old-s", THEIRS, going=True),
              pod("instrument-new-1")], {"instrument": "instrument-old-w"}),
            ([pod("instrument-old-w", THEIRS), pod("instrument-new-1", ready=first_ready),
              pod("instrument-new-2")], {"instrument": "instrument-old-w"}),
            ([pod("instrument-old-w", THEIRS, ready=False, going=True), pod("instrument-new-1", ready=False),
              pod("instrument-new-2")], {"instrument": "instrument-new-1"}),
            ([pod("instrument-new-1"), pod("instrument-new-2")], {"instrument": "instrument-new-1"}),
        ]

    # What a standby's log says of its readiness, once each time it changes.
    # It turns not ready at the third look, +2s, last seen ready at +1s: its
    # reason said 5 s before, and "ready" 20 s before or half a second after.
    def line(level, why, connection=1, at=-5):
        return word(at, why, connection, level)
    refusal = line(" WARN", "not ready, the broker refused its ask on this connection")
    ready, late = line(" INFO", "ready, it could take the lease", at=-20), line(
        " INFO", "ready, it could take the lease", at=1.5)

    def judged(looks, said=()):
        roll = watched(looks, last=[("instrument-new-1", list(said))])
        return (*rolls.unready_beside_a_published_holder(roll, ("instrument",), OURS, FULL),
                rolls.restarts_as_ruled(roll, ("instrument",), OURS, FULL))
    unready, refused, (restarted, allowed) = judged(upgraded())
    holds(not unready and not refused and not restarted and not allowed, True,
          f"an upgrade whose standbys stayed ready beside the published writer, nothing restarted ({unready})")
    unready, refused, _ = judged(upgraded(first_ready=False))
    holds(len(unready) == 1 and not refused and "instrument-new-1 turned not ready +2s" in unready[0], True,
          f"a standby that turned not ready while the published writer held the Lease is named ({unready})")
    # F1 of the review of 2026-12-23: one whose ask the broker refuses is
    # not ready, and is ready again once its server has rolled.
    unready, refused, _ = judged(upgraded(first_ready=False), said=[refusal])
    holds(not unready and len(refused) == 1, True,
          f"one whose ask the broker refused on its connection, ready again by the end, is no fault ({unready})")
    # The other reasons a standby could not take the seat, each said by its
    # own line: its server rolled under it (no connection; then nothing
    # asked yet on the one made; then the tail not held yet).
    for why in ("not ready, nothing asked yet on this connection",
                "not ready, it has no connection to the broker now",
                "not ready, the broker does not hold its change log's tail yet"):
        unready, refused, _ = judged(upgraded(first_ready=False), said=[ready, line(" INFO", why, 2)])
        holds(not unready and len(refused) == 1 and why.removeprefix("not ready, ") in refused[0], True,
              f"one that said \"{why}\", ready again by the end, is no fault ({unready})")
    # Read up to three probes late: it may have said ready again since.
    unready, refused, _ = judged(upgraded(first_ready=False), said=[ready, refusal, late])
    holds(not unready and len(refused) == 1, True,
          f"nor one whose log says a reason and then ready again, read late ({unready})")
    # A reason said before it was last ready and not since is not this
    # turn's: ready, not ready for a reason, ready, ready -- and then not
    # ready with nothing said.
    unready, refused, _ = judged(upgraded(first_ready=False), said=[
        line(" WARN", "not ready, the broker refused its ask on this connection", at=-30), ready,
        line(" INFO", "ready, it could take the lease", 2, at=-10)])
    holds(len(unready) == 1 and not refused, True,
          f"one whose last words of its readiness before the turn are ready has said no reason ({unready})")
    # The review's F2: a reason given as it started, then ready, excuses no
    # turn a minute later; nor does a reason said longer before the turn
    # than three probes take, though no "ready" followed it.
    tail = "not ready, the broker does not hold its change log's tail yet"
    for what, said in (("a reason and then ready, a minute before",
                        [line(" INFO", tail, at=-60), line(" INFO", "ready, it could take the lease", at=-59)]),
                       ("a reason said 40 s before, past three probes", [line(" INFO", tail, at=-40)]),
                       ("a reason on a line with no time", [refusal.split(" ", 1)[1]])):
        unready, refused, _ = judged(upgraded(first_ready=False), said=said)
        holds(len(unready) == 1 and not refused, True, f"{what}, is no reason for this turn ({unready})")
    # The bus's own line of a refused publish is no longer the reason: the
    # member says its own.
    publish = ('ERROR meridian_bus::nats::refused: the broker refused a publish: said once for this subject on '
               'this connection, and counted each time subject="platform.reference.internal.read-changes.x.any"')
    unready, refused, _ = judged(upgraded(first_ready=False), said=[publish])
    holds(len(unready) == 1 and not refused, True,
          f"a refused publish in its log, and no word of its readiness, is no reason ({unready})")
    unready, refused, _ = judged(upgraded(first_ready=False)[:3], said=[refusal])
    holds(len(unready) == 1 and "still not ready" in unready[0] and not refused, True,
          f"one refused and still not ready at the roll's end is a fault ({unready})")
    restarted = upgraded()
    restarted[4] = ([pod("instrument-new-1"), pod("instrument-new-2", restarts=1, ended=75)], restarted[4][1])
    _, _, (faults, allowed) = judged(restarted)
    holds(len(faults) == 1 and not allowed, True, f"a container restarted in an upgrade is a fault ({faults})")


def a_roll_keeps_which_pod_went_first_and_what_each_said_last(holds):
    """The old writer is steered to be the pod kept by a preference, so the
    log says which pod went first; and a watched roll's lines keep each
    Ready transition, each holder and each deleted pod's last lines."""
    first = rolls.look([pod("bor-new-w"), pod("bor-new-s"), pod("lake-a", going=True)], [
        {"metadata": {"name": f"{FULL}-bor"}, "spec": {"holderIdentity": "bor-new-w_1"}},
        {"metadata": {"name": f"{FULL}-lake"}, "spec": {"holderIdentity": "lake-a_1"}},
        {"metadata": {"name": f"{FULL}-street"}, "spec": {}}], 0)
    kept = rolls.steered(first["holders"], first["pods"], ("bor", "lake", "street", "launcher"), FULL)
    holds(kept == {"bor": "bor-new-w"}, True, f"each Lease's holder that is there and not going is the pod to keep ({kept})")
    roll = watched(rolled_back(), before=[("bor-new-w", [CAUSE])], last=[("bor-new-s", ["its last line"])])
    holds(rolls.went_first(roll, "bor") == "bor-new-s", True, "the standby went first, as steered")
    holds(rolls.went_first(watched(rolled_back()[:1]), "bor") == "", True, "no pod of it deleted: none went first")
    lines = rolls.told(roll)
    for want in ("+0s" not in lines[0] and "fo-meridian-runtime-bor held by bor-new-w" in lines[0] and lines[0],
                 "+1s bor-new-s: going", "    bor-new-s, last: its last line", "+2s bor-old-1: not ready",
                 "+3s bor-new-w/bor: restarted 1 time(s), ended with exit 75", f"    bor-new-w/bor, before: {CAUSE}",
                 "+3s fo-meridian-runtime-bor: held by nobody", "+4s fo-meridian-runtime-bor: held by bor-old-1",
                 "+4s bor-old-2: ready", "+5s bor-new-w: gone"):
        holds(want in lines, True, f"the roll's lines say: {want}")


class Checks:
    def __init__(self):
        self.checked, self.noted = [], []

    def check(self, ok, what):
        self.checked.append((bool(ok), what))

    def note(self, what):
        self.noted.append(what)

    def failed(self):
        return [what for ok, what in self.checked if not ok]


def driven(looks, said=None, before=(), leased=("bor",), stepping=("bor",), unanswered=0, **how):
    """`Rolls` driven over `looks` as e2e/failover/run.py drives it, a look
    a second: `(checks, asked, printed, seats)`. `said` is each pod's log,
    `(at, line)` in order, read as far as the look's time; `before` what a
    restarted container said; the first `unanswered` reads of the pods are
    not answered."""
    now, asked, printed, s = {"at": 0, "waited": 0, "reads": 0}, [], [], Checks()

    def kubectl(args, **_):
        pods, holders = looks[min(now["at"], len(looks) - 1)]
        asked.append(args[3:])
        if "annotate" in args:
            return SimpleNamespace(returncode=0, stdout="annotated")
        if "pods" in args:
            now["reads"] += 1
            if now["reads"] <= unanswered:
                return SimpleNamespace(returncode=1, stdout="")
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": pods}))
        if "leases" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{component}"}, "spec": {"holderIdentity": held and f"{held}_17"}}
                for component, held in holders.items()]}))
        lines = dict(before).get(args[4], []) if "--previous" in args else [
            line for at, line in (said or {}).get(args[4], []) if at <= now["at"]]
        return SimpleNamespace(returncode=0 if lines else 1, stdout="\n".join(lines))
    run = rolls.Rolls("ns", "fo", FULL, OURS, leased, stepping, run=kubectl, say=printed.append, threaded=False,
                      clock=lambda: 100.0 + now["at"] + now["waited"],
                      wait=lambda seconds: now.update(waited=now["waited"] + seconds))
    run.begin(s, "the roll")
    now["waited"], seats = 0, []
    for at in range(1, len(looks)):
        now["at"] = at
        run.watch.look()
        seats.append(bool(run.seats()))
    run.end(s, "the roll", **how)
    return s, asked, printed, seats


def the_ha_upgrade_runs_rolls_are_each_steered_watched_and_judged(holds):
    """`Rolls`, as e2e/failover/run.py drives it: the writer annotated
    before the roll, and the roll's checks the run's own."""
    launcher = [pod("launcher-old-1", THEIRS)]

    def rolled(looks, **how):
        return driven([(pods, {**holders, "launcher": "launcher-old-1"}) for pods, holders in looks],
                      leased=("bor", "launcher"), **how)
    said = [("bor-new-w", STEPPED)]
    s, asked, printed, seats = rolled(rolled_back(extra=launcher), before=said, across=True)
    holds(["annotate", "pod", "bor-new-w", "controller.kubernetes.io/pod-deletion-cost=1000", "--overwrite"] in asked,
          True, "the Lease's holder is given a deletion cost above its standby's before the roll")
    holds(seats == [True, True, True, False, False], True,
          f"the seat is not passed until a published pod holds the Lease, ready ({seats})")
    holds([ok for ok, _ in s.checked] == [True] * 4 and "bor-new-w/bor restarted 1 time(s)" in s.checked[1][1]
          and "1 step-down(s)" in s.checked[1][1], True,
          f"a rollback across the grammar change, its kept writer stepped down once: {s.checked}")
    holds(any("bor-new-s went first, as steered" in note for note in s.noted), True, f"which pod went first: {s.noted}")
    holds(any("the roll, watched:" in line and "bor-new-w/bor: restarted 1 time(s)" in line for line in printed), True,
          "the roll's lines are printed in the run's log")
    s, _, _, _ = rolled(rolled_back(extra=launcher), before=said)
    holds([ok for ok, _ in s.checked] == [True, False], True, f"the same roll not across the grammar change: {s.checked}")
    s, _, _, _ = rolled(rolled_back(extra=launcher), before=said, across=True, stepping=())
    holds([ok for ok, _ in s.checked] == [True, False, True, True], True,
          f"and of a store whose writer never steps down: {s.checked}")
    s, _, _, _ = rolled(rolled_back(held="", extra=launcher)[:5], before=said, across=True)
    holds([ok for ok, _ in s.checked] == [True, True, True, False], True, f"a seat nobody took is a fault: {s.checked}")
    s, _, _, _ = rolled(rolled_back(stepped=(0, None), extra=launcher), across=True)
    holds([ok for ok, _ in s.checked] == [True] * 4
          and any("bor-new-w did not step down" in note for note in s.noted), True,
          f"a kept writer deleted with no step-down restarts nothing, and the log says so: {s.checked} {s.noted}")
    s, _, _, _ = rolled(rolled_back(extra=launcher), before=said, upgrade=True)
    holds([ok for ok, _ in s.checked] == [True, False, True, True], True, f"an upgrade restarts nothing: {s.checked}")


def a_watched_roll_fails_each_planted_fault(holds):
    """The review of ebbdb1e5..c2c7e322, F2 to F4, and the decisions log's
    "PR 254's last points", 2: a product broken in each named way, planted
    in the looks and the logs, fails a check of the roll; and the correct
    roll beside it passes every one. Each planted roll passed every check
    before."""
    def only(s, *words):
        failed = s.failed()
        return len(failed) == 1 and all(word in failed[0] for word in words)

    # --- An upgrade. The published writer keeps the instrument's Lease.
    old = [pod("instrument-old-w", THEIRS), pod("instrument-old-s", THEIRS)]
    holder = {"instrument": "instrument-old-w"}
    instrument = {"leased": ("instrument",), "stepping": ("instrument",), "upgrade": True}
    tail = "not ready, the broker does not hold its change log's tail yet"
    started = [(0.2, word(0.2, tail)), (0.9, word(0.9, "ready, it could take the lease"))]

    # F2. A standby ready from its start turns not ready a minute on and
    # says nothing: the reason it gave as it started is not this turn's.
    def turned(at=60):
        return [(old, holder)] + [
            ([old[0], pod("instrument-new-1", ready=look != at), pod("instrument-new-2")], holder)
            for look in range(1, at + 4)]
    s, _, _, _ = driven(turned(), said={"instrument-new-1": started}, **instrument)
    holds(only(s, "instrument-new-1 turned not ready +60s", "does not say why"), True,
          f"F2, planted: a turn with nothing said, a minute after a reason and a ready, fails ({s.failed()})")
    gap = [(50, word(50, "not ready, it has no connection to the broker now", 2)),
           (60.5, word(60.5, "ready, it could take the lease", 2))]
    s, _, _, _ = driven(turned(), said={"instrument-new-1": started + gap}, **instrument)
    holds(s.failed() == [], True, f"F2: the same turn, its reason said 10 s before it, passes every check ({s.failed()})")

    # F3. The first look not answered: tried again, then a fault; and a
    # leased store whose Lease nobody holds is one by name.
    s, _, _, _ = driven(rolled_back(), before=[("bor-new-w", STEPPED)], unanswered=10 ** 6, across=True)
    holds(any("not answered within 30s" in what for what in s.failed()), True,
          f"F3, planted: a roll whose first look is never answered fails ({s.failed()})")
    s, _, _, _ = driven(rolled_back(), before=[("bor-new-w", STEPPED)], unanswered=2, across=True)
    holds(s.failed() == [] and "1 step-down(s)" in s.checked[1][1], True,
          f"F3: a first look answered at the third try, the roll judged as any other ({s.checked})")
    s, _, _, _ = driven(rolled_back(held="")[:5], before=[("bor-new-w", STEPPED)], unanswered=1, across=True)
    holds(only(s, "bor: nobody holds its Lease"), True,
          f"F3, planted: a seat nobody took, in a roll whose first look was not answered, fails as in any other "
          f"({s.failed()})")
    s, _, _, _ = driven(rolled_back(), before=[("bor-new-w", STEPPED)], leased=("bor", "launcher"), across=True)
    holds(any("held by nobody: launcher" in what for what in s.failed()), True,
          f"F3, planted: a leased store whose Lease nobody holds at the first look is named ({s.failed()})")

    # F4. A new standby not ready for two minutes beside the published
    # writer, then ready, its log giving no word of its readiness.
    stood = [(1.5, stamped(1.5, " INFO meridian_member::member::standing: a standby: following the writer until "
                           "its lease lapses component=\"instrument\""))]

    def waited(until=122, more=2):
        return [(old, holder)] + [([old[0], pod("instrument-new-1", ready=look >= until)], holder)
                                  for look in range(1, until + more)]
    s, _, _, _ = driven(waited(), said={"instrument-new-1": stood}, **instrument)
    holds(only(s, "instrument-new-1 stood by +2s and was first ready +122s", "no word of its readiness"), True,
          f"F4, planted: a standby not ready for two minutes, nothing said, fails ({s.failed()})")
    refused = [(2.5, word(2.5, "not ready, the broker refused its ask on this connection", level=" WARN"))]
    s, _, _, _ = driven(waited(), said={"instrument-new-1": stood + refused}, **instrument)
    holds(s.failed() == [] and any("instrument-new-1 stood by" in what and "the broker refused" in what
                                   for _, what in s.checked), True,
          f"F4: the same wait, its reason said as it began, passes, and is named ({s.failed()})")
    s, _, _, _ = driven(waited(until=10 ** 6, more=-10 ** 6 + 60), said={"instrument-new-1": stood + refused},
                        **instrument)
    holds(only(s, "instrument-new-1 stood by", "still not ready at the roll's end"), True,
          f"F4: one that said why and is never ready by the roll's end fails ({s.failed()})")
    said_ready = [(2.5, word(2.5, "ready, it could take the lease"))]
    s, _, _, _ = driven(waited(until=60), said={"instrument-new-1": stood + said_ready}, **instrument)
    holds(only(s, "its log said ready 58s before, and its pod was not"), True,
          f"F4, planted: a standby whose log says ready a minute before its pod is fails ({s.failed()})")
    s, _, _, _ = driven(waited(until=8), said={"instrument-new-1": stood + said_ready}, **instrument)
    holds(s.failed() == [], True, f"F4: a standby ready a probe after it said so passes every check ({s.failed()})")

    # --- A rollback across the grammar change (point 2).
    w, sb, olds = pod("bor-new-w"), pod("bor-new-s"), [pod("bor-old-1", THEIRS), pod("bor-old-2", THEIRS)]

    def down(count):
        return pod("bor-new-w", ready=False, restarts=count, ended=75)
    across, twice = {"before": [("bor-new-w", STEPPED)], "across": True}, [
        ([w, sb, *brokers(0)], {"bor": "bor-new-w"}),
        ([w, *olds, *brokers(1)], {"bor": "bor-new-w"}),
        ([down(1), *olds, *brokers(1)], {"bor": ""}),
        ([pod("bor-new-w", restarts=1, ended=75), *olds, *brokers(1)], {"bor": "bor-new-w"}),
        ([pod("bor-new-w", restarts=1, ended=75), *olds, *brokers(2)], {"bor": "bor-new-w"}),
        ([down(2), *olds, *brokers(3)], {"bor": ""}),
        ([*olds, *brokers(3)], {"bor": "bor-old-1"})]
    s, _, _, _ = driven(twice, **across)
    holds(s.failed() == [] and "2 step-down(s)" in s.checked[1][1], True,
          f"point 2: a writer that takes its seat again on a server not rolled back yet and is refused again, each "
          f"step-down judged, passes; exactly one was wanted before ({s.failed()})")
    # The loop the gate prevents, stopping at three turns: every server
    # rolled back, and the upgraded writer takes its Lease again and again.
    loop = [([w, sb, *brokers(0)], {"bor": "bor-new-w"}), ([w, *olds, *brokers(3)], {"bor": "bor-new-w"})]
    for turn in (1, 2, 3):
        loop += [([down(turn), *olds, *brokers(3)], {"bor": ""}),
                 ([pod("bor-new-w", restarts=turn, ended=75), *olds, *brokers(3)],
                  {"bor": "bor-new-w" if turn < 3 else "bor-old-1"})]
    loop.append(([*olds, *brokers(3)], {"bor": "bor-old-1"}))
    s, _, _, _ = driven(loop, **across)
    holds(len(s.failed()) == 1 and s.failed()[0].count("after every server of the broker was rolled back") == 2
          and "3 step-down(s)" in s.checked[1][1], True,
          f"point 2, planted: a step-down loop of three turns, within the server count, fails by its takes "
          f"({s.failed()})")
    # A step-down on a false refusal: the cause said, the log whole, and the
    # broker refusing nothing in it.
    s, _, _, _ = driven(rolled_back(), before=[("bor-new-w", ["a line before", CAUSE])], across=True)
    holds(only(s, "its log, whole, does not show the broker refusing it"), True,
          f"point 2, planted: a step-down with no refusal by the broker in its log fails ({s.failed()})")
    # An upgraded member taking the Lease after the last server is back.
    took = [([w, sb, *brokers(0)], {"bor": "bor-new-w"}),
            ([pod("bor-new-w", going=True), sb, *olds, *brokers(3)], {"bor": "bor-new-w"}),
            ([sb, *olds, *brokers(3)], {"bor": "bor-new-s"}),
            ([pod("bor-new-s", going=True), *olds, *brokers(3)], {"bor": "bor-old-1"}),
            ([*olds, *brokers(3)], {"bor": "bor-old-1"})]
    s, _, _, _ = driven(took, across=True)
    holds(only(s, "bor-new-s, on the upgraded release, took the bor's Lease +2s", "(+1s)"), True,
          f"point 2, planted: an upgraded standby taking the Lease after the last server is back fails ({s.failed()})")
    # A pod left behind: the seat passed, and a pod of the upgraded release
    # still there at the end.
    left = rolled_back()
    left[5] = ([*left[5][0], pod("bor-new-x")], left[5][1])
    s, _, _, _ = driven(left, **across)
    holds(only(s, "bor-new-x, on the upgraded release, is still there"), True,
          f"point 2, planted: a pod of the upgraded release left behind fails ({s.failed()})")
    # More step-downs of a store than the broker has servers.
    many = [([w, sb, *brokers(0)[:1]], {"bor": "bor-new-w"}),
            ([down(1), *olds, *brokers(0)[:1]], {"bor": ""}),
            ([pod("bor-new-w", restarts=1, ended=75), *olds, *brokers(0)[:1]], {"bor": "bor-new-w"}),
            ([down(2), *olds, *brokers(1)[:1]], {"bor": ""}),
            ([*olds, *brokers(1)[:1]], {"bor": "bor-old-1"})]
    s, _, _, _ = driven(many, **across)
    holds(only(s, "1 step-down(s) of the bor already, and the broker has 1 server(s)"), True,
          f"point 2: a second step-down at a broker of one server fails ({s.failed()})")


def self_test(holds):
    the_ha_upgrade_runs_rolls_are_each_steered_watched_and_judged(holds)
    a_watched_roll_fails_each_planted_fault(holds)
    a_rollback_across_the_grammar_allows_the_kept_writers_one_step_down_and_no_other_restart(holds)
    an_upgrade_holds_each_standby_ready_beside_a_published_holder(holds)
    a_roll_keeps_which_pod_went_first_and_what_each_said_last(holds)
