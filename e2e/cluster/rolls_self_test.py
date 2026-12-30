"""rolls.py's own tests, no cluster: run by `python3 e2e/cluster/rollout.py
--self-test` (make e2e-harness-check). Each roll is a run of looks a
stand-in for kubectl answers, watched by the Watch the cluster runs use,
and each rule is held to planted violations."""

import json
import pathlib
import re
import tempfile
import time
from types import SimpleNamespace

import rolls
import rolls_published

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


def upgraded(rolled=3):
    """The broker's three servers in an upgrade, the first `rolled` of them
    on this checkout's image."""
    return [pod(name, OURS if n < rolled else THEIRS, component="broker") for n, name in enumerate(BROKERS)]


def job_pod(job, uid="x7k2p", done=True, **how):
    """A pod of the release's Job `job` (`<its name>-<revision>`), as
    Kubernetes labels it: succeeded, or `done` false and running."""
    made = pod(f"{FULL}-{job}-{uid}", ready=False, component=job.rpartition("-")[0], **how)
    made["metadata"]["labels"]["job-name"] = f"{FULL}-{job}"
    made["status"]["phase"] = "Succeeded" if done else "Running"
    return made


def database(*made_again):
    """The database's three pods, those numbered in `made_again` replaced."""
    pods = [pod(f"database-{n}", "postgres:local", component="database") for n in range(3)]
    for n in made_again:
        pods[n]["metadata"]["uid"] = "again"
    return pods


def pod(name, image=OURS, ready=True, going=False, restarts=0, ended=None, component=None, ran=()):
    component = component or name.split("-")[0]  # `ran`: when the container that last ended started and finished
    last = {"lastState": {"terminated": {"exitCode": ended, **dict(zip(("startedAt", "finishedAt"), ran))}}} if ended is not None else {}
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
            # Its Lease's own count of its takes, as the product writes it: one for each new holder a look saw.
            upto = [each[1] for each in looks[:min(now["at"], len(looks) - 1) + 1]]
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{component}"}, "spec": {"holderIdentity": held and f"{held}_17", "leaseDurationSeconds": 6, "leaseTransitions": sum(
                    1 for was, now_ in zip(upto, upto[1:]) if now_.get(component) and now_.get(component) != was.get(component))}}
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
    def stores(first_ready=True):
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
    unready, refused, (restarted, allowed) = judged(stores())
    holds(not unready and not refused and not restarted and not allowed, True,
          f"an upgrade whose standbys stayed ready beside the published writer, nothing restarted ({unready})")
    unready, refused, _ = judged(stores(first_ready=False))
    holds(len(unready) == 1 and not refused and "instrument-new-1 turned not ready +2s" in unready[0], True,
          f"a standby that turned not ready while the published writer held the Lease is named ({unready})")
    # F1 of the review of 2026-12-23: one whose ask the broker refuses is
    # not ready, and is ready again once its server has rolled.
    unready, refused, _ = judged(stores(first_ready=False), said=[refusal])
    holds(not unready and len(refused) == 1, True,
          f"one whose ask the broker refused on its connection, ready again by the end, is no fault ({unready})")
    # The other reasons a standby could not take the seat, each said by its
    # own line: its server rolled under it (no connection; then nothing
    # asked yet on the one made; then the tail not held yet).
    for why in ("not ready, nothing asked yet on this connection",
                "not ready, it has no connection to the broker now",
                "not ready, the broker does not hold its change log's tail yet"):
        unready, refused, _ = judged(stores(first_ready=False), said=[ready, line(" INFO", why, 2)])
        holds(not unready and len(refused) == 1 and why.removeprefix("not ready, ") in refused[0], True,
              f"one that said \"{why}\", ready again by the end, is no fault ({unready})")
    # Read up to three probes late: it may have said ready again since.
    unready, refused, _ = judged(stores(first_ready=False), said=[ready, refusal, late])
    holds(not unready and len(refused) == 1, True,
          f"nor one whose log says a reason and then ready again, read late ({unready})")
    # A reason said before it was last ready and not since is not this
    # turn's: ready, not ready for a reason, ready, ready -- and then not
    # ready with nothing said.
    unready, refused, _ = judged(stores(first_ready=False), said=[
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
        unready, refused, _ = judged(stores(first_ready=False), said=said)
        holds(len(unready) == 1 and not refused, True, f"{what}, is no reason for this turn ({unready})")
    # The bus's own line of a refused publish is no longer the reason: the
    # member says its own.
    publish = ('ERROR meridian_bus::nats::refused: the broker refused a publish: said once for this subject on '
               'this connection, and counted each time subject="platform.reference.internal.read-changes.x.any"')
    unready, refused, _ = judged(stores(first_ready=False), said=[publish])
    holds(len(unready) == 1 and not refused, True,
          f"a refused publish in its log, and no word of its readiness, is no reason ({unready})")
    unready, refused, _ = judged(stores(first_ready=False)[:3], said=[refusal])
    holds(len(unready) == 1 and "still not ready" in unready[0] and not refused, True,
          f"one refused and still not ready at the roll's end is a fault ({unready})")
    restarted = stores()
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


def driven(looks, said=None, before=(), leased=("bor",), stepping=("bor",), unanswered=0, published="", kept=None,
           podless=(), jobs_read=True, nobody=(), ahead=(), began=100.0, **how):
    """`Rolls` driven over `looks` as e2e/failover/run.py drives it, a look
    a second from `began`: `(checks, asked, printed, seats)`. `said` is each pod's log,
    `(at, line)` in order, read as far as the look's time; `before` what a
    restarted container said; the first `unanswered` reads of the pods are
    not answered. Where no look has a Job's pod, each of the chart's Jobs is
    there and done from the second on. The release's Jobs are those its pods
    name, and `podless`, `(name, succeeded)` each; `jobs_read` false and they
    are not answered. `published` is the chart the run came from, and `kept`
    where the restarted containers' logs go."""
    if not any("job-name" in p["metadata"]["labels"] for pods, _ in looks for p in pods):
        jobs = [job_pod(f"{name}-7") for name in ("migrate", "first-run", "settings-key", "dashboard-key")]
        looks = looks[:1] + [([*pods, *jobs], holders) for pods, holders in looks[1:]]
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
        if "jobs" in args:
            succeeded = {f"{FULL}-{name}": done for name, done in podless}
            for each in (p for p in pods if "job-name" in p["metadata"]["labels"]):
                name = each["metadata"]["labels"]["job-name"]
                succeeded[name] = succeeded.get(name, False) or each["status"]["phase"] == "Succeeded"
            return SimpleNamespace(returncode=0 if jobs_read else 1, stdout=json.dumps({"items": [
                {"metadata": {"name": name}, "status": {"succeeded": 1} if done else {}}
                for name, done in succeeded.items()]}))
        if "leases" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{component}"}, "spec": {"holderIdentity": held and f"{held}_17"}}
                for component, held in holders.items()]}))
        lines = dict(before).get(args[4], []) if "--previous" in args else [
            line for at, line in (said or {}).get(args[4], []) if at <= now["at"]]
        return SimpleNamespace(returncode=0 if lines else 1, stdout="\n".join(lines))
    run = rolls.Rolls("ns", "fo", FULL, OURS, leased, stepping, run=kubectl, say=printed.append, threaded=False,
                      published=lambda: published, kept_at=kept,
                      clock=lambda: began + now["at"] + now["waited"],
                      wait=lambda seconds: now.update(waited=now["waited"] + seconds))
    run.begin(s, "the roll", **({"nobody": nobody} if nobody else {}), **({"ahead": ahead} if ahead else {}))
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
    holds([ok for ok, _ in s.checked] == [True] * 7 and "bor-new-w/bor restarted 1 time(s)" in s.checked[1][1]
          and "1 step-down(s)" in s.checked[1][1], True,
          f"a rollback across the grammar change, its kept writer stepped down once: {s.checked}")
    holds(any("bor-new-s went first, as steered" in note for note in s.noted), True, f"which pod went first: {s.noted}")
    holds(any("the roll, watched:" in line and "bor-new-w/bor: restarted 1 time(s)" in line for line in printed), True,
          "the roll's lines are printed in the run's log")
    s, _, _, _ = rolled(rolled_back(extra=launcher), before=said)
    holds([ok for ok, _ in s.checked] == [True, False, True], True, f"the same roll not across the grammar change: {s.checked}")
    s, _, _, _ = rolled(rolled_back(extra=launcher), before=said, across=True, stepping=())
    holds([ok for ok, _ in s.checked] == [True, False, True, True, True, True, True], True,
          f"and of a store whose writer never steps down: {s.checked}")
    s, _, _, _ = rolled(rolled_back(held="", extra=launcher)[:5], before=said, across=True)
    holds([ok for ok, _ in s.checked] == [True] * 6 + [False], True, f"a seat nobody took is a fault: {s.checked}")
    s, _, _, _ = rolled(rolled_back(stepped=(0, None), extra=launcher), across=True)
    holds([ok for ok, _ in s.checked] == [True] * 7
          and any("bor-new-w did not step down" in note for note in s.noted), True,
          f"a kept writer deleted with no step-down restarts nothing, and the log says so: {s.checked} {s.noted}")
    s, _, _, _ = rolled(rolled_back(extra=launcher), before=said, upgrade=True)
    holds([ok for ok, _ in s.checked] == [True, False, *[True] * 6], True,
          f"an upgrade restarts nothing: {s.checked}")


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
    old = [pod("instrument-old-w", THEIRS), pod("instrument-old-s", THEIRS), *upgraded()]
    holder = {"instrument": "instrument-old-w"}
    instrument = {"leased": ("instrument",), "stepping": ("instrument",), "upgrade": True}
    tail = "not ready, the broker does not hold its change log's tail yet"
    started = [(0.2, word(0.2, tail)), (0.9, word(0.9, "ready, it could take the lease"))]

    # F2. A standby ready from its start turns not ready a minute on and
    # says nothing: the reason it gave as it started is not this turn's.
    def turned(at=60):
        return [(old, holder)] + [
            ([old[0], *upgraded(), pod("instrument-new-1", ready=look != at), pod("instrument-new-2")], holder)
            for look in range(1, at + 4)]
    s, _, _, _ = driven(turned(), said={"instrument-new-1": started, "instrument-new-2": started}, **instrument)
    holds(only(s, "instrument-new-1 turned not ready +60s", "does not say why"), True,
          f"F2, planted: a turn with nothing said, a minute after a reason and a ready, fails ({s.failed()})")
    gap = [(50, word(50, "not ready, it has no connection to the broker now", 2)),
           (60.5, word(60.5, "ready, it could take the lease", 2))]
    s, _, _, _ = driven(turned(), said={"instrument-new-1": started + gap, "instrument-new-2": started},
                        **instrument)
    holds(s.failed() == [] and any("no connection to the broker now\" 9.0s before it was last seen ready" in what
                                   for _, what in s.checked), True,
          f"F2: the same turn, its reason said 10 s before it, passes every check, its figure printed ({s.failed()})")
    # The kubelet's status takes its time after the third probe: a reason
    # said 20 s before the pod was last seen ready is this turn's; 16 s, the
    # probes alone, was the bound before.
    for before, want in ((20, []), (rolls.TURNS_WITHIN + 1, ["does not say why"])):
        late = [(59 - before, word(59 - before, "not ready, it has no connection to the broker now", 2)),
                (60.5, word(60.5, "ready, it could take the lease", 2))]
        s, _, _, _ = driven(turned(), said={"instrument-new-1": started + late, "instrument-new-2": started},
                            **instrument)
        holds([w for w in want if w not in " ".join(s.failed())] == [] and bool(s.failed()) == bool(want), True,
              f"F2: a turn seen {before}s after its reason: {want or 'passes'} ({s.failed()})")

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

    def waited(until=122, more=2, rolled=0, holders=lambda look: holder):
        """`instrument-new-1` not ready from +1s to `until`, the broker's
        last server rolled at `rolled`."""
        return [([*old[:2], *upgraded(3 if rolled <= 0 else 1)], holder)] + [
            ([old[0], pod("instrument-new-1", ready=look >= until), *upgraded(3 if look >= rolled else 1)],
             holders(look)) for look in range(1, until + more)]

    def one(said, **how):
        s, _, _, _ = driven(waited(**how), said={"instrument-new-1": said}, **instrument)
        return s
    never = {"until": 10 ** 6, "more": -10 ** 6 + 60}
    s = one(stood)
    holds(only(s, "instrument-new-1 stood by +2s and was first ready +122s", "no word of its readiness for 120.5s"),
          True, f"F4, planted: a standby not ready for two minutes, nothing said, fails ({s.failed()})")
    refused = [(2.5, word(2.5, "not ready, the broker refused its ask on this connection", level=" WARN"))]
    said_ready = [(2.5, word(2.5, "ready, it could take the lease"))]
    back = [(119, word(119, "ready, it could take the lease", 2))]
    s = one(stood + refused + back, rolled=116)
    holds(s.failed() == [] and any("the broker refused its ask on this connection\" 116.5s" in what
                                   and "ready, it could take the lease\" 3.0s" in what for _, what in s.checked), True,
          f"F4: refused until its server rolled, ready 3 s after, passes, each word's time printed ({s.checked})")
    s = one(stood + refused + back, rolled=60)
    holds(only(s, "refused 59.0s after every server of the broker was rolled"), True,
          f"F4, planted: refused a minute after the broker's last server rolled fails ({s.failed()})")
    s = one(stood + refused, **never, rolled=55)
    holds(only(s, "instrument-new-1 stood by", "still not ready at the roll's end"), True,
          f"F4: one that said why and is never ready by the roll's end fails ({s.failed()})")
    s = one(stood + said_ready, until=60)
    holds(only(s, "its log said ready 57.5s before, and its pod was not"), True,
          f"F4, planted: a standby whose log says ready a minute before its pod is fails ({s.failed()})")
    s = one(stood + said_ready, until=8)
    holds(s.failed() == [], True, f"F4: a standby ready a probe after it said so passes every check ({s.failed()})")

    # The review of c2c7e322..b925dfdd, finding 4: a wait is judged whole.
    # A standby that stalls for 900 s and says "ready" just before its pod
    # is, and one that never says a word as a standby.
    stall = [(5, word(5, tail)), (898, word(898, "ready, it could take the lease"))]
    s = one(stood + stall, until=900)
    holds(only(s, "does not hold its change log's tail yet\" and what followed lasted 893.0s, past 22s"), True,
          f"finding 4, planted: a tail not held for 893 s, then ready, fails ({s.failed()})")
    s = one([(1.5, stamped(1.5, "INFO something else"))], until=900)
    holds(only(s, "instrument-new-1 was made +1s and was first ready +900s", "no word of it as a standby"), True,
          f"finding 4, planted: one not ready for 900 s and never a word fails ({s.failed()})")
    s = one([], **never)
    holds(only(s, "was never ready", "no word of it as a standby"), True,
          f"finding 4, planted: and one never ready and never a word ({s.failed()})")
    # It took the Lease before it was ready: its time until then is judged.
    s = one(stood + stall, until=900, holders=lambda look: holder if look < 300 else {"instrument": "instrument-new-1"})
    holds(only(s, "not ready when a member of its release took the Lease +300s", "lasted 295.0s, past 22s"), True,
          f"finding 4, planted: a standby stalled for 295 s that then took the Lease fails ({s.failed()})")
    # Reasons that change and never end: each short, together past what a
    # standby has once every server is rolled.
    flaps = [(at, word(at, tail if at % 20 else "ready, it could take the lease", at)) for at in range(10, 890, 10)]
    s = one(stood + flaps, until=900)
    holds(only(s, f"after every server of the broker was rolled, past {rolls.RECOVERS_WITHIN}s"), True,
          f"finding 4, planted: a standby ready and not by turns for 900 s fails ({s.failed()})")
    # The broker's servers roll one after another and each ends a connection
    # still settling: 30 s with no "ready", none of it on one connection.
    rolling = [(at + by, word(at + by, why, on)) for on, at in ((1, 3), (2, 13), (3, 23)) for by, why in (
        (0, "not ready, nothing asked yet on this connection"), (1, tail),
        (9.5, "not ready, it has no connection to the broker now"))]
    s = one(stood + rolling + [(33, word(33, "ready, it could take the lease", 4))], until=36, rolled=30)
    holds(s.failed() == [], True, f"a standby whose server rolls under it three times in 30 s passes ({s.failed()})")
    # A turn from ready judged as whole: ten minutes with no connection.
    s, _, _, _ = driven([(old, holder)] + [([old[0], *upgraded(), pod("instrument-new-1", ready=not 60 <= look < 660)],
                                            holder) for look in range(1, 663)],
                        said={"instrument-new-1": started + [
                            (50, word(50, "not ready, it has no connection to the broker now")),
                            (659, word(659, "ready, it could take the lease", 2))]}, **instrument)
    holds(only(s, "turned not ready +50s and was ready again +660s", "lasted 609.0s, past 22s"), True,
          f"finding 4, planted: a turn of ten minutes that ends in ready fails ({s.failed()})")
    # The launcher asks no writer and says no word of its readiness: ready
    # where it stands by, and held to that.
    for until, want in ((8, True), (60, False)):
        s, _, _, _ = driven(waited(until=until), said={"instrument-new-1": stood},
                            **{**instrument, "stepping": ()})
        holds(s.failed() == [] if want else only(s, "said ready 58.5s before"), True,
              f"a member that asks no writer, ready {until - 1.5:.1f}s after it stood by ({s.failed()})")

    # A word the harness does not know names itself, and is no pass.
    for new in ("not ready, its record names another writer-group count", "waiting for the moon"):
        s = one(stood + [(2.5, word(2.5, new)), (4, word(4, "ready, it could take the lease"))], until=8)
        holds(only(s, "not known: instrument-new-1 said", new), True, f"a word not known fails, named ({s.failed()})")

    # The broker's servers never all seen rolled: the rules that begin there
    # judged nothing (item 3).
    s = one(stood + said_ready, until=8, rolled=10 ** 6)
    holds(only(s, "saw every server of the broker rolled and ready", "never"), True,
          f"item 3, planted: an upgrade whose broker was never seen rolled fails ({s.failed()})")
    unrolled = [([p for p in pods if p["metadata"]["name"] != "broker-2"] + [pod("broker-2", component="broker")], h)
                for pods, h in rolled_back()]
    s, _, _, _ = driven(unrolled, before=[("bor-new-w", STEPPED)], across=True)
    holds(only(s, "saw every server of the broker rolled and ready", "never"), True,
          f"item 3, planted: a rollback whose broker was never seen rolled back fails ({s.failed()})")
    # A server's pod made again under its name between two looks, its
    # deletion seen before: a pod of its own, not one still going.
    named = [([{**p, "metadata": {**p["metadata"], "uid": uid, **({"deletionTimestamp": "now"} if uid == "1" else {})}}
               if p["metadata"]["name"] == "broker-2" else p for p in pods], h)
             for (pods, h), uid in zip(rolled_back(), "001222")]
    s, _, _, _ = driven(named, before=[("bor-new-w", STEPPED)], across=True)
    holds(s.failed() == [], True, f"item 3: a server's pod made again under its name is seen rolled ({s.failed()})")
    s, _, _, _ = driven(unrolled, before=[("bor-new-w", STEPPED)], across=True, broker=False)
    holds(s.failed() == [] and any("does not wait for them" in note for note in s.noted), True,
          f"item 3: but not where the run does not wait for the broker's servers ({s.failed()})")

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
    # The review of c2c7e322..b925dfdd, finding 3: it takes its seat again
    # between two looks, so the look that sees it restarted sees it holding.
    between = [([w, sb, *brokers(0)], {"bor": "bor-new-w"}),
               ([pod("bor-new-w", restarts=1, ended=75), *olds, *brokers(1)], {"bor": "bor-new-w"}),
               ([pod("bor-new-w", restarts=1, ended=75), *olds, *brokers(2)], {"bor": ""}),
               ([down(2), *olds, *brokers(3)], {"bor": ""}),
               ([*olds, *brokers(3)], {"bor": "bor-old-1"})]
    s, _, _, _ = driven(between, **across)
    holds(s.failed() == [] and "2 step-down(s)" in s.checked[1][1], True,
          f"finding 3: a second step-down after a seat taken again between two looks passes ({s.failed()})")
    # Finding 9: a standby twice refused and moved, that then steps down
    # with no refusal as a writer, has shown none.
    s, _, _, _ = driven(rolled_back(), before=[("bor-new-w", [REFUSAL, AGAIN, REFUSAL, AGAIN, "took the lease", CAUSE])],
                        across=True)
    holds(only(s, "does not show the broker refusing it before and after"), True,
          f"finding 9, planted: refusals as a standby are not the writer's ({s.failed()})")
    s, _, _, _ = driven(rolled_back(), before=[("bor-new-w", [REFUSAL, AGAIN, "took the lease", *STEPPED])], across=True)
    holds(s.failed() == [], True, f"finding 9: refused as a standby, and then twice as a writer, passes ({s.failed()})")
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


def a_watched_roll_holds_each_new_word_to_its_rule(holds):
    """The words a standby's verdict on a task of its own brought (the
    decisions log, 2026-12-23, "PR 254, a standby's verdict on a task of its
    own", and 2026-12-24, "three rulings on the verdict task as built"), each
    of its kind and each in a planted roll that fails the one rule the word
    is held to, with the correct roll beside it. The planted rolls are the
    review of c2c7e322..b925dfdd's finding 4 again, a wait judged whole,
    said in the new words; finding 3's rolls stay with the rollback's."""
    def only(s, *words):
        failed = s.failed()
        return len(failed) == 1 and all(word in failed[0] for word in words)

    ready = "ready, it could take the lease"
    tail_refused = "not ready, the broker refused its change log's tail on this connection"
    not_read = "ready, the ownership record was not read: a free lease is left until one lease duration after its last answer"
    not_read_yet = "not ready, the ownership record's writer-group count has not been read yet"
    another = "not ready, the ownership record's writer-group count is not this member's"
    ended = "a task of its standing-by ended by itself: not ready, and standing by no longer"
    no_count = "ready, the ownership record holds no writer-group count for its store yet: it takes no lease until it does"
    left_free = ("the ownership record answers this member's count, and nobody took the lease left free one lease "
                 "duration; taking it")
    unread = "the ownership record has not been read for one lease duration; taking the free lease at this member's count"
    for text, kind in ((tail_refused, rolls.REFUSED), (not_read, rolls.READY), (not_read_yet, rolls.SETTLING),
                       (another, rolls.COUNT), (ended, rolls.STANDING),
                       (no_count, rolls.READY), (left_free, rolls.STANDING), (unread, rolls.STANDING),
                       ("the ownership record was not read within the free lease's duration; taking it at this "
                        "member's count", None),
                       ("ready, leaving a free lease to a member at the record's writer-group count", None)):
        holds(rolls.meant(text) == kind, True,
              f"\"{text}\" is {kind or 'a word the product no longer says, and not known'} ({rolls.meant(text)})")

    old = [pod("instrument-old-w", THEIRS), pod("instrument-old-s", THEIRS)]
    holder = {"instrument": "instrument-old-w"}
    instrument = {"leased": ("instrument",), "stepping": ("instrument",), "upgrade": True}
    standing = " INFO meridian_member::member::standing: a standby: "
    stood = [(1.5, stamped(1.5, standing + "following the writer until its lease lapses component=\"instrument\""))]

    def migrate(revision, done):
        return job_pod(f"migrate-{revision}", done=done)

    def uncounted_and(s, *words):
        """A roll whose own migrate Job never succeeded: that is a fault of
        its own, and one more says `words`."""
        jobs = [what for what in s.failed() if "migrate-7-x7k2p has not succeeded" in what]
        rest = [what for what in s.failed() if what not in jobs]
        return len(jobs) == len(rest) == 1 and all(word in rest[0] for word in words)

    def waited(until, rolled=0, counted=2, restarted=None, more=2):
        """`instrument-new-1` not ready from +1s to `until`, the broker's
        last server rolled at `rolled`; the roll's migrate Job, revision 7,
        made at +1s and done at `counted`, or never (none), beside revision 6's,
        done before the roll; its container restarted at `restarted`,
        ended with exit 0."""
        def at(look):
            again = restarted is not None and look >= restarted
            return [old[0], *upgraded(3 if look >= rolled else 1), migrate(6, True),
                    migrate(7, counted is not None and look >= counted),
                    pod("instrument-new-1", ready=look >= until, restarts=int(again), ended=0 if again else None)]
        return [([*old, *upgraded(3 if rolled <= 0 else 1), migrate(6, True)], holder)] + [
            (at(look), holder) for look in range(1, until + more)]

    def one(said, before=(), **how):
        s, _, _, _ = driven(waited(**how), said={"instrument-new-1": said}, before=before, **instrument)
        return s

    # A refused tail is a refusal: it lasts until its server rolls, and no
    # longer than a refused ask may after.
    refused = [(2.5, word(2.5, tail_refused, level=" WARN"))]
    back = [(119, word(119, ready, 2))]
    s = one(stood + refused + back, until=122, rolled=116)
    holds(s.failed() == [] and any(f"{tail_refused}\" 116.5s" in what for _, what in s.checked), True,
          f"a tail refused until its server rolled, ready 3 s after, passes, its time printed ({s.failed()})")
    s = one(stood + refused + back, until=122, rolled=60)
    holds(only(s, "refused 59.0s after every server of the broker was rolled", f"past {rolls.MOVES_WITHIN}s"), True,
          f"planted: a tail refused a minute after the broker's last server rolled fails ({s.failed()})")

    # "ready, the record was not read" is ready: its pod is, within a turn.
    said_ready = [(2.5, word(2.5, not_read))]
    s = one(stood + said_ready, until=8)
    holds(s.failed() == [], True, f"ready with the record not read, its pod ready a probe after, passes ({s.failed()})")
    s = one(stood + said_ready, until=60)
    holds(only(s, "its log said ready 57.5s before, and its pod was not", f"past {rolls.TURNS_WITHIN}s"), True,
          f"planted: ready with the record not read a minute before its pod is fails ({s.failed()})")

    # The record's count not read yet: a look's time at its start, or for
    # as long as every look has failed, and held with the connection's
    # settling.
    start = [(2, word(2, "not ready, nothing asked yet on this connection")),
             (2.4, word(2.4, "not ready, the broker does not hold its change log's tail yet")),
             (2.5, word(2.5, not_read_yet)), (3.4, word(3.4, ready))]
    s = one(stood + start, until=8)
    holds(s.failed() == [] and any(f"{not_read_yet}\" 0.9s" in what for _, what in s.checked), True,
          f"a start that says the record's count is not read yet for a look passes, its time printed ({s.failed()})")
    s = one(stood + start[:3] + [(16.5, word(16.5, another)), (26, word(26, ready))], until=28, counted=20)
    holds(s.failed() == [] and any(f"{not_read_yet}\" 14.0s" in what for _, what in s.checked), True,
          f"a record that answers after 14 s of failed looks, another count until the migrate Job is done, passes, "
          f"its time printed ({s.failed()})")
    s = one(stood + [(5, word(5, not_read_yet)), (898, word(898, ready))], until=900)
    holds(only(s, f"{not_read_yet}\" and what followed lasted 893.0s, past {rolls.SETTLES_WITHIN}s"), True,
          f"planted: the record's count not read for 893 s, then ready, fails ({s.failed()})")

    # Another writer-group count than the record's: for as long as the
    # roll's migrate Job has not written the count, then a lease duration
    # and its look. The Job has no deadline, so 100 s of it is no fault,
    # nor counted against what a standby has once the broker is rolled.
    at_another = [(2.5, word(2.5, another))]
    s = one(stood + at_another + [(106.5, word(106.5, ready))], until=108, counted=100)
    holds(s.failed() == [] and any(f"{another}\" 104.0s" in what for _, what in s.checked), True,
          f"another count until the migrate Job is done at +100s, ready 6.5 s after, passes, its time printed "
          f"({s.failed()})")
    s = one(stood + at_another + [(60, word(60, ready))], until=62, counted=40)
    holds(only(s, "at another writer-group count than the record's 20.0s after the migrate Job was done, past "
               f"{rolls.COUNT_WITHIN}s"), True,
          f"planted: another count for 20 s after the migrate Job was done fails ({s.failed()})")
    s = one(stood + at_another + [(30, word(30, ready))], until=32, counted=None)
    holds(uncounted_and(s, f"{another}\" for 27.5s", "the roll saw no migrate Job of its own done"), True,
          f"planted: another count said in a roll whose own migrate Job was never seen done, an earlier revision's "
          f"done before it, fails: the word was held to nothing ({s.failed()})")
    s = one(stood + at_another, until=10 ** 6, more=-10 ** 6 + 60, counted=20)
    holds(only(s, "still not ready at the roll's end", "after the migrate Job was done"), True,
          f"planted: another count to the roll's end, the migrate Job done, fails ({s.failed()})")
    # And a turn from ready that says so is one that says why.
    started = [(0.2, word(0.2, "not ready, nothing asked yet on this connection")), (0.9, word(0.9, ready))]
    turn = started + [(50, word(50, another)), (66, word(66, ready))]

    def turned(counted):
        return [([*old, *upgraded()], holder)] + [
            ([old[0], *upgraded(), migrate(7, counted is not None and look >= counted),
              pod("instrument-new-1", ready=not 60 <= look < 70), pod("instrument-new-2")], holder)
            for look in range(1, 73)]
    s, _, _, _ = driven(turned(60), said={"instrument-new-1": turn, "instrument-new-2": started}, **instrument)
    holds(s.failed() == [] and any("ready again once the record answered its count" in what for _, what in s.checked),
          True, f"a turn to not ready that says another count, ready 6 s after the migrate Job, passes ({s.failed()})")
    s, _, _, _ = driven(turned(None), said={"instrument-new-1": turn, "instrument-new-2": started}, **instrument)
    holds(uncounted_and(s, "turned not ready +50s", "the roll saw no migrate Job of its own done"), True,
          f"planted: the same turn in a roll with no migrate Job seen done fails ({s.failed()})")

    # The record holds no count yet (the decisions log, 2026-12-24, "what the
    # third review found, ruled", 1): ready beside the old writer until the
    # migrate Job has written it, however long that is.
    uncounted = stood + [(2.5, word(2.5, no_count))]
    s = one(uncounted, until=8, more=100, counted=100)
    holds(s.failed() == [], True,
          f"ready with no count in the record yet, the migrate Job done at +100s, passes ({s.failed()})")
    s = one(uncounted, until=60)
    holds(only(s, "its log said ready 57.5s before, and its pod was not", f"past {rolls.TURNS_WITHIN}s"), True,
          f"planted: ready with no count in the record yet a minute before its pod is fails ({s.failed()})")

    def made_at(look_made, counted):
        """`instrument-new-1` made at `look_made`, ready 6 s after, and the
        roll's migrate Job done at `counted`."""
        return [([*old, *upgraded()], holder)] + [
            ([old[0], *upgraded(), migrate(7, look >= counted),
              *([pod("instrument-new-1", ready=look >= look_made + 6)] if look >= look_made else [])], holder)
            for look in range(1, look_made + 60)]
    late = [(21, stamped(21, standing + "following the writer until its lease lapses component=\"instrument\"")),
            (22, word(22, no_count))]
    s, _, _, _ = driven(made_at(20, counted=30), said={"instrument-new-1": late}, **instrument)
    holds(s.failed() == [], True, f"no count yet said by a pod made before the migrate Job was done passes ({s.failed()})")
    s, _, _, _ = driven(made_at(20, counted=10), said={"instrument-new-1": late}, **instrument)
    holds(only(s, "instrument-new-1, made +20s, said", "holds no writer-group count for its store yet", "+22.0s",
               "the migrate Job was done +10s"), True,
          f"planted: no count yet, said and never left by a pod made after the migrate Job was done, fails ({s.failed()})")

    # The two words of a look that takes the Lease left free: known, and no
    # word of its readiness. The correct roll ends with its take; with
    # nothing else said, a standby gave no word of its readiness.
    def takes(taken):
        """The old writer's Lease free from +20s, held by
        `instrument-new-1`, ready from +4s, at `taken`; a writer not ready
        for the 6 s after."""
        def held(look):
            return holder if look < 20 else {"instrument": "" if look < taken else "instrument-new-1"}
        return [([*old, *upgraded()], holder)] + [
            ([*([old[0]] if look < 20 else []), *upgraded(), migrate(7, True),
              pod("instrument-new-1", ready=4 <= look <= taken or look > taken + 6)], held(look))
            for look in range(1, taken + 10)]
    for text, level, before_it in ((left_free, " INFO", ready), (unread, " WARN", not_read)):
        taking = stamped(26.5, f"{level} meridian_member::member::standing: a standby: {text} component=\"instrument\"")
        s, _, _, _ = driven(takes(27), said={"instrument-new-1": stood + [(2.5, word(2.5, before_it)), (26.5, taking)]},
                            **instrument)
        holds(s.failed() == [], True, f"a free Lease taken saying \"{text}\" passes ({s.failed()})")
        s = one(stood + [(26.5, taking)], until=60)
        holds(only(s, "its log gives no word of its readiness for 58.5s", f"past {rolls.FIRST_WORD_WITHIN}s"), True,
              f"planted: \"{text}\" said, and no word of its readiness for a minute, fails ({s.failed()})")

    # A task of its standing-by that ended by itself: the word is known, its
    # process ends with exit 0, and the restart is the fault.
    over = [(1.6, word(1.6, "not ready, nothing asked yet on this connection")),
            (3, stamped(3, f"ERROR meridian_member::member::standing: a standby: {ended} component=\"instrument\" "
                           f"ended=\"verdict\"")),
            (4.5, stamped(4.5, standing + "following the writer until its lease lapses component=\"instrument\"")),
            (4.6, word(4.6, "not ready, nothing asked yet on this connection")), (5.5, word(5.5, ready))]
    s = one(stood + over, before=[("instrument-new-1", [line for _, line in (stood + over)[:3]])], until=8, restarted=4)
    holds(only(s, "no container of the runtime restarted", "instrument-new-1/instrument restarted 1 time(s), ended "
               "with exit 0: no container restarts in this roll"), True,
          f"planted: a standby whose verdict's task ended, its process ended and started again, fails by its restart "
          f"alone, its word known ({s.failed()})")


def the_words_a_standby_says_are_the_list(holds):
    """WORDS against the member's own strings: a word added, dropped or put
    differently in the product is seen here, before a cluster runs."""
    member = pathlib.Path(__file__).resolve().parents[2] / "crates/member/src/member"
    code = {name: (member / f"{name}.rs").read_text() for name in ("asked", "standing")}
    refusing = re.search(r'NOT_ASKING: &str =\s*"([^"]*)"', code["asked"])
    said = {re.sub(r"\\\n\s*", "", text).replace("{NOT_ASKING}", refusing.group(1) if refusing else "?")
            for text in re.findall(r'"a standby: ([^"]*)"', "".join(code.values()))}
    holds(said == set(rolls.WORDS), True, f"in one and not the other: {sorted(said ^ set(rolls.WORDS))}; the words rolls.py knows are those crates/member says")


def a_roll_holds_its_jobs_to_succeeding_on_a_line_of_their_own(holds):
    """A Job's pod is no member of the runtime: every Job of the roll's own
    revision succeeded with no restart (CI run 51541545223: two failed the
    line of the members' restarts, and nothing said the Jobs had not
    succeeded)."""
    w = [pod("bor-new-w"), *upgraded()]

    def rolled(*jobs, first=(), **how):
        return driven([([*w, *first], {"bor": "bor-new-w"}), *[([*w, *each], {"bor": "bor-new-w"}) for each in jobs]],
                      upgrade=True, **how)[0]

    def named(s, *said):
        return len(s.failed()) == 1 and "every Job of this roll's revision" in s.failed()[0] \
            and all(each in s.failed()[0] for each in said)
    migrate, running = job_pod("migrate-5"), job_pod("first-run-5", done=False)
    s = rolled([job_pod("migrate-5", done=False), running], [migrate, job_pod("first-run-5")])
    holds(s.failed() == [] and any("revision 5" in what and "first-run-5" in what and "migrate-5" in what
                                   for _, what in s.checked), True,
          f"Jobs: a roll whose every Job succeeded passes, each named with the revision ({s.checked})")
    refused = "ERROR meridian_first_run: the first-run job stopped failed=GET /api/v1/x -> 403: {\"kind\":\"Status\"}"
    again = job_pod("first-run-5", done=False, restarts=1, ended=1)
    s = rolled([migrate, again], before=[(f"{FULL}-first-run-5-x7k2p", [refused])])
    holds(named(s, "first-run-5-x7k2p/first-run restarted 1 time(s)", "has not succeeded", "-> 403"), True,
          f"Jobs, planted: a Job of this revision restarted and not done fails, on the Jobs' line alone, its last "
          f"words said ({s.failed()})")
    s = rolled([migrate, again], [migrate, job_pod("first-run-5", restarts=1, ended=1)])
    holds(named(s, "restarted 1 time(s)"), True, f"Jobs, planted: one that succeeded after a restart fails ({s.failed()})")
    s = rolled([migrate, running])
    holds(named(s, "first-run-5", "has not succeeded"), True, f"Jobs, planted: one still running at the end fails ({s.failed()})")
    failed = job_pod("migrate-5", uid="aaaaa", done=False)
    s = rolled([failed], [failed, migrate])
    holds(named(s, "migrate-5-aaaaa has not succeeded"), True, f"Jobs, planted: one that succeeded at its second pod fails ({s.failed()})")
    s = rolled([running], [job_pod("first-run-5")])
    holds(named(s, "saw no migrate Job made"), True, f"Jobs, planted: a roll whose migrate Job was never seen fails ({s.failed()})")
    # The release's own Jobs say which there are: one that never made a pod
    # is in no look of the pods.
    s = rolled([migrate], podless=[("first-run-5", False)])
    holds(named(s, "first-run-5 has not succeeded", "no pod"), True,
          f"Jobs, planted: one of this revision that never made a pod fails ({s.failed()})")
    s = rolled([migrate], podless=[("first-run-4", False), ("backup-29432105", False), ("first-run-5", True)])
    holds(s.failed() == [] and any("first-run-5" in what for _, what in s.checked), True,
          f"Jobs: another revision's, or a CronJob's, is not this roll's; one that succeeded with no pod seen is "
          f"({s.failed()})")
    s = rolled([migrate], jobs_read=False)
    holds(named(s, "Jobs were not read"), True, f"Jobs, planted: a release whose Jobs were not read fails ({s.failed()})")
    # Another revision's, there from the roll before: its restart is a fault
    # of its own, and its state is not this roll's.
    left = job_pod("first-run-2", done=False)
    s = rolled([migrate, left], [migrate], first=[left])
    holds(s.failed() == [], True, "Jobs: another revision's, not done when the roll replaced it, is not this roll's")
    s = rolled([migrate, job_pod("first-run-2", done=False, restarts=1, ended=1)], [migrate], first=[left])
    holds(named(s, "first-run-2-x7k2p/first-run restarted 1 time(s)"), True,
          f"Jobs, planted: another revision's of this checkout's image restarted in the roll fails ({s.failed()})")


def a_roll_keeps_its_restarted_containers_logs_and_says_the_database_pods_replaced(holds):
    """What CI run 51541545223 could not be asked: twelve lines a restarted
    container were printed, none kept."""
    long = [f"line {n}" for n in range(rolls.BEFORE)]
    looks = rolled_back(extra=[])
    looks = [([*pods, *database(*range(min(at, 2)))], holders) for at, (pods, holders) in enumerate(looks)]
    with tempfile.TemporaryDirectory() as scratch:
        kept = pathlib.Path(scratch, "kept.log")
        s, _, printed, _ = driven(looks, before=[("bor-new-w", [*long[len(STEPPED):], *STEPPED])], across=True, kept=kept,
                                  said={"bor-old-1": [(1, "the next holder's words")],
                                        "bor-new-w": [(1, "the first holder's words")]})
        text = kept.read_text() if kept.exists() else ""
    holds(s.failed() == [] and f"line {rolls.BEFORE - 1}" in text and "bor-new-w/bor restarted" in text, True,
          f"kept: a restarted container's {rolls.BEFORE} lines go to the file, not the {12} printed ({s.failed()})")
    holds("the next holder's words" in text and "the first holder's words" in text, True,
          "kept: and the last lines of each pod that held its store's Lease, there or gone")
    holds(any("pods of the database's set replaced in this roll: 2 (database-0, database-1)" in line
              for line in s.noted + printed), True, f"the database pods replaced are printed ({s.noted})")


def the_published_releases_restarts_are_allowed_by_name_and_no_others(holds):
    """The named allowance (rolls_published.py), each of its conditions
    planted broken. The lines are CI run 51541545223's."""
    last = rolls_published.LACKING
    lease = ("INFO meridian_member::member::standing: this member holds the lease: taking the writer's partitions over "
             "component=\"bor\"")
    cut = ("ERROR meridian_bor: the book is unavailable: db error: FATAL: terminating connection due to administrator "
           "command [sqlstate 57P01]")
    seat = "INFO meridian_member::member: took the seat through the ownership record component=\"bor\" epoch=121 items=0"
    fenced = ("ERROR meridian_member::member: stepping down: this member no longer writes component=\"bor\" "
              "why=\"the store's epoch is 124, past this writer's 123\"")
    a, b = [lease, cut], [seat, fenced]

    def rolled(said=a, ended=1, image=THEIRS, again=(0,), version=last, times=1, component="bor", **how):
        """A roll in which `<component>-old-1` restarted `times`, a look
        each, the database's pods `again` replaced."""
        name = f"{component}-old-1"
        looks = [([pod("bor-new-w"), pod(name, image), *upgraded(), *database()], {"bor": "bor-new-w"})]
        looks += [([pod("bor-new-w"), pod(name, image, restarts=n, ended=ended), *upgraded(), *database(*again)],
                   {"bor": "bor-new-w"}) for n in range(1, times + 1)]
        return driven(looks, before=[(name, said)], published=version, upgrade=True, **how)[0]

    def red(s, *said):
        return len(s.failed()) == 1 and "no container of the runtime restarted" in s.failed()[0] \
            and all(each in s.failed()[0] for each in said)
    for what, how, line in (("cut off after it took the Lease", {}, cut),
                            ("fenced after its own seat", {"said": b, "ended": 75}, fenced)):
        s = rolled(**how)
        holds(s.failed() == [] and any("allowed" in note and line in note and last in note for note in s.noted), True,
              f"published: a writer of it {what}, a database pod replaced, is allowed and printed with its line "
              f"({s.failed()} {s.noted})")
    ended = "INFO async_nats: event: closed"
    detail = ["ERROR meridian_bor: the book is unavailable: db error: FATAL: the database system is not accepting "
              "connections", "DETAIL: Hot standby mode is disabled. [sqlstate 57P03]", ""]
    for what, said in (("a line of no error after it", [lease, cut, ended]),
                       ("the database's own detail on lines of their own", [lease, *detail]),
                       ("an earlier error of another cause", [lease, "ERROR meridian_bor: another cause", cut])):
        s = rolled(said=said)
        holds(s.failed() == [], True, f"published: a writer cut off, {what}, is allowed ({s.failed()})")
    # The proof is the error it ended on: one it recovered from proves nothing.
    another, pool = "ERROR meridian_bor: another cause", "ERROR r2d2: error connecting to server"
    for what, said, code in (("cut off, then ended on another cause", [lease, cut, another], 1),
                             ("a connection refused, then another cause", [lease, pool, another], 1),
                             ("another cause, then a connection refused", [lease, another, pool], 1),
                             ("cut off, then a panic", [lease, cut, "thread 'main' panicked at src/main.rs:1:1:"], 1),
                             ("cut off, then an error with no level", [lease, cut, "Error: another cause"], 1),
                             ("fenced, then another cause", [seat, fenced, CAUSE], 75),
                             ("fenced before its own seat", [fenced, seat], 75)):
        s = rolled(said=said, ended=code)
        holds(red(s, "-old-1"), True, f"published, planted: {what} fails ({s.failed()})")
    major, minor, build = last.split(".")
    for version in (f"{major}.{minor}.{int(build) + 1}", f"{major}.{int(minor) + 1}.0"):
        s = rolled(version=version)
        holds(red(s, version, "LACKING"), True, f"published, planted: a newer version's restart fails ({s.failed()})")
    for version in ("", "latest", f"{last}-rc1"):
        s = rolled(version=version)
        holds(red(s, "is not known"), True, f"published, planted: with its version {version!r} it fails ({s.failed()})")
    s = rolled(again=())
    holds(red(s, "no pod of the database's set replaced"), True,
          f"published, planted: a restart with no database pod replaced fails ({s.failed()})")
    s = rolled(again=(0, 1), times=2)
    holds(s.failed() == [], True, f"published: two of one store, two database pods replaced, are allowed ({s.failed()})")
    s = rolled(again=(0, 1), times=3)
    holds(red(s, "2 of the bor allowed already"), True, f"published, planted: one too many fails ({s.failed()})")
    s = rolled(image=OURS)
    holds(red(s, "no container restarts in this roll"), True,
          f"published, planted: the same restart of this checkout's release fails ({s.failed()})")
    for what, how in (("said nothing of the database", {"said": [lease, "ERROR meridian_bor: another cause"]}),
                      ("cut off before it held the Lease", {"said": [cut, lease]}),
                      ("ended with 1 fenced", {"said": b}), ("ended with 75 cut off", {"ended": 75}),
                      ("fenced with no seat of its own shown", {"said": [fenced], "ended": 75}),
                      ("fenced, giving another cause", {"said": [seat, CAUSE], "ended": 75}),
                      ("its log not read", {"said": []}), ("of a workload with no Lease", {"component": "dashboard"})):
        s = rolled(**how)
        holds(red(s, "-old-1"), True, f"published, planted: a restart {what} fails ({s.failed()})")

    # The published chart's Job pods, refused their rights after a rollback.
    # Its words are its code's (crates/first-run/src/cluster.rs and
    # crates/first-run-bin at eece34f2): the run's log kept none.
    refused = ('ERROR meridian_first_run: the first-run job stopped failed=GET /api/v1/namespaces/default/secrets/d -> '
               '403: {"kind":"Status","status":"Failure","reason":"Forbidden","code":403}')
    w = [pod("bor-old-1", THEIRS), *upgraded()]

    def jobs(version=last, image=THEIRS, said=refused, job="first-run-2", previous=()):
        name = f"{FULL}-{job}-x7k2p"
        looks = [(w, {"bor": "bor-old-1"})] + [
            ([*w, job_pod("migrate-2", image=THEIRS), job_pod(job, done=False, image=image, restarts=n, ended=1)],
             {"bor": "bor-old-1"}) for n in (1, 2)]
        lines = [(0, line) for line in ([said] if isinstance(said, str) else said) if line]
        return driven(looks, said={name: lines}, before=[(name, previous)] if previous else (),
                      published=version, upgrade=True)[0]
    unread = "unable to retrieve container logs for containerd://a24a8af8165f"
    s = jobs(previous=[unread])
    holds(s.failed() == [] and any("allowed" in note and "-> 403" in note for note in s.noted), True,
          f"published: its Job on its 403, said in its own log where the last container's was not kept, is allowed "
          f"({s.failed()} {s.noted})")
    for what, how in (("a newer version", {"version": f"{major}.{minor}.{int(build) + 1}"}),
                      ("this checkout's image", {"image": OURS}), ("no 403 said", {"said": "ERROR: another cause"}),
                      ("a 403 before another cause", {"said": [refused, refused.replace("403", "500")]}),
                      ("a 403 said after another cause", {"said": [stamped(3, refused.replace("403", "500")),
                                                                   stamped(1, refused)]}),
                      ("no log read", {"said": "", "previous": [unread]}), ("the migrate Job", {"job": "migrate-2"})):
        s = jobs(**how)
        holds(len(s.failed()) == 1 and "every Job of this roll's revision" in s.failed()[0], True,
              f"published, planted: a Job's restart with {what} fails ({s.failed()})")


def the_published_lakes_end_on_its_streams_broker_is_allowed_by_name(holds):
    """The published lake's one more ending (rolls_published.py, STREAM),
    each of its conditions planted broken. The line is CI run 51675426015's,
    as far as its log kept it; what follows is the client library's."""
    last = rolls_published.LACKING
    major, minor, build = last.split(".")
    lease = ("INFO meridian_member::member::standing: this member holds the lease: taking the writer's partitions over "
             "component=\"lake\"")
    cut = ("ERROR meridian_lake: the write-ahead stream's broker: handler for `nats://fo-meridian-runtime-broker-jetstream-0"
           ".fo-meridian-runtime-broker-jetstream-members.meridian-failover-e2e.svc.cluster.local:4222,"
           "nats://fo-meridian-runtime-broker-jets")
    whole = cut + "tream-1:4222` failed: "
    dns = whole + "DNS error: failed to lookup address information: Name or service not known"
    database_cut = "ERROR meridian_lake: the lake is unavailable: db error: FATAL [sqlstate 57P01]"

    def rolled(line=cut, at=2.5, said=None, ended=1, by=1, times=1, image=THEIRS, version=last, component="lake",
               again=True, data=(), beside=None):
        """A roll in which `<component>-old-1` ended at `at`, saying `line`,
        `times` times. The broker's first server is gone at the third look,
        there and not ready at the fourth and ready from the fifth: made
        `again`, or the same pod. `beside` is what `<component>-old-2`, ended
        once too, said, and `data` the database's pods replaced."""
        name, other = f"{component}-old-1", f"{component}-old-2"

        def look(n):
            servers = upgraded()
            if n >= 2:
                servers[0] = pod(BROKERS[0], ready=n > 3, component="broker")
                servers[0]["metadata"]["uid"] = "again" if again else ""
            ends = max(0, n - 4)
            return ([pod(f"{component}-new-w"), pod(name, image, restarts=ends * by, ended=ended if ends else None),
                     pod(other, image, restarts=1 if ends and beside else 0, ended=1 if ends and beside else None),
                     *(servers[1:] if n == 2 and again else servers), *database(*(data if n >= 2 else ()))],
                    {component: f"{component}-new-w"})
        lines = said or [lease, line if at is None else stamped(at, line)]
        return driven([look(n) for n in range(5 + times)], before=[(name, lines), (other, beside or [])],
                      leased=(component,), stepping=(component,), published=version, upgrade=True)[0]

    def red(s, *said):
        return len(s.failed()) == 1 and "no container of the runtime restarted" in s.failed()[0] \
            and all(each in s.failed()[0] for each in said)
    for what, line, told in (("the detail cut, which is said", cut, "is cut"),
                             ("a name that did not resolve", dns, "DNS error"),
                             ("a server that timed out", whole + "timed out", "timed out")):
        s = rolled(line)
        holds(s.failed() == [] and any("allowed" in note and told in note and last in note and "1 of at most 1" in note
                                       for note in s.noted), True,
              f"published: the lake ended on its stream's broker while a server was gone, {what}, is allowed "
              f"({s.failed()} {s.noted})")
    s = rolled(at=3.5)
    holds(s.failed() == [], True, f"published: and while the server was there and not ready ({s.failed()})")
    s = rolled(data=(0,), beside=[lease, database_cut])
    holds(s.failed() == [] and sum("1 of at most 1" in note for note in s.noted) == 2, True,
          f"published: it and a lake its database cut off, one pod of each set replaced, are counted apart "
          f"({s.failed()} {s.noted})")
    s = rolled(again=False)
    holds(red(s, "no pod of the broker's set replaced"), True,
          f"published, planted: with no broker server replaced it fails ({s.failed()})")
    s = rolled(again=False, data=(0, 1, 2))
    holds(red(s, "no pod of the broker's set replaced"), True,
          f"published, planted: nor do the database's pods count for it ({s.failed()})")
    s = rolled(times=2)
    holds(red(s, "1 of the lake allowed already"), True, f"published, planted: one too many fails ({s.failed()})")
    for detail in ("authorization violation: nats: Authorization Violation", "failed signing nonce"):
        s = rolled(whole + detail)
        holds(red(s, "refused its credential"), True, f"published, planted: \"{detail}\" fails ({s.failed()})")
    s = rolled(version=f"{major}.{minor}.{int(build) + 1}")
    holds(red(s, "LACKING"), True, f"published, planted: a newer version's fails ({s.failed()})")
    for what, at in (("before a server went", 0.5), ("after it was ready again", 4.5), ("at no time its log gives", None)):
        s = rolled(at=at)
        holds(red(s, "no broker server gone or not ready when it ended"), True,
              f"published, planted: an exit {what} fails ({s.failed()})")
    then = stamped(2.5, cut)
    for what, how in (("of this checkout's release", {"image": OURS}), ("ended with 75", {"ended": 75}),
                      ("two exits between two looks", {"by": 2}), ("before it held the Lease", {"said": [then, lease]}),
                      ("then ended on another cause", {"said": [lease, then, "ERROR meridian_lake: another cause"]}),
                      ("said within another error", {"line": cut.replace("lake: ", "lake: another cause: ", 1)}),
                      ("said by another store", {"line": cut.replace("meridian_lake", "meridian_bor"),
                                                 "component": "bor"}),
                      ("said by the lake's reader", {"component": "lake-reader"})):
        s = rolled(**how)
        holds(any("no container of the runtime restarted" in each for each in s.failed()), True,
              f"published, planted: the lake's stream's broker, {what}, fails ({s.failed()})")


def the_second_upgrades_first_look_allows_nobody_for_the_stores_named(holds):
    """After a rollback across the grammar change nobody holds a moved
    leased store's Lease (moved.py; the decisions log, 2026-12-25): the
    second upgrade's first look allows that for the stores named, and no
    other; and each has a holder again by the roll's end, a pod of the
    upgraded release, ready. PR CI 51739735267: "held by nobody:
    conductor", then cd5dd took it 56 s in."""
    def again(taken="conductor-new-a", ready=True, nobody=("conductor",), bor="bor-old-1", first="", image=OURS):
        stood = [pod("conductor-new-a", image, ready=False), pod("conductor-new-b", ready=False),
                 pod("conductor-old-x", THEIRS, ready=False)]
        back = [pod("conductor-new-a", image, ready=ready), pod("conductor-new-b")]
        return driven([([pod("bor-old-1", THEIRS), *stood, *upgraded(0)], {"bor": bor, "conductor": first}),
                       ([pod("bor-old-1", THEIRS), *stood, *upgraded(3)], {"bor": bor, "conductor": first}),
                       ([pod("bor-old-1", THEIRS), *back, *upgraded(3)], {"bor": bor, "conductor": taken})],
                      leased=("bor", "conductor"), stepping=("bor", "conductor"), upgrade=True, nobody=nobody)[0]

    def only(s, *words):
        # The standbys' own wait beside no upgraded holder is another check's.
        mine = [what for what in s.failed() if "allowed no holder at its start" in what]
        return len(mine) == 1 and all(word in mine[0] for word in words)
    s = again()
    holds(s.failed() == [] and any("allowed nobody: conductor" in what for _, what in s.checked)
          and any("conductor: conductor-new-a took its Lease +2s" in what for _, what in s.checked), True,
          f"nobody holding a store named, and a ready upgraded holder of it by the roll's end, passes ({s.checked})")
    s = again(nobody=())
    holds(any("held by nobody: conductor" in what for what in s.failed()), True,
          f"planted: the same first look with no store named fails as it did ({s.failed()})")
    s = again(bor="")
    holds(any("held by nobody: bor" in what for what in s.failed()), True,
          f"planted: nobody holding a store that was not named fails, by name ({s.failed()})")
    s = again(nobody=("conductor", "street"))
    holds(s.failed() == [], True, f"a name that is no leased store of this run allows nothing more ({s.failed()})")
    s = again(taken="")
    holds(only(s, "conductor: nobody holds its Lease"), True,
          f"planted: a store named that nobody holds at the roll's end fails ({s.failed()})")
    s = again(ready=False)
    holds(only(s, "conductor: conductor-new-a holds its Lease and is not ready"), True,
          f"planted: its holder not ready at the roll's end fails ({s.failed()})")
    s = again(image=THEIRS)
    holds(only(s, "conductor: conductor-new-a, of the published release, holds its Lease"), True,
          f"planted: a published holder of it fails ({s.failed()})")
    s = again(taken="conductor-new-z")
    holds(only(s, "conductor: its Lease names conductor-new-z, no pod of it now there"), True,
          f"planted: a holder that is no pod there fails ({s.failed()})")
    # Any holder at the first look is a fault for a store held to nobody:
    # the rollback's watch had ended, and nobody takes once the broker is
    # rolled back (the decisions log, 2026-12-25 04:17, 3).
    s = again(first="conductor-new-a")
    holds(len(s.failed()) == 1 and "ruled to serve nothing while rolled back and held all the same: conductor by "
          "conductor-new-a" in s.failed()[0], True,
          f"planted: a store named that is held at the first look fails, by name ({s.failed()})")
    # The take rule at a rollback's end is asked of the stores held to
    # another ruling too (`but`): the conductor's kept copy taking its Lease
    # once every server of the broker is rolled back.
    kept = [pod("conductor-new-a", ready=False), pod("conductor-old-x", THEIRS, ready=False)]

    def back(take):
        return driven([([pod("bor-old-1", THEIRS), *kept, *brokers(n)],
                        {"bor": "bor-old-1", "conductor": "conductor-new-a" if at in (0, take) else ""})
                       for at, n in enumerate((0, 2, 3, 3, 3))], leased=("bor", "conductor"),
                      stepping=("bor", "conductor"), across=True, but=("conductor",))[0]
    took = [what for what in back(3).failed() if "took a store's Lease" in what]
    holds(len(took) == 1 and "conductor-new-a, on the upgraded release, took the conductor's Lease +3s, after every "
          "server of the broker was rolled back (+2s)" in took[0], True,
          f"planted: a held store's kept copy taking its Lease once the broker is rolled back fails ({back(3).failed()})")
    holds(not [what for what in back(2).failed() if "took a store's Lease" in what], True,
          "its take seen at the look that saw the last server rolled back is not that fault")


def the_second_upgrade_allows_a_moved_stores_published_copy_its_crash_loop_and_no_other(holds):
    """While rolled back across a moved store's migration its published copy
    ends on the schema again and again until the second upgrade deletes it
    (PR CI 51739735267: 7gjkm, seven times, gone 56 s into the second
    upgrade). One more of those exits inside the second upgrade's watch is
    allowed by all of: a store named, a pod there at the first look that had
    restarted before it, one exit with 1, saying SCHEMA_AHEAD (the decisions
    log, 2026-12-25)."""
    ahead = ["2026-12-25T07:10:40Z ERROR meridian_conductor: the configuration store's database is at schema version "
             f"46, which is {rolls.SCHEMA_AHEAD} (44)."]

    def again(said=ahead, name="conductor-old-x", before=3, after=4, ended=1, named=("conductor",), at_first=True,
              image=THEIRS, twice=False, component=None, kept=(), ran=("2026-12-25T07:10:40Z",) * 2):
        new = [pod("conductor-new-a", ready=False), pod("conductor-new-b", ready=False)]
        was = [pod(name, image, ready=False, restarts=before, ended=1 if before else None, component=component, ran=ran)]
        now = [pod(name, image, ready=False, restarts=after, ended=ended, component=component, ran=ran)]
        more = [pod(name, image, ready=False, restarts=after + 1, ended=ended, component=component, ran=ran)]
        hold = {"bor": "bor-old-1", "conductor": ""}
        return driven([([pod("bor-old-1", THEIRS), *new, *(was if at_first else []), *upgraded(0)], hold),
                       ([pod("bor-old-1", THEIRS), *new, *now, *upgraded(3)], hold),
                       ([pod("bor-old-1", THEIRS), *new, *(more if twice else now), *upgraded(3)], hold),
                       ([pod("bor-old-1", THEIRS), pod("conductor-new-a"), pod("conductor-new-b"), *upgraded(3)],
                        {**hold, "conductor": "conductor-new-a"})],
                      before=[(name, said)], said={name: [(0, line) for line in kept]}, leased=("bor", "conductor"), stepping=("bor", "conductor"), upgrade=True,
                      nobody=("conductor",), ahead=named)[0]

    def restarted(s):
        return [what for what in s.failed() if "no container of the runtime restarted" in what]
    s = again()
    holds(restarted(s) == [] and any("conductor-old-x/conductor restarted, exit 1" in note and "1 so far" in note
                                     for note in s.noted), True,
          f"the published copy of a store named ending on the schema once more is allowed, and said ({s.failed()} {s.noted})")
    s = again(twice=True)
    holds(restarted(s) == [] and any("2 so far" in note for note in s.noted), True,
          f"and twice in the roll, each counted and said ({s.failed()} {s.noted})")
    s = again(name="conductor-reader-old-x", component="conductor-reader")
    holds(restarted(s) == [], True, f"and the store's published reader's ({s.failed()})")
    # What must stay a fault, each by itself.
    for what, how in (("exit 1 without saying the schema is ahead", {"said": ["ERROR meridian_conductor: the key could not be read"]}),
                      ("its last words not read", {"said": []}),
                      ("a store not held as moved", {"named": ("bor",)}),
                      ("no store named: any other roll", {"named": ()}),
                      ("a pod made in the second upgrade", {"at_first": False}),
                      ("a pod whose first failure falls inside it", {"before": 0, "after": 1}),
                      ("two exits between two looks", {"after": 5}),
                      ("another exit code", {"ended": 75}),
                      ("a restart of the upgraded release's replacement", {"image": OURS})):
        s = again(**how)
        holds(len(restarted(s)) == 1, True, f"planted: {what} fails ({s.failed()})")
    s = again(said=[])
    holds(any("nor shown to be its store's crash loop on a schema ahead of it since the rollback: its last words were not "
              "read" in what for what in restarted(s)), True,
          f"and the fault ends on the condition not shown ({s.failed()})")
    # The kubelet no longer has the ended container's words (5 of 7gjkm's 7
    # restarts): shown then by what the watch read of that pod within that
    # container's times, as its status gives them, and by nothing else.
    s = again(said=[rolls.UNRETRIEVABLE + " for containerd://be16"], kept=ahead)
    holds(restarted(s) == [] and any("0 by its last words, 1 by words the watch read" in note for note in s.noted), True,
          f"its last words not retrievable, the watch's own of that container saying the schema: allowed ({s.failed()} {s.noted})")
    who = "conductor-old-x"

    def shown(said, words, uid="u1", ran=("2026-12-25T07:10:40Z", "2026-12-25T07:10:40Z")):
        roll = {"first": {"pods": {who: {"uid": "u1", "runs": {"conductor": (3, 1)}}}}, "words": {who: words}}
        return rolls.ended_ahead(roll, {"who": who, "container": "conductor", "by": 1, "exit": 1, "ran": ran,
                                        "said": said}, {"component": "conductor", "uid": uid}, ["conductor"])[0]
    gone, other = [rolls.UNRETRIEVABLE + " for containerd://be16"], "2026-12-25T07:10:40.5Z ERROR the key could not be read"

    def at(second, line=ahead[0], container="conductor", uid="u1"):
        return (uid, container, line.replace(line.split(" ")[0], f"2026-12-25T07:10:{second}Z"))
    mine = [at("40.6")]
    holds(shown(ahead, []) == "last" and shown(gone, mine) == "kept"
          and shown(gone, [*mine, at("42.0", other), ("u1", "conductor", other[23:])]) == "kept"
          and shown(gone, [at("41.99")]) == "kept" and shown(gone, [("u1", "conductor", gone[0] + mine[0][2])]) == "kept", True,
          "the two ways a published copy's end on the schema is shown: the kept by the lines within its container's times, "
          "to a second past the one it finished in, a line glued behind the kubelet's answer by its own time")
    holds(shown(gone, [*mine, at("40.1", other)]) == "kept", True,
          "a container ended at count 2, the one before it saying a line in the second it started in, read later: the "
          "latest by its time decides, not the last read")
    holds(shown(gone, [at("40.9", other), *mine]), False, "planted: the other line the later by its time, read first, is not shown")
    for what, said, words, how in (("unretrievable and nothing kept", gone, [], {}),
                                   ("the schema said by an earlier container only", gone, [at("20.9")], {}),
                                   ("the schema said two seconds after the one it finished in", gone, [at("42.0")], {}),
                                   ("the schema said by another container of the pod", gone, [at("40.6", container="proxy")], {}),
                                   ("kept words of another pod under its name", gone, [at("40.6", uid="u0")], {}),
                                   ("the judged pod another than the one at the first look", gone, mine, {"uid": "u2"}),
                                   ("the ended container saying something else last", gone, [*mine, at("40.7", other)], {}),
                                   ("no times in the pod's status", gone, mine, {"ran": [None, None]}),
                                   ("no status of an ended container at all", gone, mine, {"ran": None}),
                                   ("its start alone in the status", gone, mine, {"ran": ["2026-12-25T07:10:40Z", None]}),
                                   ("a time in the status that is no time", gone, mine, {"ran": ("2026-12-25T07:10:40Z", "soon")}),
                                   ("last words read and saying something else, whatever is kept", [other], mine, {}),
                                   ("no last words at all, whatever is kept", [], mine, {}),
                                   ("the sentence among other words", [other, *gone], mine, {})):
        holds(shown(said, words, **how), False, f"planted: {what} is not shown")


def a_standing_copys_wait_starts_at_its_last_stretch_not_ready_before_the_first_look(holds):
    """A copy standing not ready at an upgrade's first look is timed from
    the first word of its last stretch not ready before that look, and from
    its last word where that is "ready" (the decisions log, 2026-12-25,
    "Part 3a's harness after its second red round", 1). PR CI's second run
    of PR 259: lt5h7 was ready for 61.7 s of the rollback, refused from 37 s
    before the first look, and the check counted the 61.7 s as "ready said
    and its pod not"."""
    READY, REFUSED = "ready, it could take the lease", "not ready, the broker refused its ask on this connection"
    AWAY, FIRST = "not ready, it has no connection to the broker now", "not ready, nothing asked yet on this connection"

    def again(*said, takes=2):
        stood = [pod("conductor-new-a", ready=False), pod("conductor-new-b", ready=False)]
        back = [pod("conductor-new-a"), pod("conductor-new-b")]
        looks = [([*stood, *upgraded(0)], {"conductor": ""}), ([*stood, *upgraded(3)], {"conductor": ""})]
        looks += [([*stood, *upgraded(3)], {"conductor": ""})] * (takes - 2) + [([*back, *upgraded(3)],
                                                                                 {"conductor": "conductor-new-a"})]
        lines = [(at, word(at, why, connection)) for at, why, connection in said]
        s = driven(looks, said={"conductor-new-a": lines, "conductor-new-b": lines}, leased=("conductor",),
                   stepping=("conductor",), upgrade=True, nobody=("conductor",))[0]
        return s, [what for what in s.failed() if "longer than each reason" in what], next(
            what for _, what in s.checked if "longer than each reason" in what)
    rollback = [(-100, FIRST, 1), (-99.9, READY, 1), (-38.3, AWAY, 1), (-37.2, FIRST, 2), (-37.1, REFUSED, 2)]
    s, slow, line = again(*rollback, (1.4, FIRST, 3), (1.5, READY, 3))
    holds(s.failed() == [] and "conductor-new-a was not ready from -38s, the first word of its last stretch not "
          "ready before the first look" in line and f'"{READY}" 0.5s' in line, True,
          f"a copy ready for 60 s of the rollback, then refused, then the first look, then a take, passes ({line})")
    s, slow, line = again((-30, FIRST, 1), (-29.9, READY, 1))
    holds(len(slow) == 1 and "its log said ready 31.9s before, and its pod was not, past 22s" in slow[0]
          and "from -30s, its last word \"ready\" and its pod not" in slow[0], True,
          f"planted: its last word \"ready\", 30 s before the first look, and its pod not ready, fails ({line})")
    s, slow, line = again(*rollback, takes=12)
    holds(len(slow) == 1 and "refused 11.0s after every server of the broker was rolled, past 7s" in slow[0], True,
          f"planted: refused 11 s past the broker's roll fails, as it did ({line})")
    s, slow, line = again((-50, REFUSED, 2), (1.5, READY, 3))
    holds(s.failed() == [] and "from -50s, the oldest word its log's tail kept: the stretch may have begun "
          "before it" in line, True, f"a tail that does not reach the stretch's start is said, and starts at its "
          f"oldest word ({line})")
    s, slow, line = again((-50, FIRST, 1), (-20, FIRST, 2), (1.5, READY, 3))
    holds(len(slow) == 1 and "lasted 30.0s, past 22s" in slow[0], True,
          f"planted: a connection settling 30 s before the first look, inside its last stretch, fails ({line})")


def a_look_at_a_held_stores_lease_that_was_not_answered_is_no_answer(holds):
    """The review's finding 6: the run asked `kubectl get lease` for a store
    held to nobody and read a call that failed as "held by nobody". It asks
    the watch's last answered look instead (`Rolls.holder`, `Rolls.held`):
    a look not answered changes nothing, and with none answered nothing is
    known, which is never nobody."""
    now = {"held": "conductor-new-a", "answered": True, "at": 100.0}
    time_of = {"clock": lambda: now["at"], "wait": lambda seconds: now.update(at=now["at"] + seconds)}

    def kubectl(args, **_):
        if not now["answered"]:
            return SimpleNamespace(returncode=1, stdout="")
        items = [pod("conductor-new-a", ready=False)] if "pods" in args else [
            {"metadata": {"name": f"{FULL}-conductor"}, "spec": {"holderIdentity": now["held"] and f"{now['held']}_17"}}]
        return SimpleNamespace(returncode=0, stdout=json.dumps({"items": items}))
    run = rolls.Rolls("ns", "fo", FULL, OURS, ("conductor",), ("conductor",), run=kubectl, say=lambda line: None,
                      threaded=False, kept_at=None, **time_of)
    holds(run.holder("conductor") is None and len(run.held(["conductor"])) == 1, True,
          "before any watch, who holds a store's Lease is not known: no answer, and not nobody")
    run.begin(Checks(), "the rollback")
    holds((run.holder("conductor"), run.held(["conductor"]))
          == ("conductor-new-a", ["conductor: conductor-new-a still holds its Lease"]), True,
          "a holder the last look saw is named")
    now.update(answered=False)
    holds(run.watch.look() is False and run.holder("conductor") == "conductor-new-a" and bool(run.held(["conductor"])),
          True, "planted: the cluster not answering leaves the holder the last answered look saw, never nobody")
    now.update(answered=True, held="")
    run.watch.look()
    holds((run.holder("conductor"), run.held(["conductor"])) == ("", []), True,
          "the Lease seen free by an answered look is nobody's")
    now.update(answered=False)
    silent = rolls.Rolls("ns", "fo", FULL, OURS, ("conductor",), ("conductor",), run=kubectl, say=lambda line: None,
                         threaded=False, kept_at=None, **time_of)
    silent.begin(Checks(), "the rollback")
    holds(silent.holder("conductor") is None and "no look of the watch's was answered" in silent.held(["conductor"])[0],
          True, f"planted: a watch with no look answered knows no holder, and says so ({silent.held(['conductor'])})")
    failover = (pathlib.Path(__file__).resolve().parents[1] / "failover/run.py").read_text()
    holds("map(holder, free)" not in failover and "if holder(w)" not in failover
          and failover.count("ROLLS.held(free)") == 2 and "ROLLS.holder(workload) if workload in free" in failover, True,
          "the run asks the watch, not `kubectl get lease`, at both places it asks who holds a held store's Lease")


def a_held_stores_copy_that_turns_not_ready_beside_nobody_is_held_to_its_words(holds):
    """The review's finding 4: in the second upgrade a copy of a store
    allowed no holder at its start that was ready and turned not ready
    while nobody held its Lease was judged by neither rule: one asks for a
    published holder, the other for any. Ruled built (the decisions log,
    2026-12-25, "Part 3a's harness after its second red round", 4): such a
    turn is held to its words, as one beside a published holder is."""
    READY, AWAY = "ready, it could take the lease", "not ready, it has no connection to the broker now"
    FIRST, REFUSED = "not ready, nothing asked yet on this connection", "not ready, the broker refused its ask on this connection"

    def again(*said, back=6, taker="conductor-new-a", nobody=("conductor",), take=7):
        """`conductor-new-a` ready at 2, not ready from 4 to `back`, beside
        nobody until `taker` takes the Lease at `take`."""
        def at(n):
            return ([pod("conductor-new-a", ready=n in (2, 3) or n >= back), pod("conductor-new-b", ready=n >= 2),
                     *upgraded(3 if n else 0)], {"conductor": taker if n >= take else ""})
        lines = [(-50, word(-50, REFUSED, 1)), (0.5, word(0.5, FIRST, 2)), (0.6, word(0.6, READY, 2)),
                 *[(when, word(when, why, connection)) for when, why, connection in said]]
        s = driven([at(n) for n in range(take + 1)], said={"conductor-new-a": lines, "conductor-new-b": lines[:3]},
                   leased=("conductor",), stepping=("conductor",), upgrade=True, nobody=nobody)[0]
        return s, [what for what in s.failed() if "turned not ready while" in what or "longer than each reason" in what]
    s, mine = again((3.2, AWAY, 2), (5.0, FIRST, 3), (5.1, READY, 3))
    holds(s.failed() == [] and any("conductor-new-a turned not ready +4s while nobody held the conductor's Lease" in what
                                   and "ready again" in what for _, what in s.checked), True,
          f"a copy that turned not ready beside nobody, saying why, and was ready again passes, and is named ({s.checked})")
    s, mine = again((5.1, READY, 2))
    holds(len(mine) == 1 and "while nobody held the conductor's Lease" in mine[0]
          and "its log does not say why it could not take the Lease" in mine[0], True,
          f"planted: a copy that turned not ready beside nobody with no word why fails ({s.failed()})")
    s, mine = again((3.2, AWAY, 2), back=99, taker="conductor-new-b")
    holds(any("while nobody held the conductor's Lease" in what and "still not ready at the roll's end" in what
              for what in mine), True, f"planted: one that said why and is still not ready at the roll's end fails ({mine})")
    s, mine = again((3.2, AWAY, 2), (3.3, FIRST, 3), (30.0, READY, 3), back=31, take=32)
    holds(len(mine) == 1 and "conductor-new-a turned not ready +3s" in mine[0] and "past 22s" in mine[0], True,
          f"planted: one that said why and settled for longer than its reason allows fails ({mine})")
    s, mine = again((5.1, READY, 2), nobody=())
    holds(mine == [] and any("held by nobody: conductor" in what for what in s.failed()), True,
          f"a store not named is not asked this: nobody holding it is the first look's fault, as it was ({s.failed()})")


def a_held_stores_time_from_first_ready_to_its_take_and_the_longest_refused_spell_are_printed(holds):
    """Printed, not bounded yet (the decisions log, 2026-12-25, "Part 3a's
    harness after its second red round", 4, and "the third session's
    points", 1): how long a store nobody held stayed free once a copy of it
    said it was ready (the review's finding 5), and the longest a copy said
    it was refused on one connection before it made another, which
    MOVES_WITHIN is not held to: 8.41 s, the book's, in PR CI's first run of PR 259."""
    READY, REFUSED = "ready, it could take the lease", "not ready, the broker refused its ask on this connection"
    FIRST = "not ready, nothing asked yet on this connection"
    stood = [pod("conductor-new-a", ready=False), pod("conductor-new-b", ready=False)]
    looks = [([*stood, *upgraded(3 if n else 0)], {"conductor": ""}) for n in range(4)]
    looks += [([pod("conductor-new-a"), pod("conductor-new-b")] + upgraded(3), {"conductor": "conductor-new-b"})]

    def again(*said):
        lines = [(at, word(at, why, connection)) for at, why, connection in said]
        s = driven(looks, said={"conductor-new-a": lines, "conductor-new-b": lines[:5]}, leased=("conductor",),
                   stepping=("conductor",), upgrade=True, nobody=("conductor",))[0]
        return (next(what for _, what in s.checked if "allowed no holder at its start" in what),
                next((what for what in s.noted if "refused on one connection" in what), ""))
    took, spell = again((-37.1, REFUSED, 2), (-29.7, FIRST, 3), (-29.6, REFUSED, 3), (-22.19, FIRST, 4),
                        (-22.1, REFUSED, 4), (1.4, FIRST, 5), (1.5, READY, 5))
    holds("conductor: conductor-new-b took its Lease +4s, seen 2.5s after a copy of it first said it was ready "
          "(conductor-new-a, +1.5s)" in took, True, f"the time from a held store's first ready copy to its take is said ({took})")
    holds("23.50s (conductor-new-a, from -22.1s), of 5 such spell(s)" in spell and "7s only from when every server" in spell,
          True, f"the longest refused spell on one connection is said, with how many ended ({spell})")
    took, spell = again((-37.1, REFUSED, 2))
    holds("took its Lease +4s, and no copy of it was read saying it was ready since the first look" in took
          and "no such spell ended in the lines read" in spell, True,
          f"and where no copy said it was ready, or no refused spell ended, that is said ({took}; {spell})")
    longest = rolls.longest_refused({"standby": {"bor-old-1": [word(1, REFUSED, 1), word(9, FIRST, 2)], "conductor-new-a": [
        word(1, REFUSED, 1), word(3, READY, 1), word(20, FIRST, 2)]}, "pods": {
            "bor-old-1": {"component": "bor", "images": [THEIRS]}, "conductor-new-a": {"component": "conductor", "images": [OURS]}}},
        ("bor", "conductor"), OURS)
    holds(longest == (None, 0), True, f"a published copy's spell, and one that ended ready on its connection, are not counted ({longest})")
    code = (pathlib.Path(__file__).resolve().parent / "rolls.py").read_text()
    holds("RefusedSince" in code.split("MOVES_WITHIN = 6 + 1")[0][-1400:] and "RefusedSince" in (
        pathlib.Path(__file__).resolve().parents[2] / "crates/member/src/member/refused.rs").read_text(), True,
        "MOVES_WITHIN's comment says where a refused spell's own time comes from in the product, and what the bound is counted from")


def self_test(holds):
    the_words_a_standby_says_are_the_list(holds)
    the_ha_upgrade_runs_rolls_are_each_steered_watched_and_judged(holds)
    a_watched_roll_fails_each_planted_fault(holds)
    a_watched_roll_holds_each_new_word_to_its_rule(holds)
    a_rollback_across_the_grammar_allows_the_kept_writers_one_step_down_and_no_other_restart(holds)
    an_upgrade_holds_each_standby_ready_beside_a_published_holder(holds)
    a_roll_keeps_which_pod_went_first_and_what_each_said_last(holds)
    a_roll_holds_its_jobs_to_succeeding_on_a_line_of_their_own(holds)
    a_roll_keeps_its_restarted_containers_logs_and_says_the_database_pods_replaced(holds)
    the_published_releases_restarts_are_allowed_by_name_and_no_others(holds)
    the_published_lakes_end_on_its_streams_broker_is_allowed_by_name(holds)
    the_second_upgrades_first_look_allows_nobody_for_the_stores_named(holds)
    the_second_upgrade_allows_a_moved_stores_published_copy_its_crash_loop_and_no_other(holds)
    a_standing_copys_wait_starts_at_its_last_stretch_not_ready_before_the_first_look(holds)
    a_look_at_a_held_stores_lease_that_was_not_answered_is_no_answer(holds)
    a_held_stores_copy_that_turns_not_ready_beside_nobody_is_held_to_its_words(holds)
    a_held_stores_time_from_first_ready_to_its_take_and_the_longest_refused_spell_are_printed(holds)
