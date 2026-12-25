"""The cases of a watched roll judged by the times the system recorded, not
by when the watch looked (the decisions log, 2026-12-25, "Part 3a's harness
after its second look"; the review of the harness, second look). Looks are
10 s apart as well as 1 s, and a Lease's holder is named whole: its pod,
`_`, its process's start. Run by `rollout.py --self-test`, beside
rolls_self_test.py, which is at its size."""

import json
import time
from types import SimpleNamespace

import rolls
from rolls_self_test import FULL, OURS, THEIRS, pod, word


def turned(name, image=OURS, ready=True, since=None, **how):
    """A pod whose Ready condition says it last turned `since` seconds into
    the roll (its first look at 100 on the watch's clock): none, where the
    condition gives no time."""
    made = pod(name, image, ready=ready, **how)
    if since is not None:
        made["status"]["conditions"][0]["lastTransitionTime"] = time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime(100 + since))
    return made


def watched(looks, said=None):
    """The roll a Watch keeps of `looks`, each `(at, pods, {component:
    holder})` at its own time, the holder whole or `(holder, transitions)`;
    `said` is each pod's lines, `(at, line)`, read once said."""
    now = {}

    def kubectl(args, **_):
        at, pods, holders = now["look"]
        if "pods" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": pods}))
        if "leases" in args:
            held = {c: h if isinstance(h, tuple) else (h, None) for c, h in holders.items()}
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{component}"},
                 "spec": {"holderIdentity": who, **({} if rises is None else {"leaseTransitions": rises})}}
                for component, (who, rises) in held.items()]}))
        lines = [line for when, line in (said or {}).get(args[4], []) if when <= at]
        return SimpleNamespace(returncode=0 if lines else 1, stdout="\n".join(lines))
    watch = rolls.Watch("ns", "fo", run=kubectl, clock=lambda: 100.0 + now["look"][0])
    for look in looks:
        now["look"] = look
        watch.look()
    return watch.stop()


def servers(*each):
    """The broker's servers, `(image, since)` each; None for one gone."""
    return [turned(f"broker-{n}", one[0], since=one[1], component="broker") for n, one in enumerate(each) if one]


def a_pod_is_ready_from_its_ready_conditions_time(holds):
    """Point 3, the review's finding 2: "ready" said and its pod not is
    timed to the pod's own Ready transition, not to the look that saw it."""
    rolled = servers((OURS, -50), (OURS, -40), (OURS, -30))
    ready = [(1, word(1, "ready, it could take the lease"))]

    def judged(times, since):
        looks = [(at, [pod("instrument-old-w", THEIRS),
                       turned("instrument-new-1", ready=since is not False and at >= (since or times[-1]),
                              since=since or None), *rolled],
                  {"instrument": "instrument-old-w_1766600000"}) for at in times]
        return rolls.slow_to_be_ready(watched(looks, {"instrument-new-1": ready}), ["instrument"], OURS, FULL)
    slow, waited = judged([0, 10, 23.5], 6)
    holds(not slow and any("first ready +6s" in line and "\"ready, it could take the lease\" 5.0s" in line
                           for line in waited), True,
          f"ready said +1s, its pod Ready +6s by its condition, the next look +23.5s: 5 s, inside the bound "
          f"({slow or waited})")
    slow, _ = judged(range(9), 6)
    holds(slow, False, f"the same with looks a second apart ({slow})")
    slow, _ = judged([0, 10, 20, 25], 24)
    holds(any("its log said ready 23.0s before, and its pod was not, past 22s" in line for line in slow), True,
          f"planted: its pod Ready +24s by its condition, 23 s after it said so, fails ({slow})")
    slow, _ = judged(range(27), 24)
    holds(any("its log said ready 23.0s before" in line for line in slow), True,
          f"planted: the same with looks a second apart ({slow})")
    slow, _ = judged([0, 10, 23.5], None)
    holds(any("its log said ready 22.5s before" in line for line in slow), True,
          f"planted: a condition that gives no time is timed by the look that saw it ready, as before ({slow})")
    slow, _ = judged([0, 10, 20, 30], False)
    holds(any("still not ready at the roll's end" in line for line in slow), True,
          f"planted: never ready by the roll's end fails ({slow})")


def the_broker_rolled_at_its_servers_latest_ready_transition(holds):
    """Point 4, the review's finding 5: rolled back once as many rolled
    servers are there as at the first look, at the latest of their Ready
    transitions."""
    first = (0, servers((OURS, -50), (OURS, -40), (OURS, -30)), {})

    def rolled(*looks, **how):
        return rolls.brokers_rolled_at(watched([first, *looks]), OURS, **how)
    two = (10, servers(None, (THEIRS, 5), (THEIRS, 8)), {})
    three = (20, servers((THEIRS, 14), (THEIRS, 5), (THEIRS, 8)), {})
    holds(rolled(two) is None, True, "planted: a server gone and two rolled back and ready is no broker rolled back "
          f"({rolled(two)})")
    holds(rolled(two, three) == 114, True, "the broker rolled back at the latest Ready transition of its servers, "
          f"+14s, not at the look that saw it, +20s ({rolled(two, three)})")
    holds(rolled(two, three, seen=True) == 120, True, "and the look that first saw it is kept beside it")
    late = (20, servers((THEIRS, None), (THEIRS, 5), (THEIRS, 8)), {})
    holds(rolls.brokers_rolled(watched([first, two, late]), OURS) == (120, 120, ["broker-0"]), True,
          "a server whose condition gives no time is taken at the look that saw it ready, and named")
    holds(rolled((1, servers((THEIRS, 1), (THEIRS, 1), (OURS, -30)), {}),
                 (2, servers((THEIRS, 1), (THEIRS, 1), (THEIRS, 2)), {})) == 102, True,
          "the same with looks a second apart")
    holds(rolled((10, servers((THEIRS, 14), (THEIRS, 5), (THEIRS, 8)), {})) == 110, True,
          "a transition its condition dates after the look that saw it is taken at that look")

    # Its readers. A take is made between two looks: after the roll for
    # certain only where the look before it was past the roll's second.
    def taken(*looks):
        held = {"bor": "bor-old-1_1766600000"}
        copies = [pod("bor-new-s"), pod("bor-old-1", THEIRS)]
        roll = watched([(0, first[1] + copies, held)]
                       + [(at, pods + copies, {"bor": who}) for at, pods, who in looks])
        return rolls.taken_once_the_broker_rolled(roll, ["bor"], OURS, FULL)[0]
    back = servers((THEIRS, 14), (THEIRS, 5), (THEIRS, 8))
    took = "bor-new-s_1766600020"
    holds(taken((10, two[1], ""), (20, back, took)), False,
          "a take seen at the look that saw the broker rolled back, the look before it ahead of the roll's second, "
          "is not shown to be after it")
    holds(taken((10, two[1], ""), (14.5, two[1], ""), (20, back, took)), False,
          "nor one whose look before fell inside the roll's second")
    why = taken((10, two[1], ""), (15.5, two[1], ""), (20, back, took))
    holds(any("took the bor's Lease +20s, after every server of the broker was rolled back (+14s)" in line
              for line in why), True,
          f"planted: a take made after a look past the roll's second fails, though seen at the look that saw the "
          f"servers ready ({why})")
    why = taken((10, two[1], ""), (20, back, ""), (30, back, took))
    holds(bool(why), True, f"planted: a take seen at the look after fails ({why})")
    # A refusal's bound begins at the roll: never later than the look that
    # saw it, and no sooner than the end of its Ready second.
    refused = [(0.5, word(0.5, "not ready, the broker refused its ask on this connection", level=" WARN")),
               (22.2, word(22.2, "ready, it could take the lease", 2))]

    def waited(*times, since=14):
        looks = [(at, [pod("instrument-old-w", THEIRS), turned("instrument-new-1", ready=at >= 23, since=23),
                       *servers((OURS, 1), (OURS, 1), (OURS, since) if at >= since else (THEIRS, -30))],
                  {"instrument": "instrument-old-w_1766600000"}) for at in times]
        return rolls.slow_to_be_ready(watched(looks, {"instrument-new-1": refused}), ["instrument"], OURS, FULL)[0]
    holds(any("refused 7.2s after every server of the broker was rolled, past 7s" in line
              for line in waited(0, 10, 20, 30)), True,
          f"planted: refused 7.2 s past the end of the broker's Ready second fails, though the look that saw the "
          f"roll came 2.2 s before the refusal ended ({waited(0, 10, 20, 30)})")
    holds(waited(0, 10, 20, 30, since=15), False,
          f"refused 6.2 s past the end of the broker's Ready second passes ({waited(0, 10, 20, 30, since=15)})")


def self_test(holds):
    a_pod_is_ready_from_its_ready_conditions_time(holds)
    the_broker_rolled_at_its_servers_latest_ready_transition(holds)
