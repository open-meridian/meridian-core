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
from rolls_self_test import FULL, OURS, THEIRS, pod, stamped, word


def turned(name, image=OURS, ready=True, since=None, **how):
    """A pod whose Ready condition says it last turned `since` seconds into
    the roll (its first look at 100 on the watch's clock): none, where the
    condition gives no time."""
    made = pod(name, image, ready=ready, **how)
    if since is not None:
        made["status"]["conditions"][0]["lastTransitionTime"] = time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime(100 + since))
    return made


def watched(looks, said=None, before=None, lasts=6):
    """The roll a Watch keeps of `looks`, each `(at, pods, {component:
    holder})` at its own time, the holder whole, `(holder, transitions)`
    or `(holder, transitions, renewed)`, its Lease of `lasts` s (none: it
    gives no duration) last renewed then, or those and when it was taken;
    `said` is each pod's lines, `(at, line)`, read once said, and `before`
    what each pod's container said before it last ended."""
    now = {}

    def kubectl(args, **_):
        at, pods, holders = now["look"]
        if "pods" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": pods}))
        if "leases" in args:
            held = {c: (*(h if isinstance(h, tuple) else (h,)), None, None, None)[:4] for c, h in holders.items()}
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{component}"},
                 "spec": {"holderIdentity": who, **({} if rises is None else {"leaseTransitions": rises}),
                          **({} if lasts is None else {"leaseDurationSeconds": lasts}),
                          **{name: time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(100 + when)) + f".{int(when % 1 * 1e6):06}Z"
                             for name, when in (("renewTime", renewed), ("acquireTime", taken)) if when is not None}}}
                for component, (who, rises, renewed, taken) in held.items()]}))
        if "--previous" in args:
            return SimpleNamespace(returncode=0, stdout="\n".join((before or {}).get(args[4], [])))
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


def a_take_of_the_lease_is_timed_by_the_leases_own_time(holds):
    """A standby's time not ready ends where a member of its release takes
    the Lease, at the Lease's own `acquireTime`, not at the look that saw
    it. The ha upgrade run of 2026-12-29 at 0c0e0f3f: the launcher's second
    copy stood by at +31 s and was ready within 10 s, the published writer
    deleted for it; it took the Lease and was a writer not yet serving, all
    between the looks of +34 s and +61 s, and the check counted to +61 s."""
    log = {"launcher-new-1": [(31.5, stamped(31.5, " INFO meridian_member::member: a standby: following the writer until "
                                                  "its lease lapses component=\"launcher\""))]}

    def judged(taken, looks=(0, 29, 34, 61, 75, 82), seen=61):
        old, new = "launcher-old-w_1766600000", "launcher-new-1_1766600129"
        return rolls.slow_to_be_ready(watched([
            (at, [pod("launcher-old-w", THEIRS)] * (at < seen)
             + [turned("launcher-new-1", ready=at >= 76, since=76 if at >= 76 else None)] * (at >= 29),
             {"launcher": (new, 1, at, taken) if at >= seen else (old, 0, at, -500)}) for at in looks], log),
            ["launcher"], OURS, FULL, asking=())
    slow, waited = judged(40.25)
    holds(not slow and any("took the Lease +40s" in line and "\"standing by, which is its being ready\" 8.8s" in line
                           for line in waited), True,
          f"stood by +31.5s, the Lease taken +40.25s by its own time, the next look +61s: 8.8 s ({slow or waited})")
    for taken, what in ((None, "gives no time"), (62, "gives a time after the look that saw it"),
                        (33, "gives a time before the look that saw another hold it")):
        slow, _ = judged(taken)
        holds(any("its log said ready 29.5s before, and its pod was not, past 22s" in line for line in slow), True,
              f"planted: a Lease that {what} is timed by the look that saw it taken, as before ({slow})")
    slow, _ = judged(60.5)
    holds(any("its log said ready 29.0s before, and its pod was not, past 22s" in line for line in slow), True,
          f"planted: the Lease taken 29 s after it stood by, its pod not ready, fails by the Lease's own time ({slow})")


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
    holds(rolls.brokers_rolled(watched([first, two, three]), OURS)[1] == 120, True,
          "and the look that first saw it is kept beside it")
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


def a_rise_past_the_roll_in_a_store_not_held_to_nobody_is_printed(holds):
    """The review's third read, finding 4, registered: a rise of a Lease's
    count between two looks both past the broker's roll, in a store not
    held to nobody, is printed with who a look saw hold it; not judged."""
    first = (0, servers((OURS, -50), (OURS, -40), (OURS, -30)), {})
    two, back = (10, servers(None, (THEIRS, 5), (THEIRS, 8)), {}), servers((THEIRS, 14), (THEIRS, 5), (THEIRS, 8))
    old = "bor-old-1_1766600000"
    roll = watched([(0, first[1], {"bor": (old, 4)}), (10, two[1], {"bor": (old, 4)}), (20, back, {"bor": (old, 4)}),
                    (36, back, {"bor": ("bor-old-2_1766600030", 6)})])
    said = rolls.rises_once_the_broker_rolled(roll, ["bor"], OURS, FULL)
    holds(len(said) == 1 and "the bor's Lease: its count of takes rose by 2 between +20s and +36s" in said[0]
          and "seen holding it then: bor-old-2" in said[0], True,
          f"a rise of a Lease's count by 2 between two looks 16 s apart past the roll, one holder seen, is printed ({said})")
    roll = watched([(0, first[1], {"bor": (old, 4)}), (10, two[1], {"bor": (old, 5)}), (20, back, {"bor": (old, 6)})])
    holds(rolls.rises_once_the_broker_rolled(roll, ["bor"], OURS, FULL), False,
          "and none ahead of the roll, or seen at the look that saw it")


def a_held_stores_takes_are_judged_by_their_records_times(holds):
    """Points 1 and 2, the review's finding 1 on PR CI 259's clock: a take
    of a store held to nobody is judged by its takeover record's `at_ns`
    and the Lease's own count, and a step-down by the take's record or the
    writer's own words, where no look saw the holder."""
    import moved
    from rolls_self_test import STEPPED
    a, b, old = "conductor-new-a", "conductor-new-b", "conductor-old-x"
    apart, each = [0, 27, 37, 47, 56, 66, 76], range(78)
    timeline, free = f"{a}|{moved.ON_A_NEW_TIMELINE}|101000000000", moved.TAKEN_FREE

    def record(member, at, why=free[0]):
        return f"{member}|{why}|{round((100 + at) * 1e9)}"

    def judged(times, holder, downs, raised, rises=None, before=None):
        """`holder(at)` is the Lease's holder, whole, and `downs` when each
        copy's container ended with 75; the broker's last server is Ready
        +58 s by its condition."""
        rises = rises or (lambda at: len({holder(t / 2) for t in range(int(at * 2) + 1)} - {""}) - 1)
        looks = [(at, [*(pod(name, ready=not [d for d in when if d <= at], restarts=len([d for d in when if d <= at]),
                             ended=75 if [d for d in when if d <= at] else None) for name, when in downs.items()),
                       pod(old, THEIRS, ready=False),
                       *servers(*((THEIRS, since) if at >= since else (OURS, -50) for since in (30, 45, 58)))],
                  {"conductor": (holder(at), rises(at))}) for at in times]
        roll = watched(looks, before={name: STEPPED for name in downs} if before is None else before)
        last = roll["last"]["holders"][f"{FULL}-conductor"]
        return (moved.lease_free("conductor", a, last, raised, roll, OURS, FULL)
                + rolls.restarts_as_ruled(roll, ["conductor"], OURS, FULL, across=True)[0]), roll

    # a. The writer steps down +39 s; the other copy takes +39.5 s, on a
    # server that closes +40 s, and steps down +47 s: no look 10 s apart
    # sees it hold the Lease.
    def other(at):
        return f"{a}_1766600000" if at < 39 else f"{b}_1766600001" if 39.5 <= at < 47 else ""
    both, took = {a: [39], b: [47]}, {119: timeline, 120: record(b, 39.5)}
    for times, said in ((apart, "looks 10 s apart"), (each, "looks a second apart")):
        why, roll = judged(times, other, both, took)
        holds(why, False, f"the other copy's take between two looks, before the broker rolled, and its step-down, "
              f"{said} ({why})")
        holds(any("rose by 1 in the rollback, 1 of them recorded" in line for line in roll["notes"]), True,
              f"and the Lease's count of takes is said beside its records, {said} ({roll.get('notes')})")
        why, _ = judged(times, other, both, {119: timeline, 120: record(b, 70.2)})
        holds(any("epoch 120" in line and "+70.2s by its record, after every server" in line
                  and "by more than twice its Lease's own 6s" in line for line in why), True,
              f"planted: the take's record timed more than twice its Lease's duration after the last server's Ready "
              f"time fails, {said} ({why})")
        why, _ = judged(times, other, both, {119: timeline, 120: record(old, 39.5)})
        holds(any("epoch 120" in line and "a published member never takes" in line for line in why), True,
              f"planted: a published member's take fails, {said} ({why})")
        why, roll = judged(times, other, both, {**took, 121: record(b, 41)})
        holds(why or not any("rose by 1" in line and "a second raise by one member, not judged" in line
                             for line in roll["notes"]), False,
              f"a second raise by the taker with one rise of the Lease's count passes, and is said, {said} "
              f"({why}; {roll.get('notes')})")
        why, _ = judged(times, lambda at: other(at) if at < 39 else "", both, {119: timeline})
        holds(any(f"{b}/conductor restarted" in line and "did not see it hold its store's Lease" in line
                  for line in why), True, f"planted: a step-down of a pod that never held the Lease fails, {said} ({why})")
        why, _ = judged(times, lambda at: other(at) if at < 39 else "", both, {119: timeline}, rises=lambda at: at >= 70)
        holds(any("count of takes rose by 1" in line and "after every server" in line for line in why), True,
              f"planted: the Lease's count rising after the broker rolled, no holder seen, fails, {said} ({why})")
        why, _ = judged(times, other, both, {119: timeline, 120: record(b, 39.5, "the writer's lease lapsed")})
        holds(any("epoch 120" in line and "lapsed" in line for line in why), True,
              f"planted: a take recorded as a lapse fails, by its cause, {said} ({why})")
    why, _ = judged(apart, other, both, {119: timeline}, before={a: STEPPED, b: [*STEPPED, f"INFO {rolls.GIVEN_UP}"]})
    holds(why, False, f"a take given up before its raise, its taker saying it gave the Lease up as it stepped down: "
          f"no record, and no fault before the broker rolled ({why})")

    # b. The writer steps down +36 s and its pod's new process takes the
    # Lease back +36.4 s, is refused again and steps down +44 s.
    def again(at):
        return f"{a}_1766600000" if at < 36 else f"{a}_1766600036" if 36.4 <= at < 44 else ""
    twice = {a: [36, 44], b: []}
    for times, said in ((apart, "looks 10 s apart"), (each, "looks a second apart")):
        why, _ = judged(times, again, twice, {119: timeline, 120: record(a, 36.4, free[1])})
        holds(why, False, f"the writer's pod taking its own Lease back as a new process, a new holder, {said} ({why})")
        why, _ = judged(times, lambda at: again(at) if at < 60 else f"{a}_1766600060" if at < 65 else "",
                        {a: [36, 44, 65], b: []}, {119: timeline, 120: record(a, 36.4, free[1])})
        holds(any("after every server of the broker was rolled back" in line
                  or "did not see it hold its store's Lease since its step-down before" in line for line in why), True,
              f"planted: the same pod's new process taking it after the broker rolled fails, by the take where two "
              f"looks past the roll show it, else by its step-down, which no look or record of since shows, {said} ({why})")


def a_held_stores_takes_rest_on_the_products_promises(holds):
    """The decisions log, 2026-12-25, "Part 3a's harness, a store held to
    nobody": a take's record may be later than the roll by twice its
    Lease's own duration, a member stamping it after its take; members in
    turn in the records' order are no more than the Lease's count rose by;
    a second raise by one member and each record's lateness are said, not
    judged. Looks 10 s and 16 s apart, the broker's last server Ready +58 s."""
    import moved
    from rolls_self_test import STEPPED
    a, b, old, lease = "conductor-new-a", "conductor-new-b", "conductor-old-x", f"{FULL}-conductor"
    timeline, free = f"{a}|{moved.ON_A_NEW_TIMELINE}|101000000000", moved.TAKEN_FREE

    def record(member, at, why=free[0]):
        return f"{member}|{why}|{round((100 + at) * 1e9)}"

    def judged(times, raised, rises=lambda at: int(at >= 54), lasts=6):
        """The writer steps down +39 s; the other copy takes +54 s, 4 s
        before the roll, and steps down +61.5 s."""
        def holder(at):
            return f"{a}_1766600000" if at < 39 else f"{b}_1766600001" if 54 <= at < 61.5 else ""
        looks = [(at, [*(pod(name, ready=at < down, restarts=int(at >= down), ended=75 if at >= down else None)
                         for name, down in ((a, 39), (b, 61.5))), pod(old, THEIRS, ready=False),
                       *servers(*((THEIRS, since) if at >= since else (OURS, -50) for since in (30, 45, 58)))],
                  {"conductor": (holder(at), rises(at))}) for at in times]
        roll = watched(looks, before={a: STEPPED, b: STEPPED}, lasts=lasts)
        return (moved.lease_free("conductor", a, roll["last"]["holders"][lease], raised, roll, OURS, FULL)
                + rolls.restarts_as_ruled(roll, ["conductor"], OURS, FULL, across=True)[0]), roll.get("notes", [])

    for times, said in (([0, 27, 37, 47, 56, 66, 76, 86], "looks 10 s apart"), ([0, 21, 37, 53, 69, 85], "looks 16 s apart")):
        why, notes = judged(times, {119: timeline, 120: record(b, 60)})
        holds(why, False, f"a take 4 s before the roll, its record 2 s after it, {said} ({why})")
        holds(any("epoch 120" in line and "recorded +2.0s against" in line and "10.0s inside the bound" in line
                  for line in notes), True, f"and its lateness against the bound is said, {said} ({notes})")
        why, _ = judged(times, {119: timeline, 120: record(b, 61.4)})
        holds(why, False, f"the same, recorded 3.4 s after the roll ({why})")
        why, _ = judged(times, {119: timeline, 120: record(b, 70.5)})
        holds(any("epoch 120" in line and "by more than twice its Lease's own 6s" in line for line in why), True,
              f"planted: a record 12.5 s after the roll, past twice the Lease's 6 s, is a fault, {said} ({why})")
        why, _ = judged(times, {119: timeline, 120: record(b, 60)}, lasts=None)
        holds(any("epoch 120" in line and "gave no duration (leaseDurationSeconds)" in line for line in why), True,
              f"planted: a take's record on a Lease that gives no duration is a fault, {said} ({why})")
        why, _ = judged(times, {119: timeline, 120: f"{b}|{free[0]}"})
        holds(any("epoch 120" in line and "its record carries no time" in line for line in why), True,
              f"planted: a take's record that carries no time is a fault, the broker seen rolled, {said} ({why})")
        why, notes = judged(times, {119: timeline, 120: record(b, 60), 121: record(b, 61)})
        holds(why, False, f"two records by one member on one rise of the Lease's count, {said} ({why})")
        holds(any("rose by 1 in the rollback, 1 of them recorded" in line and "1 raise(s) more by a member" in line
                  for line in notes), True, f"and the second raise by one member is said, {said} ({notes})")
        why, _ = judged(times, {119: timeline, 120: record(b, 60), 121: record(a, 60.5, free[1])})
        holds(any("2 member(s) in turn recorded a take" in line and "rose by 1" in line for line in why), True,
              f"planted: two members' records on one rise of the Lease's count are a fault, {said} ({why})")
        why, _ = judged(times, {119: timeline, 120: record(b, 60)}, rises=lambda at: (at >= 54) + (at >= times[-1] - 5))
        holds(any("count of takes rose by 1" in line and "after every server" in line for line in why), True,
              f"planted: a rise of the Lease's count between two looks past the roll is a fault still, {said} ({why})")


def a_step_down_whose_release_failed_leaves_its_lease_to_lapse(holds):
    """Point 6, the review's finding 3: a writer whose release failed as it
    stepped down leaves its Lease naming a process that ended. A raise
    saying the Lease lapsed is allowed only after that step-down, said in
    its own words; and the Lease, unrenewed for its own duration, is
    nobody's. Red still: the named process running; a fresh renew; a lapse
    with no such line."""
    import moved
    from rolls_self_test import STEPPED
    a, b, old, lease = "conductor-new-a", "conductor-new-b", "conductor-old-x", f"{FULL}-conductor"
    apart, each = [0, 27, 37, 47, 56, 66, 76], range(78)
    timeline = f"{a}|{moved.ON_A_NEW_TIMELINE}|101000000000"
    failed = [[*STEPPED, f" WARN meridian_member::member: {line}; it lapses on its own"] for line in moved.NOT_GIVEN_UP]

    def process(name, since):
        return f"{name}_{round((100 + since) * 1e9):x}"

    def record(member, at, why=moved.LAPSED):
        return f"{member}|{why}|{round((100 + at) * 1e9)}"

    def judged(times, holder, renewed, downs, raised, before):
        """`holder(at)` is the process the Lease names and `renewed(at)`
        when it was last renewed; `downs` when each copy's container ended
        with 75, its next beginning that second; the broker's last server
        is Ready +58 s by its condition."""
        def copy(name, when, at):
            made = pod(name, ready=not [d for d in when if d <= at], restarts=len([d for d in when if d <= at]),
                       ended=75 if [d for d in when if d <= at] else None)
            made["status"]["containerStatuses"][0]["state"] = {"running": {"startedAt": time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(100 + max([-60, *(d for d in when if d <= at)])))}}
            return made
        looks = [(at, [*(copy(name, when, at) for name, when in downs.items()), pod(old, THEIRS, ready=False),
                       *servers(*((THEIRS, since) if at >= since else (OURS, -50) for since in (30, 45, 58)))],
                  {"conductor": (holder(at), len({holder(t / 2) for t in range(int(at * 2) + 1)} - {""}) - 1,
                                 renewed(at))}) for at in times]
        roll = watched(looks, before=before)
        return (moved.lease_free("conductor", a, moved.holds(roll["last"], lease), raised, roll, OURS, FULL)
                + rolls.restarts_as_ruled(roll, ["conductor"], OURS, FULL, across=True)[0]), roll

    # a. An old server still lives. The writer steps down +39 s, its Lease
    # last renewed +38.5 s and not given up; the other copy takes it as
    # lapsed +45.6 s, is refused in turn and steps down +53 s.
    first, second = process(a, -59.7), process(b, -58.2)

    def lapsing(at):
        return first if at < 45.6 else second if at < 53 else ""

    def unrenewed(at):
        return min(at, 38.5) if at < 45.6 else at
    both, took = {a: [39], b: [53]}, {119: timeline, 120: record(b, 45.6)}
    for times, said in ((apart, "looks 10 s apart"), (each, "looks a second apart")):
        for words in failed:
            why, roll = judged(times, lapsing, unrenewed, both, took, {a: words, b: STEPPED})
            holds(why, False, f"a take recorded as a lapse, the writer having stepped down saying "
                  f"\"{words[-1].split(': ', 1)[1]}\", {said} ({why})")
            holds(any("epoch 120" in line and "lapsed" in line and a in line for line in roll["notes"]), True,
                  f"and the run says the lapse it allowed, and whose, {said} ({roll.get('notes')})")
        why, _ = judged(times, lapsing, unrenewed, both, took, {a: STEPPED, b: STEPPED})
        holds(any("epoch 120" in line and "did not say" in line for line in why), True,
              f"planted: a lapse with no such line, the writer having stepped down in the usual words, fails, {said} ({why})")
        why, _ = judged(times, lapsing, unrenewed, both, took,
                        {a: [*STEPPED, f" INFO {rolls.GIVEN_UP}"], b: STEPPED})
        holds(any("epoch 120" in line and "did not say" in line for line in why), True,
              f"planted: a lapse after a step-down that said the Lease was given up fails, {said} ({why})")
        why, _ = judged(times, lapsing, unrenewed, {a: [], b: [53]}, took, {b: STEPPED})
        holds(any("epoch 120" in line and "did not step down" in line for line in why), True,
              f"planted: a lapse recorded while the process its Lease named still ran fails, {said} ({why})")
        why, _ = judged(times, lambda at: first if at < 49 else second if at < 57 else "",
                        lambda at: min(at, 45.9) if at < 49 else at, {a: [46], b: [57]},
                        {119: timeline, 120: record(b, 49)}, {a: failed[0], b: STEPPED})
        holds(any("epoch 120" in line and "renewed 3.1s before" in line for line in why), True,
              f"planted: a lapse recorded 3.1 s after the Lease's renewal a look saw, inside its 6 s, fails: a fresh "
              f"renew, {said} ({why})")
        why, _ = judged(times, lambda at: first if at < 60.2 else second if at < 68 else "",
                        lambda at: min(at, 38.5) if at < 60.2 else at, {a: [39], b: [68]},
                        {119: timeline, 120: record(b, 60.2)}, {a: failed[0], b: STEPPED})
        seen = [line for line in why
                if "the watch saw conductor-new-b take its Lease +61s" in line and "after every server" in line]
        holds((bool(seen), bool(why)) == (times is each, times is each), True,
              f"a lapse recorded 2.2 s after the broker's last server rolled, inside twice its Lease's duration: a "
              f"fault where two looks past the roll saw the take between them, given up where one gap spans both, "
              f"{said} ({why})")
        why, _ = judged(times, lapsing, unrenewed, both, {**took, 121: record(b, 47)}, {a: failed[0], b: STEPPED})
        holds(any("epoch 121" in line and "lapsed" in line for line in why), True,
              f"planted: a second lapse on one failed release fails, {said} ({why})")

    # b. Every server has rolled: nobody may take, and the Lease names the
    # ended process for good. The writer steps down +50 s, last renewed +49.5 s.
    def named(at):
        return first

    for times, said in ((apart, "looks 10 s apart"), (each, "looks a second apart")):
        why, roll = judged(times, named, lambda at: min(at, 49.5), {a: [50], b: []}, {119: timeline}, {a: failed[1]})
        holds(why, False, f"a Lease naming a process that ended, unrenewed for its own duration, is nobody's, {said} ({why})")
        holds(any("counted as nobody's" in line and first in line for line in roll["notes"]), True,
              f"and the run says so, {said} ({roll.get('notes')})")
        why, _ = judged(times, named, lambda at: min(at, 49.5), {a: [], b: []}, {119: timeline}, {})
        holds(any(f"{a}, on the upgraded release, still holds its Lease" in line for line in why), True,
              f"planted: the named process still running, its Lease unrenewed, is its holder still, {said} ({why})")
        why, _ = judged(times, named, lambda at: at - 1, {a: [50], b: []}, {119: timeline}, {a: failed[1]})
        holds(any(f"{a}, on the upgraded release, still holds its Lease" in line for line in why), True,
              f"planted: a Lease renewed a second before the last look is held, its named process ended or not: a fresh "
              f"renew, {said} ({why})")
    look = {"at": 176.0, "pods": {}, "named": {lease: first}, "holders": {lease: a}, "renewed": {lease: None},
            "lasts": {lease: 6}}
    holds(moved.holds(look, lease) == a, True, "planted: a Lease that gives no renew time is its holder's")


def a_lapse_is_judged_by_the_look_that_saw_its_lease_pass_to_the_taker(holds):
    """The decisions log, 2026-12-25, "Part 3a's harness, session 6's
    points", 5: a member records its take up to a lease duration after it
    took the Lease, so a look between the two sees the taker hold before
    the record's `at_ns`. A lapse is judged by the look that saw its Lease
    pass to the taker's process, on either side of `at_ns`; by the first
    holder seen at or after it where no look saw the taker hold. Red
    still, the taker seen before `at_ns`: the named process running; a
    fresh renew; a lapse with no such line."""
    import moved
    from rolls_self_test import STEPPED
    a, b, old, lease = "conductor-new-a", "conductor-new-b", "conductor-old-x", f"{FULL}-conductor"
    timeline = f"{a}|{moved.ON_A_NEW_TIMELINE}|101000000000"
    failed = [*STEPPED, f" WARN meridian_member::member: {moved.NOT_GIVEN_UP[0]}; it lapses on its own"]

    def process(name, since):
        return f"{name}_{round((100 + since) * 1e9):x}"

    def judged(times, holder, renewed, downs, record, before, more=None):
        """As the case before this one's: `holder(at)` the process the
        Lease names, `renewed(at)` its last renewal, `downs` when each
        copy's container ended with 75, `record` the lapse's `(member,
        at)`, `more` the records after it; the broker's last server is Ready +58 s."""
        def copy(name, when, at):
            made = pod(name, ready=not [d for d in when if d <= at], restarts=len([d for d in when if d <= at]),
                       ended=75 if [d for d in when if d <= at] else None)
            made["status"]["containerStatuses"][0]["state"] = {"running": {"startedAt": time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(100 + max([-60, *(d for d in when if d <= at)])))}}
            return made
        looks = [(at, [*(copy(name, when, at) for name, when in downs.items()), pod(old, THEIRS, ready=False),
                       *servers(*((THEIRS, since) if at >= since else (OURS, -50) for since in (30, 45, 58)))],
                  {"conductor": (holder(at), len({holder(t / 10) for t in range(int(at * 10) + 1)} - {""}) - 1,
                                 renewed(at))}) for at in times]
        roll = watched(looks, before=before)
        raised = {119: timeline, 120: f"{record[0]}|{moved.LAPSED}|{round((100 + record[1]) * 1e9)}", **(more or {})}
        return (moved.lease_free("conductor", a, moved.holds(roll["last"], lease), raised, roll, OURS, FULL)
                + rolls.restarts_as_ruled(roll, ["conductor"], OURS, FULL, across=True)[0]), roll
    first, second, own = process(a, -59.7), process(b, -58.2), process(a, 39.4)

    def other(at):  # the writer steps down +39 s, renewed last +38.5 s; the other copy takes +45.6 s, down +53 s
        return first if at < 45.6 else second if at < 53 else ""

    def again(at):  # the writer's pod's new process takes its own lapsed Lease +45.6 s; down +53 s, not given up again
        return first if at < 45.6 else own

    def stale(to):
        return lambda at: min(at, 38.5) if at < 45.6 else min(at, to)
    both, alone = {a: [39], b: [53]}, {a: [39, 53], b: []}
    for times, said in (([0, 27, 37, 47, 56, 66, 76], "looks 10 s apart"), (range(78), "looks a second apart")):
        # The record's time is +51 s, a look having seen the taker hold (+47 s, +46 s); or +45.8 s, none having.
        for at, when in ((51.0, "before its record's time"), (45.8, "after its record's time")):
            why, roll = judged(times, other, stale(99), both, (b, at), {a: failed, b: STEPPED})
            holds(why, False, f"a lapse whose taker a look saw hold the Lease {when}, {said} ({why})")
            holds(any("epoch 120" in line and f"allowed: {a} stepped down" in line for line in roll["notes"]), True,
                  f"and the run says whose Lease lapsed, the taker seen {when}, {said} ({roll.get('notes')})")
            why, roll = judged(times, again, stale(52.5), alone, (a, at), {a: failed})
            holds(why, False, f"the same pod's new process taking its own lapsed Lease, seen holding it {when}, {said} "
                  f"({why})")
            holds(any("epoch 120" in line and f"allowed: {a} stepped down" in line for line in roll["notes"]), True,
                  f"and the run says so, {said} ({roll.get('notes')})")
        why, _ = judged(times, other, stale(99), {a: [], b: [53]}, (b, 51.0), {b: STEPPED})
        holds(any("epoch 120" in line and "did not step down" in line for line in why), True,
              f"planted: the named process still running, the taker seen before its record's time, fails, {said} ({why})")
        why, _ = judged(times, other, stale(99), both, (b, 51.0), {a: STEPPED, b: STEPPED})
        holds(any("epoch 120" in line and "did not say" in line for line in why), True,
              f"planted: a lapse with no such line, the taker seen before its record's time, fails, {said} ({why})")
        # The taker steps down +53 s, giving its Lease up; its pod's next process takes it free +54 s and records
        # that: at looks 10 s apart the look that saw the first, +47 s, is the look before the one that saw the next.
        next_one = process(b, 53.3)
        why, roll = judged(times, lambda at: other(at) or (next_one if 54 <= at < 62 else ""), stale(99),
                           {a: [39], b: [53, 62]}, (b, 51.0), {a: failed, b: STEPPED},
                           {121: f"{b}|{moved.TAKEN_FREE[0]}|{round(154.2 * 1e9)}"})
        holds(why, False, f"a lapse whose taker's pod took the Lease again as its next process, begun after the lapse's "
              f"record: judged by the process begun by then, {said} ({why})")
    # The other copy takes the free Lease +21 s, a look seeing it hold, and steps down +36 s, its release failed;
    # its pod's next process takes that Lease lapsed +42 s and gives it up +46 s, no look 10 s apart seeing it
    # hold. The look that saw the first take was judged for its record: the lapse falls to the first change after.
    later = process(b, 36.4)
    for times, said in (([0, 27, 37, 47, 56, 66, 76], "looks 10 s apart"), (range(78), "looks a second apart")):
        why, roll = judged(times, lambda at: first if at < 20 else "" if at < 21 else second if at < 42 else later
                           if at < 46 else "", lambda at: min(at, 35.5) if at < 42 else min(at, 45.5),
                           {a: [20], b: [36, 46]}, (b, 42.2), {a: STEPPED, b: failed},
                           {118: f"{b}|{moved.TAKEN_FREE[0]}|{round(121.2 * 1e9)}"})
        holds(why, False, f"a lapse taken by the next process of a pod whose process before a look saw take the Lease "
              f"free: not judged by that look again, {said} ({why})")
        holds(any("epoch 120" in line and f"allowed: {b} stepped down" in line for line in roll["notes"]), True,
              f"and the run says whose Lease lapsed, its own pod's, {said} ({roll.get('notes')})")
    # A renewal is known as of the look before the one that saw the take, so
    # looks 10 s apart cannot show a renewal inside the Lease's 6 s to a
    # taker seen before its record's time: looks a second apart do.
    why, _ = judged(range(78), lambda at: first if at < 46.5 else second if at < 54 else "",
                    lambda at: min(at, 43.9) if at < 46.5 else at, {a: [44], b: [54]}, (b, 52.0), {a: failed, b: STEPPED})
    holds(any("epoch 120" in line and "renewed 3.1s before" in line for line in why), True,
          f"planted: a Lease renewed +43.9 s, its taker seen holding it +47 s and its record timed +52 s, 8.1 s after "
          f"the renewal: taken inside its 6 s, a fresh renew, by the look that saw the take, looks a second apart ({why})")
    # The taker never seen: it took, recorded and was gone again between two looks.
    for times, took, gone, said in (([0, 27, 37, 47, 56, 66, 76], 47.5, 55, "looks 10 s apart"),
                                    (range(78), 47.2, 47.9, "looks a second apart")):
        def unseen(at, took=took, gone=gone):
            return first if at < took else second if at < gone else ""
        for words, wanted in ((failed, False), (STEPPED, True)):
            why, _ = judged(times, unseen, lambda at: min(at, 38.5), {a: [39], b: [gone]}, (b, took + 0.2),
                            {a: words, b: STEPPED})
            holds(any("epoch 120" in line and "did not say" in line for line in why) if wanted else why, wanted,
                  ("planted: the same with no such line fails" if wanted else "a lapse whose taker no look saw hold the "
                   "Lease, judged by the look that saw it leave the process that ended") + f", {said} ({why})")


def a_lease_gives_its_count_and_two_step_downs_in_one_gap_give_the_gap(holds):
    """The decisions log, 2026-12-25, "Part 3a's harness, session 5's second
    half", 4 and 1: a held store's Lease that gives no `leaseTransitions`
    is a fault, the product always writing it; and two step-downs of one
    pod between two looks stay a fault, its words giving the gap between
    the looks, so a gap past the 22 s a pod is given is seen for what it is."""
    import moved
    from rolls_self_test import STEPPED
    a, lease = "conductor-new-a", f"{FULL}-conductor"
    timeline = f"{a}|{moved.ON_A_NEW_TIMELINE}|101000000000"

    def judged(times, count, downs):
        looks = [(at, [pod(a, ready=not [d for d in downs if d <= at], restarts=len([d for d in downs if d <= at]),
                           ended=75 if [d for d in downs if d <= at] else None),
                       *servers(*((THEIRS, since) if at >= since else (OURS, -50) for since in (30, 45, 58)))],
                  {"conductor": (f"{a}_1766600000" if at < 39 else "", count)}) for at in times]
        roll = watched(looks, before={a: STEPPED})
        return (moved.lease_free("conductor", a, roll["last"]["holders"][lease], {119: timeline}, roll, OURS, FULL),
                rolls.restarts_as_ruled(roll, ["conductor"], OURS, FULL, across=True)[0])
    for times, said in (([0, 27, 37, 47, 56, 66], "looks 10 s apart"), (range(67), "looks a second apart")):
        free, _ = judged(times, 4, [39])
        holds(free, False, f"a Lease that gives its count of takes, none taken, {said} ({free})")
        free, _ = judged(times, None, [39])
        holds(any("gave no count of its takes (leaseTransitions)" in line for line in free), True,
              f"planted: a held store's Lease that gives no count of its takes is a fault, {said} ({free})")
    _, restarts = judged([0, 27, 37, 61, 66], 4, [39, 55])
    holds(any("restarted 2 time(s)" in line and "one exit with 75 wanted, 2 seen between two looks 24.0s apart" in line
              for line in restarts), True,
          f"planted: two step-downs of one pod between two looks stay a fault, its words giving the looks' gap, 24 s "
          f"({restarts})")
    _, restarts = judged([0, 27, 37, 47, 56, 66], 4, [39, 46])
    holds(any("one exit with 75 wanted, 2 seen between two looks 10.0s apart" in line for line in restarts), True,
          f"planted: the same in a gap of 10 s ({restarts})")


def a_held_stores_records_are_read_once_more_after_the_first_look(holds):
    """Point 5: a take between the read before the second upgrade and its
    first look, given up before that look, is in neither: the records are
    read once more after the look, before the release is applied."""
    import moved
    from rolls_self_test import Checks
    timeline = f"conductor-new-a|{moved.ON_A_NEW_TIMELINE}|101000000000"
    late = f"conductor-new-b|{moved.TAKEN_FREE[0]}|190000000000"
    leases, read = {"conductor": ("conductor-new-a", 107)}, {"conductor": {119: timeline}}

    def begun(*reads, named=None, began="1970-01-01T00:01:35Z"):
        """The second upgrade begun, each read of the records answering the
        next of `reads`; its Lease as `named`, nobody's where not given."""
        s, order, left = Checks(), [], list(reads)
        look = (0, [pod("conductor-new-a", ready=False), *servers((THEIRS, -9))], {"conductor": ("", 4)})
        look[1][0]["status"]["containerStatuses"][0]["state"] = {"running": {"startedAt": began}}

        def records(component, above, upto):
            order.append("read")
            return left.pop(0)

        def kubectl(args, **_):
            order.append("look" if "leases" in args else "annotate" if "annotate" in args else "")
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": look[1] if "pods" in args else [
                {"metadata": {"name": f"{FULL}-conductor"},
                 "spec": {"holderIdentity": "", "leaseTransitions": 4, **(named or {})}}]}))
        watch = rolls.Rolls("ns", "fo", FULL, OURS, ["conductor"], ["conductor"], run=kubectl, say=lambda _: None,
                            threaded=False, clock=lambda: 100.0, wait=lambda _: None)
        watch.begin(s, "the second upgrade", nobody=moved.none_raised_since(s, ["conductor"], leases, read, records),
                    again=lambda: moved.none_raised_since(s, ["conductor"], leases, read, records,
                                                          "after the second upgrade's first look"))
        return s, [one for one in order if one]
    s, order = begun({119: timeline}, {119: timeline})
    holds(not s.failed() and order[:3] == ["read", "look", "read"], True,
          f"the records are read before the first look and once more after it, the same both times ({order}, {s.failed()})")
    s, order = begun({119: timeline}, {119: timeline, 120: late})
    holds(len(s.failed()) == 1 and "after the second upgrade's first look" in s.failed()[0]
          and "epoch 120 raised by conductor-new-b" in s.failed()[0], True,
          f"planted: a take recorded between the read before and the first look, given up before the look, fails at "
          f"the read after it ({s.failed()})")
    ended = {"holderIdentity": f"conductor-new-a_{round(40e9):x}", "renewTime": "1970-01-01T00:01:33.500000Z",
             "leaseDurationSeconds": 6}
    s, _ = begun({119: timeline}, {119: timeline}, named=ended)
    holds(not s.failed() and any("counted as nobody's" in line for line in s.noted), True,
          f"a held store's Lease naming a process that ended, unrenewed for its own duration, is nobody's at the second "
          f"upgrade's first look, and the run says so ({s.failed()}, {s.noted})")
    s, _ = begun({119: timeline}, {119: timeline}, named={**ended, "renewTime": "1970-01-01T00:01:38.500000Z"})
    holds(any("held all the same: conductor by conductor-new-a" in line for line in s.failed()), True,
          f"planted: the same Lease renewed 1.5 s before that look is held: a fresh renew ({s.failed()})")
    s, _ = begun({119: timeline}, {119: timeline}, named=ended, began="1970-01-01T00:00:40Z")
    holds(any("held all the same: conductor by conductor-new-a" in line for line in s.failed()), True,
          f"planted: the same Lease, its pod's container begun in the second the process named itself, is held: the named "
          f"process still running ({s.failed()})")
    run = (__import__("pathlib").Path(__file__).resolve().parents[1] / "failover/run.py").read_text()
    begins = [line for line in run.splitlines() if 'ROLLS.begin(s, "the second upgrade"' in line]
    holds(len(begins) == 1 and "again=lambda: rollout.ruled_moved.none_raised_since(s, free, leases, recorded, "
          "took_over_records, \"after the second upgrade's first look\")" in begins[0], True,
          "the ha upgrade run's second upgrade begins with the read after its first look")


def moves_withins_comment_gives_the_longest_spell_seen(holds):
    """MOVES_WITHIN stays 7; its comment names the longest refused spell a
    kept run showed, 8.41 s, the book's in PR CI's first run of PR 259."""
    code = (__import__("pathlib").Path(rolls.__file__)).read_text().split("MOVES_WITHIN = 6 + 1")[0][-1400:]
    holds(rolls.MOVES_WITHIN == 7 and "8.41 s" in code and "7.41" not in code, True,
          "MOVES_WITHIN is 7, and its comment gives the longest refused spell seen as 8.41 s")


def a_read_that_gives_nothing_replaces_no_words_kept_of_a_restart_count(holds):
    """PR CI 51838813698, the ha upgrade's second upgrade: 79f68, the
    conductor's published copy, stood at the first look with 3 restarts, its
    container ended at 20:25:52 on the schema, and the watch read those
    words at count 3 from that look on. The kubelet started its next
    container at 20:26:34.2 and found it ended at 20:26:38.8. The look of
    +31 s (about 20:26:33) listed the pod at count 3 and read it later in
    that look; the look of +37 s saw count 4, exit 1, and the kubelet no
    longer had the ended container's words (062ce729). The newest read at
    count 3 replaced the words kept there, and the correct run was red.
    That this read gave nothing, the next container's before it said a word,
    is inferred: the run printed none of what the watch kept. No read
    replaces a line kept since (ended_ahead.py): the ended container's words
    are those within its own times, 20:25:52 here, and a line read within
    them that says something else last is still a fault that gives it."""
    who = "conductor-old-79f68"
    schema = ("2026-12-25T20:25:52.456363Z ERROR meridian_conductor: the configuration store's database is at schema "
              f"version 49, which is {rolls.SCHEMA_AHEAD} (47). Run the release that migrated it, or restore a database at 47.")
    gone = rolls.UNRETRIEVABLE + " for containerd://062ce729ad5202e93fcf80100fca7e3ea4376de4f43f1f9ef8e603f3b6bfd740"

    def judged(later, sooner=(schema,)):
        """The run's looks, by their seconds; `later` what the read of +31 s
        gave, `sooner` what each read before it gave."""
        now = {"at": 0}

        def kubectl(args, **_):
            if "pods" in args:
                return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                    pod(who, THEIRS, ready=False, restarts=4 if now["at"] >= 37 else 3, ended=1,
                        ran=("2026-12-25T20:25:52Z", "2026-12-25T20:25:52Z"))]}))
            if "leases" in args:
                return SimpleNamespace(returncode=0, stdout=json.dumps({"items": []}))
            said = [gone] if "--previous" in args else later if now["at"] == 31 else sooner
            return SimpleNamespace(returncode=0, stdout="\n".join(said))
        watch = rolls.Watch("ns", "fo", run=kubectl, clock=lambda: 100.0 + now["at"])
        for at in (0, 6, 12, 17, 25, 28, 31, 37):
            now["at"] = at
            watch.look()
        return rolls.restarts_as_ruled(watch.stop(), ("conductor",), OURS, FULL, ahead=["conductor"])
    faults, allowed = judged(later=())
    holds(faults == [] and len(allowed) == 1 and "0 by its last words, 1 by words the watch read" in allowed[0], True,
          f"the run's restart, the words kept at count 3 read again as nothing before it was seen: allowed ({faults} {allowed})")
    faults, allowed = judged(later=("2026-12-25T20:25:52.9Z WARN meridian_conductor: the database did not answer",))
    holds(len(faults) == 1 and allowed == [] and "the latest the watch read of this container within its times, "
          "2026-12-25T20:25:52Z to 1 s past the end of 2026-12-25T20:25:52Z, is \"2026-12-25T20:25:52.9Z WARN meridian_conductor: "
          "the database did not answer\"" in faults[0], True,
          f"planted: a later read's line within the ended container's times saying something else is a fault that gives "
          f"it ({faults} {allowed})")
    faults, allowed = judged(later=(), sooner=())
    holds(len(faults) == 1 and allowed == [] and "the watch read no line of this container within its times, "
          "2026-12-25T20:25:52Z to 1 s past the end of 2026-12-25T20:25:52Z" in faults[0], True,
          f"planted: no read giving a word is a fault that says so ({faults} {allowed})")


def an_ended_containers_words_are_its_own_by_the_kubelets_times(holds):
    """PR CI 51854459808, the ha upgrade's second upgrade: 7lqjc, the
    conductor's published copy, stood at the first look (22:30:18.9) with 3
    restarts, its container bdb7f019 having run 22:30:09.4 to 09.6 and ended
    on the schema. The kubelet started the next at 22:30:54.4 and found it
    ended by 22:30:57.7. The look of +36 s listed the pod at count 3 and
    read it later in that look: the next container's first line, 54.528,
    which was filed under count 3 in place of bdb7's words. The look of
    +41 s saw count 4, exit 1, and the kubelet no longer had bdb7's words:
    a fault of a correct run. Whose words they are is shown by the
    kubelet's times, not by the count (the decisions log, 2026-12-25): of
    every line the watch read of the pod, those from the ended container's
    `startedAt` to a second past its `finishedAt`'s, as the pod's status
    gave them at the look that saw the restart, whatever a later look's
    says. That status still named bdb7 is inferred from the kubelet's
    answer, which names it; what the next container said last was not read
    by anyone."""
    who, bdb7, next_ = "conductor-old-7lqjc", ("2026-12-25T22:30:09Z", "2026-12-25T22:30:09Z"), ("2026-12-25T22:30:54Z", "2026-12-25T22:30:57Z")
    ahead = (f"ERROR meridian_conductor: the configuration store's database is at schema version 49, which is {rolls.SCHEMA_AHEAD} "
             "(47). Run the release that migrated it, or restore a database at 47.")
    schema = f"2026-12-25T22:30:09.61308408Z 2026-12-25T22:30:09.612958Z {ahead}"
    waiting = ("2026-12-25T22:30:54.528601Z 2026-12-25T22:30:54.528325Z  INFO meridian_member: waiting for the configuration "
               "store's database: error connecting to server: Connection refused (os error 111) waited_s=0")
    again = f"2026-12-25T22:30:57.412Z 2026-12-25T22:30:57.411902Z {ahead}"
    gone = rolls.UNRETRIEVABLE + " for containerd://bdb7f019adcb2fb4939f2aca80784978a64af0366cfd2d4e6343b5337add6d41"

    def judged(ended=bdb7, sooner=(schema,), late=(waiting,), after=(waiting, again), then=None):
        """The run's looks, by their seconds: `sooner` what each read gave
        to +31 s, `late` the read of +36 s, `after` those from +41 s, where
        the pod's status gives `ended` as the times of the container that
        last ended; and `then`, at one more look, +46 s."""
        now = {"at": 0}

        def kubectl(args, **_):
            if "pods" in args:
                return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                    pod(who, THEIRS, ready=False, restarts=4 if now["at"] >= 41 else 3, ended=1,
                        ran=then if now["at"] > 41 else ended if now["at"] == 41 else bdb7)]}))
            if "leases" in args:
                return SimpleNamespace(returncode=0, stdout=json.dumps({"items": []}))
            said = [gone] if "--previous" in args else sooner if now["at"] < 36 else late if now["at"] == 36 else after
            return SimpleNamespace(returncode=0, stdout="\n".join(said))
        watch = rolls.Watch("ns", "fo", run=kubectl, clock=lambda: 100.0 + now["at"])
        for at in (0, 5, 10, 15, 20, 27, 31, 36, 41, *([46] if then else [])):
            now["at"] = at
            watch.look()
        return rolls.restarts_as_ruled(watch.stop(), ("conductor",), OURS, FULL, ahead=["conductor"])

    def allowed_by_kept(faults, allowed):
        return faults == [] and len(allowed) == 1 and "0 by its last words, 1 by words the watch read" in allowed[0]

    def one_fault(faults, allowed, *saying):
        return len(faults) == 1 and allowed == [] and all(each in faults[0] for each in saying)
    times = "of this container within its times, 2026-12-25T22:30:54Z to 1 s past the end of 2026-12-25T22:30:57Z"
    no_times = "the pod's status, at the look that saw the restart, did not give both times of its ended container"
    holds(allowed_by_kept(*judged()), True,
          f"the run's restart, the next container's first line read at count 3 before it was seen: allowed ({judged()})")
    holds(allowed_by_kept(*judged(late=())), True, f"and where that late read gave nothing, as in PR CI 51838813698 ({judged(late=())})")
    holds(allowed_by_kept(*judged(ended=next_)), True,
          f"a pod already in back-off at the look, its status naming the newest container, that one's last line read "
          f"within its times saying the schema: allowed ({judged(ended=next_)})")
    holds(allowed_by_kept(*judged(after=(waiting,), then=next_)), True,
          f"a later look whose status names the next container, which said no such thing, changes nothing: the times "
          f"are those of the look that saw the restart ({judged(after=(waiting,), then=next_)})")
    holds(allowed_by_kept(*judged(sooner=(gone + schema,))), True,
          f"the schema's line read glued behind the kubelet's answer for a container it no longer had is taken by its "
          f"own time ({judged(sooner=(gone + schema,))})")
    # What must stay a fault, each by itself.
    got = judged(ended=next_, after=(waiting,))
    holds(one_fault(*got, f"the latest the watch read {times}, is \"", "waited_s=0\""), True,
          f"planted: the schema said by an earlier container only, the ended one's last line another, is a fault that "
          f"gives the two times and that line ({got})")
    other = "2026-12-25T22:30:09.9Z 2026-12-25T22:30:09.899Z ERROR meridian_conductor: the key could not be read"
    got = judged(sooner=(schema, other))
    holds(one_fault(*got, "to 1 s past the end of 2026-12-25T22:30:09Z, is \"", "the key could not be read\""), True,
          f"planted: the ended container saying something else last is a fault that gives it ({got})")
    got = judged(ended=next_, late=(), after=())
    holds(one_fault(*got, f"the watch read no line {times}"), True,
          f"planted: no line read within the ended container's times is a fault that says so ({got})")
    got = judged(ended=())
    holds(one_fault(*got, no_times), True,
          f"planted: a status with no times of the ended container is a fault that says so ({got})")
    got = judged(ended=bdb7[:1])
    holds(one_fault(*got, no_times), True,
          f"planted: a status with one of the two times only is that fault ({got})")
    got = judged(sooner=(ahead,))
    holds(one_fault(*got, "the watch read no line of this container within its times, 2026-12-25T22:30:09Z"), True,
          f"planted: the schema's line with no time the kubelet gave counts for nothing ({got})")
    got = judged(sooner=(schema.replace("22:30:09.61308408Z", "22:30:11.00000001Z"),))
    holds(one_fault(*got, "the watch read no line of this container"), True,
          f"planted: the schema said two seconds after the one the container finished in is not its words ({got})")


def self_test(holds):
    a_pod_is_ready_from_its_ready_conditions_time(holds)
    a_take_of_the_lease_is_timed_by_the_leases_own_time(holds)
    the_broker_rolled_at_its_servers_latest_ready_transition(holds)
    a_rise_past_the_roll_in_a_store_not_held_to_nobody_is_printed(holds)
    a_held_stores_takes_are_judged_by_their_records_times(holds)
    a_held_stores_takes_rest_on_the_products_promises(holds)
    a_step_down_whose_release_failed_leaves_its_lease_to_lapse(holds)
    a_lapse_is_judged_by_the_look_that_saw_its_lease_pass_to_the_taker(holds)
    a_lease_gives_its_count_and_two_step_downs_in_one_gap_give_the_gap(holds)
    a_held_stores_records_are_read_once_more_after_the_first_look(holds)
    moves_withins_comment_gives_the_longest_spell_seen(holds)
    a_read_that_gives_nothing_replaces_no_words_kept_of_a_restart_count(holds)
    an_ended_containers_words_are_its_own_by_the_kubelets_times(holds)
