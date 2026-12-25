"""A leased store whose schema an upgrade moved, rolled back across the bus's
grammar change: the state ruled for it, pod by pod (the decisions log,
2026-12-25, "Part 3a's rollback red: option A"; 2026-12-23, "third round").

The release before refuses the schema, so its copy ends with exit 1 naming
it and the rollout stalls, keeping the upgraded copies. The rolled-back
broker refuses those: the writer among them steps down once, giving its
Lease up (M2 4.1.2), and stands by; every kept copy is then a standby the
broker refuses, not ready, taking nothing. Nobody holds the store's Lease
until the release is applied again.

Held here, for `rollout.refused_as_ruled`: the kept copies of such a store,
its readers', and the kept copy of a workload that waits on it. Every other
rollback keeps the checks it had: one on one grammar, and a store that did
not move. `rollout.py --self-test` holds these to cases (moved_self_test.py).
"""

from rolls import BUS_REFUSED, REFUSED, REFUSED_BY_THE_BROKER, STANDBY, STEPPED_DOWN, WORDS

# INTERIM(v33): across the bus's grammar change a rollback over a leased store's migration is held to that store serving nothing: its published copy ended on the schema, exactly one kept writer stepped down once, every kept copy not ready and refused on its present connection, the dashboard's kept copy refused too, shown by a run for the configuration store alone; until the published chart is on the six-token grammar, when the rollback crosses nothing and a kept copy serves again
# Between what a pod's container said before it last ended and what this run
# of it says, in what `rollout.rollback_read` keeps of a kept copy.
AGAIN = "== this run of its container =="
# What a kept copy of a leased store says of the broker's refusal: the bus's
# line of a refused subscription or publish, or its own word as a standby.
REFUSED_NOW = BUS_REFUSED + tuple(STANDBY + word for word, kind in WORDS.items() if kind == REFUSED)


def kept_as_ruled(name, copies, leased=True):
    """Why the copies a stalled rollout kept of a moved store's Deployment
    `name` are not as ruled; nothing where they are. `copies` is one
    `(pod, ready, phase, restarts, exits, before, now)` each: `before` what
    its container said before it last ended, `now` its lines on the
    connection it has (after its last loss of one).

    Each is Running, not ready -- one ready while the broker refuses it is a
    fault -- and says the refusal on the connection it has now: a copy
    silent about it is not held to it. Of a `leased` store's, exactly one
    stepped down: restarted exactly once, ended with STEPPED_DOWN, saying
    REFUSED_BY_THE_BROKER before it did; no other restarted. A reader's
    (`leased` false) never restarts, and says the bus's own line."""
    left, stepped = [], []
    words = REFUSED_NOW if leased else BUS_REFUSED[:1]
    for pod, ready, phase, restarts, exits, before, now in copies:
        if ready:
            left.append(f"{pod}: ready on the upgraded release while the rolled-back broker refuses it; not ready wanted")
        if phase != "Running":
            left.append(f"{pod}: {phase}; Running wanted")
        if not any(word in line for line in now for word in words):
            left.append(f"{pod}: it has not said the broker refused it on the connection it has now")
        if leased and restarts == 1 and set(exits) == {STEPPED_DOWN} and REFUSED_BY_THE_BROKER in before:
            stepped.append(pod)
        elif restarts or exits:
            left.append(f"{pod}: restarted {restarts} times, ended with {exits}; "
                        + (f"one step-down a store wanted, once, with {STEPPED_DOWN}, saying "
                           f"\"{REFUSED_BY_THE_BROKER}\"" if leased else "a reader never restarted wanted"))
    if leased and copies and len(stepped) != 1:
        left.append(f"{name}: {len(stepped)} of its kept copies stepped down ({', '.join(stepped) or 'none'}); "
                    f"exactly one wanted, its writer")
    return left


def refused_not_waiting(pod, phase, restarts, exits, now):
    """Why the kept upgraded copy `pod` of a workload that waits on a moved
    leased store is not held to its own words; nothing where it is. It waits
    on nothing: the rolled-back broker refuses it. Running, never restarted,
    saying the bus's line of a refused subscription on the connection it has
    now."""
    if phase == "Running" and not restarts and not exits and any(BUS_REFUSED[0] in line for line in now):
        return []
    return [f"{pod}: not ready on the upgraded release, {phase}, restarted {restarts} times, ended with "
            f"{exits or 'no exit'}; Running, never restarted and saying \"{BUS_REFUSED[0]}\" on the connection it "
            f"has now wanted"]
