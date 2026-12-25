"""A leased store whose schema an upgrade moved, rolled back across the bus's
grammar change: the state ruled for it, pod by pod (the decisions log,
2026-12-25, "Part 3a's rollback red: option A"; 2026-12-23, "third round").

The release before refuses the schema, so its copy ends with exit 1 naming
it and the rollout stalls, keeping the upgraded copies. The rolled-back
broker refuses those: the writer among them steps down, giving its Lease up
(M2 4.1.2), and stands by. Until the broker's last server is rolled back a
kept copy a server still takes may take the free Lease, and is refused and
steps down in turn: each step-down is judged by itself, never counted to
one (the decisions log, 2026-12-25, "Part 3a's harness after its second
red round", 2; 2026-12-23 22:42, 2). Once every server is rolled back
nobody takes; every kept copy is then a standby the broker refuses, not
ready. Nobody holds the store's Lease until the release is applied again.

Held here, for `rollout.refused_as_ruled`: the kept copies of such a store,
its readers', and the kept copy of a workload that waits on it; and, for the
run, its Lease held by nobody (`lease_free`). Every other rollback keeps the
checks it had: one on one grammar, and a store that did not move. `rollout.py --self-test` holds these to cases (moved_self_test.py).
"""

from rolls import BUS_REFUSED, REFUSED, REFUSED_BY_THE_BROKER, STANDBY, STEPPED_DOWN, WORDS, brokers_rolled_at

# INTERIM(v33): across the bus's grammar change a rollback over a leased store's migration is held to that store serving nothing: its published copy ended on the schema, a kept copy stepped down and each step-down judged by itself, no take of its Lease once the broker's last server was rolled back, every kept copy not ready and refused on its present connection, the dashboard's kept copy refused too, shown by a run for the configuration store alone; until the published chart is on the six-token grammar, when the rollback crosses nothing and a kept copy serves again
# INTERIM(v33): while rolled back across the bus's grammar change over the configuration store's migration its published copy restarts with exit 1 naming the schema again and again, nobody holds its Lease and the dashboard cannot be used, said to the operator in deploy/chart/README.md and INSTALL.md; whether the crash loop or the refused copies file repeated notices is not checked; until the published chart is on the six-token grammar
# INTERIM(v33): the dashboard's kept upgraded copy may stay ready while the rolled-back broker refuses it, since the readiness of a component with no seat does not look at its rights at the broker (PR CI 51739735267: ready for about ten minutes); the harness holds it to its words and does not judge its readiness; until the published chart is on the six-token grammar or a component's readiness looks at its rights
# INTERIM(v33): "at least one kept copy stepped down" assumes a strategy that keeps every upgraded copy of the store, as a surging store's with a standby does; a moved leased store whose strategy keeps fewer is covered by no case or run; until the published chart is on the six-token grammar
# INTERIM(v33): every stage run rolls back across the bus's grammar change, so none exercises a rollback on one grammar over a migration, where the kept writer keeps its Lease (rollout.lease_kept), which main's runs still do; until the pinned published chart is on the six-token grammar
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
    silent about it is not held to it. Of a `leased` store's, a copy that
    restarted stepped down: it last ended with STEPPED_DOWN, saying
    REFUSED_BY_THE_BROKER before it did, and no copy restarted any other
    way; at least one did, its writer. How many, each after a take the
    watch saw, and no more than the broker has servers, is the watch's to
    hold and print (rolls.restarts_as_ruled). A reader's (`leased` false)
    never restarts, and says the bus's own line."""
    left, stepped = [], []
    words = REFUSED_NOW if leased else BUS_REFUSED[:1]
    for pod, ready, phase, restarts, exits, before, now in copies:
        if ready:
            left.append(f"{pod}: ready on the upgraded release while the rolled-back broker refuses it; not ready wanted")
        if phase != "Running":
            left.append(f"{pod}: {phase}; Running wanted")
        if not any(word in line for line in now for word in words):
            left.append(f"{pod}: it has not said the broker refused it on the connection it has now")
        if leased and restarts >= 1 and set(exits) == {STEPPED_DOWN} and REFUSED_BY_THE_BROKER in before:
            stepped.append(pod)
        elif restarts or exits:
            left.append(f"{pod}: restarted {restarts} times, ended with {exits}; "
                        + (f"only a step-down wanted, ended with {STEPPED_DOWN}, saying "
                           f"\"{REFUSED_BY_THE_BROKER}\"" if leased else "a reader never restarted wanted"))
    if leased and copies and not stepped:
        left.append(f"{name}: none of its kept copies stepped down; at least one wanted, its writer")
    return left


def refused_not_waiting(pod, phase, restarts, exits, now):
    """Why the kept upgraded copy `pod` of a workload that waits on a moved
    leased store is not held to its own words; nothing where it is. It waits
    on nothing: the rolled-back broker refuses it. Running, never restarted,
    saying the bus's line of a refused subscription on the connection it has
    now, ready or not: its readiness is not judged (a component with no seat
    does not look at its rights at the broker; the decisions log,
    2026-12-25, "what check 1 left open", point 2)."""
    if phase == "Running" and not restarts and not exits and any(BUS_REFUSED[0] in line for line in now):
        return []
    return [f"{pod}: on the upgraded release, {phase}, restarted {restarts} times, ended with "
            f"{exits or 'no exit'}; Running, never restarted and saying \"{BUS_REFUSED[0]}\" on the connection it "
            f"has now wanted, ready or not"]


# What a writer's takeover record says where it raised its epoch on a new
# database timeline (crates/changes/src/timeline.rs, DATABASE_TIMELINE).
ON_A_NEW_TIMELINE = "the writer's database is on a new timeline"
# What a takeover record says where its member took a Lease that was free:
# released by its holder, as a refused writer gives its up; or held by
# nobody the taker saw, as its own name's is to a container restarted
# (crates/changes/src/lib.rs, LEASE_RELEASED and LEASE_FREE;
# crates/member/src/lease.rs, `takeover`).
TAKEN_FREE = ("the writer released its lease", "no member held the lease")


def held_to_nobody(leases, stepping, across):
    """The moved stores whose Lease nobody holds while rolled back, by name:
    of `leases` (each moved store's workload that keeps a copy and holds a
    Lease), those whose writer the broker's refusal steps down (`stepping`),
    and only `across` the grammar change. On one grammar the kept writer
    keeps its Lease (`rollout.lease_kept`)."""
    return [workload for workload in sorted(leases) if across and workload in stepping]


def lease_free(component, was, holder, raised, roll, ours, full):
    """Why the Lease of a moved store's `component`, rolled back across the
    grammar change, is not nobody's as ruled; nothing where it is. `was`
    held it before the rollback and `holder` holds it now, by the watch's
    last answered look (`rolls.Rolls.holder`: None where none was answered,
    which is no answer and a fault, never nobody), once the bound the
    rollout has is spent or it was seen free; `raised` is every takeover
    the store recorded since, `{epoch: "member|why"}`; `roll` is the
    rollback as watched (rolls.py).

    Nobody holds it: an upgraded copy still holding it is a fault, and so is
    a published one, which cannot read the schema. A kept upgraded copy may
    have taken it only before the broker's last server was rolled back: a
    take the watch saw at a look after the one that saw every server rolled
    (`rolls.brokers_rolled_at`) is a fault, and so is any where it never
    saw that. A published member never takes. Each recorded raise is the
    first writer's on a new database timeline (ON_A_NEW_TIMELINE), or a
    member's the watch saw make such an allowed take, with the product's
    own cause for a take of a free Lease (TAKEN_FREE), or that member's on
    a new timeline while it held: a lapse recorded there is a fault, since
    a refused writer gives its Lease up."""
    if not was:
        return ["no holder before the rollback"]
    lease, left, began = f"{full}-{component}", [], (roll.get("first") or {}).get("at", 0)
    if holder is None:
        left.append("no look of the watch's at its Lease was answered: who holds it is not known, and that is "
                    "never nobody")
    elif holder:
        pod = (roll.get("pods") or {}).get(holder)
        left.append(f"{holder}, " + ("a pod the watch never saw, is named by its Lease" if pod is None
                                     else "on the upgraded release, still holds its Lease past the rollout's bound"
                                     if ours in pod["images"] else "of the published release, holds its Lease")
                    + "; nobody wanted until the release is applied again")
    rolled, took = brokers_rolled_at(roll, ours, seen=True) if roll.get("first", {}).get("pods") else None, set()
    for event in roll.get("events") or []:
        if event["what"] != "holder" or event["who"] != lease or not event["held"]:
            continue
        saw = f"the watch saw {event['held']} take its Lease +{round(event['at'] - began)}s into the rollback"
        if ours not in (roll.get("pods") or {}).get(event["held"], {}).get("images", []):
            left.append(f"{saw}, no pod of the upgraded release it saw; a published member never takes")
        elif rolled is None:
            left.append(f"{saw}, and never saw every server of the broker rolled back: no take is shown to be before")
        elif event["at"] > rolled:
            left.append(f"{saw}, after every server of the broker was rolled back (+{round(rolled - began)}s); "
                        f"nobody takes then")
        else:
            took.add(event["held"])
    for each in sorted(raised):
        member, _, why = (raised[each] or "").partition("|")
        if not (member == was and why == ON_A_NEW_TIMELINE or member in took and why in (*TAKEN_FREE, ON_A_NEW_TIMELINE)):
            left.append(f"epoch {each} raised by {member or 'no member recorded'}, {why or 'no cause recorded'}; "
                        f"only {was}'s own, {ON_A_NEW_TIMELINE}, or a kept copy's the watch saw take the Lease "
                        f"before the broker's last server was rolled back, wanted, that one saying "
                        f"\"{TAKEN_FREE[0]}\", \"{TAKEN_FREE[1]}\" or a new timeline's words")
    return left


def raised_since(component, read, now):
    """Why what a store held to nobody recorded of its takeovers is not what
    the rollback read of them (`read`, `{epoch: "member|why"}`; none where it
    read nothing) at a later read (`now`); nothing where it is. A record
    since is a raise in between, and a fault, named by its epoch, member and
    cause; so is one the rollback read that is gone or says something else."""
    if read is None:
        return [f"the {component}'s takeovers were not read at the rollback: nothing to hold these to"]

    def named(each, record):
        member, _, why = (record or "").partition("|")
        return f"epoch {each} raised by {member or 'no member recorded'}, {why or 'no cause recorded'}"
    return ([f"the {component}: {named(each, now[each])}, since the rollback read its takeovers; nobody takes until "
             f"the release is applied again" for each in sorted(set(now) - set(read))]
            + [f"the {component}: {named(each, read[each])}, as the rollback read it, is "
               + (f"now {named(each, now[each])}" if each in now else "no longer recorded")
               for each in sorted(read) if now.get(each) != read[each]])


def none_raised_since(s, free, leases, read, records):
    """Just before the second upgrade begins: the takeover records of each
    store held to nobody (`free`) read again -- `records(component, above,
    upto)`, above the epoch it was at before the rollback (`leases`) -- and
    held to what the rollback read of them (`read`, by component), in one
    check of the run's (`s`). No watch runs from the rollback's end to the
    second upgrade's first look, and that look sees a holder only while it
    holds: a kept copy that took the Lease there and gave it up again
    raised the store's epoch, and its record stays (the review of the
    harness, 2026-12-25, finding 3; the decisions log, "Part 3a's harness
    after its second red round", 3). A read that fails ends the run, as the
    rollback's own does. `free`, for the watch that begins next."""
    left = [why for component in free
            for why in raised_since(component, read.get(component), records(component, leases[component][1], 2 ** 62))]
    s.check(not left, "before the second upgrade: no store held to nobody recorded a takeover since the rollback read "
            f"its records, read again now ({', '.join(free) or 'none held to nobody'}"
            + (f"; {'; '.join(left)}" if left else "") + ")")
    return free
