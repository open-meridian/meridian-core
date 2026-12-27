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

import calendar
import time

from broker_logins import by_its_own_login
from refusals import AT_THE_LOGIN, LOGIN_REFUSED, REFUSED_AT_THE_LOGIN, TWO_CLIENTS
from rolls import BUS_REFUSED, REFUSED, REFUSED_BY_THE_BROKER, STANDBY, STEPPED_DOWN, WORDS, brokers_rolled

# INTERIM(v33): across the bus's grammar change a rollback over a leased store's migration is held to that store serving nothing: its published copy ended on the schema, a kept copy stepped down and each step-down judged by itself, no take of its Lease once the broker's last server was rolled back, every kept copy not ready and refused at its login, or on its present connection for a store the rolled-back broker knows the login of, the dashboard's kept copy refused too, shown by a run for the configuration store alone; until the published chart is on the six-token grammar, when the rollback crosses nothing and a kept copy serves again
# INTERIM(v33): while rolled back across the bus's grammar change over the configuration store's migration its published copy restarts with exit 1 naming the schema again and again, nobody holds its Lease and the dashboard cannot be used, said to the operator in deploy/chart/README.md and INSTALL.md; whether the crash loop or the refused copies file repeated notices is not checked; until the published chart is on the six-token grammar
# INTERIM(v33): the dashboard's kept upgraded copy may stay ready while the rolled-back broker refuses it, since the readiness of a component with no seat does not look at its rights at the broker (PR CI 51739735267: ready for about ten minutes); the harness holds it to its words and does not judge its readiness; until the published chart is on the six-token grammar or a component's readiness looks at its rights
# INTERIM(v33): "at least one kept copy stepped down" assumes a strategy that keeps every upgraded copy of the store, as a surging store's with a standby does; a moved leased store whose strategy keeps fewer is covered by no case or run; until the published chart is on the six-token grammar
# INTERIM(v33): every stage run rolls back across the bus's grammar change, so none exercises a rollback on one grammar over a migration, where the kept writer keeps its Lease (rollout.lease_kept), which main's runs still do; until the pinned published chart is on the six-token grammar
# Between what a pod's container said before it last ended and what this run
# of it says, in what `rollout.rollback_read` keeps of a kept copy.
AGAIN = "== this run of its container =="
# What a kept copy of a leased store says of the broker's refusal: the bus's
# line of a refused subscription or publish, or its own word as a standby.
REFUSED_NOW = BUS_REFUSED + tuple(STANDBY + word for word, kind in WORDS.items() if kind == REFUSED and word != AT_THE_LOGIN)
# And one with a login of its own, which the release before does not know:
# it is refused at its login, on no connection.
LOGIN_REFUSED_NOW = (LOGIN_REFUSED, STANDBY + AT_THE_LOGIN)


def kept_as_ruled(name, component, copies, leased=True):
    """Why the copies a stalled rollout kept of a moved store's Deployment
    `name`, `component`'s, are not as ruled; nothing where they are. `copies` is one
    `(pod, ready, phase, restarts, exits, before, now)` each: `before` what
    its container said before it last ended, `now` its lines on the
    connection it has (after its last loss of one; of a refused login, since
    the last connection any client of its made, or this whole run of the
    lake's writer: refusals.said_of_a_login).

    The refusal and the step-down's cause are its store's: of its login, for
    one that signs in as itself (`by_its_own_login`), else of what it asks
    on its connection. Either for the other is a fault.

    Each is Running, not ready -- one ready while the broker refuses it is a
    fault -- and says its store's refusal in `now`: a copy
    silent about it is not held to it. Of a `leased` store's, a copy that
    restarted stepped down: it last ended with STEPPED_DOWN, saying
    that cause before it did, and no copy restarted any other
    way; at least one did, its writer. How many, each after a take the
    watch saw, and no more than the broker has servers, is the watch's to
    hold and print (rolls.restarts_as_ruled). A reader's (`leased` false)
    never restarts, and says the bus's own line."""
    left, stepped = [], []
    login = by_its_own_login(component)
    words = (LOGIN_REFUSED_NOW if login else REFUSED_NOW)[:None if leased else 1]
    since = "in this run of it" if component == TWO_CLIENTS else "since its last connection"
    cause, where = ((REFUSED_AT_THE_LOGIN, f"refused its login {since}") if login else
                    (REFUSED_BY_THE_BROKER, "refused it on the connection it has now"))
    for pod, ready, phase, restarts, exits, before, now in copies:
        if ready:
            left.append(f"{pod}: ready on the upgraded release while the rolled-back broker refuses it; not ready wanted")
        if phase != "Running":
            left.append(f"{pod}: {phase}; Running wanted")
        if not any(word in line for line in now for word in words):
            left.append(f"{pod}: it has not said the broker {where}")
        if leased and restarts >= 1 and set(exits) == {STEPPED_DOWN} and cause in before:
            stepped.append(pod)
        elif restarts or exits:
            left.append(f"{pod}: restarted {restarts} times, ended with {exits}; "
                        + (f"only a step-down wanted, ended with {STEPPED_DOWN}, saying "
                           f"\"{cause}\"" if leased else "a reader never restarted wanted"))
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
# The causes that say a take of the Lease, each one take. A lapse is not
# among them: a refused writer gives its Lease up.
TAKES = TAKEN_FREE
# What a takeover record says where its member took a Lease that named
# another process and went unrenewed for its duration (crates/changes/src/lib.rs,
# LEASE_LAPSED). Here only after a step-down whose release failed.
LAPSED = "the writer's lease lapsed"
# What a writer says as it steps down where its release of the Lease failed,
# or did not end within its second: the Lease names its process, which ends,
# until it lapses (crates/member/src/member.rs, `let_go_stepping_down`;
# crates/member/src/member/tests/standing.rs registers it).
NOT_GIVEN_UP = ("stepping down: the lease could not be given up",
                "stepping down: the lease was not given up within its bound")


def stamp(text):
    """A Lease's `renewTime` as the clock's seconds, to its microsecond;
    None where it gives none."""
    try:
        return calendar.timegm(time.strptime((text or "")[:19], "%Y-%m-%dT%H:%M:%S")) + float("0" + (text[19:-1] or ".0"))
    except ValueError:
        return None


def ended(look, lease):
    """What shows, at one look, that `lease` names a process that ended and
    went unrenewed for its own duration; nothing where it does not. A
    holder is `<pod>_<its start>`, the start its clock's nanoseconds in hex
    (crates/member/src/member.rs, `holder`). That process ended where its
    pod is gone, or none of its pod's containers on the runtime's image
    runs that began by then: a container's start is kept in whole seconds,
    so one that began in the second its process named itself counts as
    running still. Unrenewed: its `renewTime` at least its
    `leaseDurationSeconds` before the look, the holder's clock against the
    watch's (one host in CI). A Lease that gives either none shows nothing."""
    named = (look.get("named") or {}).get(lease) or ""
    name, _, start = named.rpartition("_")
    renewed, lasts = stamp((look.get("renewed") or {}).get(lease)), (look.get("lasts") or {}).get(lease)
    try:
        started = int(start, 16) / 1e9
    except ValueError:
        return ""
    if not name or renewed is None or not lasts or look["at"] - renewed < lasts:
        return ""
    pod = look["pods"].get(name)
    began = None if pod is None else [at for container, at in (pod.get("began") or {}).items() if container in pod["runtime"]]
    if pod is not None and (not began or any(at is not None and at <= started for at in began)):
        return ""
    return (f"its Lease names {named}, a process that ended (" + ("its pod is gone" if pod is None else
            "its pod runs no container that began by its start") + f"), not renewed for {look['at'] - renewed:.1f}s, "
            f"its own duration {lasts}s")


def holds(look, lease):
    """Who holds a store's Lease, held to nobody while rolled back, by one
    look: its pod's name; "" for nobody, and for a Lease that names a
    process that ended and went unrenewed for its own duration (`ended`),
    as the product counts a lapsed Lease (the decisions log, 2026-12-25,
    "Part 3a's harness after its second look", 6): nobody may take it once
    the broker is rolled back, so it names that process until the release
    is applied again."""
    return "" if ended(look, lease) else look["holders"].get(lease, "")


def passed(roll, lease, member, at, judged=None):
    """The look's holder event in which `lease` passed to the process of
    `member` that recorded its take `at`; None where no look shows one. A
    member records its take after it, up to a lease duration later
    (crates/member/src/member/taking.rs, the attempt: its store's database
    is reached in between), so a look between the two saw that process
    hold before `at`. It is the member's process the looks saw take the
    Lease, begun by `at` (the latest such: a holder is `<pod>_<its start>`,
    and its pod's next process begins after the record), and not one
    `judged` for a record of that member's before: a look saw one take a
    pod's process made, not its next. Where no look saw one hold -- taken,
    recorded and gone between two -- the first change of holder seen at or
    after `at`. An event of the member's own is kept in `judged`."""
    events = [e for e in roll.get("events") or [] if e["what"] == "holder" and e["who"] == lease and e.get("was")]

    def began(event):
        try:
            return int(event.get("name", "").rpartition("_")[2], 16) / 1e9
        except ValueError:
            return 0
    took = [e for e in events if e["held"] == member and began(e) <= at and id(e) not in (judged or ())]
    if took and judged is not None:
        judged.add(id(max(took, key=began)))
    return max(took, key=began) if took else next((e for e in events if e["at"] >= at), None)


def lapse_as_ruled(roll, lease, member, at, spent):
    """`(fault, whose)`: why a takeover record saying its Lease lapsed
    (LAPSED), made `at` by the clock of its `member`, the taker, is not as
    ruled, or the pod whose Lease it was. A refused writer gives its Lease
    up, so a lapse is allowed only where the member the Lease named
    stepped down saying its release failed (NOT_GIVEN_UP): the pod named
    at the look before the one that saw the Lease pass to the taker's
    process, whether that look came before `at` or after (`passed`); a
    container of its ended with STEPPED_DOWN, seen since a look before
    `at`, saying so; that exit not `spent` by a lapse before (one a failed
    release; `spent` keeps the looks' events judged for a record too); and the Lease's renewal that look saw at least its duration
    before the take, which was no later than `at` and than the look that
    saw it. Red: the named process still running (no such exit), a fresh
    renew, a lapse with no such line."""
    seen = passed(roll, lease, member, at, spent)
    if seen is None:
        return "no look saw its Lease pass to its taker, or at or after it from a holder it named whole", None
    named, renewed, lasts = seen["was"]
    whose, renewed = named.rpartition("_")[0], stamp(renewed)
    if not whose:
        return "its Lease named nobody at the look before: nothing lapsed", None
    downs = [e for e in roll["events"] if e["what"] == "restarted" and e["who"] == whose and e["runtime"]
             and e["exit"] == STEPPED_DOWN and e.get("after", e["at"]) < at]
    if not downs:
        return (f"{whose}, which its Lease named, did not step down before it: the named process still ran, and a "
                f"running writer's Lease does not lapse"), None
    # INTERIM(v33): a second takeover record of one lapse, a taker's raise made again under the same Lease, each record saying it lapsed, is a fault on a correct run ("one failed release leaves one lapse"): the first spends the one failed release that shows the lapse (the decisions log, 2026-12-25, "Part 3a's harness, session 8 accepted"); until the published chart is on the six-token grammar, when no writer is refused by a rolled-back broker
    left = [e for e in downs if any(line in said for said in e["said"] for line in NOT_GIVEN_UP) and id(e) not in spent]
    if not left:
        return (f"{whose}, which its Lease named, did not say \"{NOT_GIVEN_UP[0]}\" or \"{NOT_GIVEN_UP[1]}\" as it "
                f"stepped down, or a lapse before this one followed that step-down: a refused writer gives its Lease "
                f"up, and one failed release leaves one lapse"), None
    if renewed is None or not lasts:
        return "its Lease gave no renew time or duration at the look before: no lapse is shown", None
    by = min(at, seen["at"])
    if by - renewed < lasts:
        return (f"its Lease, naming {named}, was renewed {by - renewed:.1f}s before, inside its own {lasts}s: a fresh "
                f"renew, no lapse"), None
    spent.add(id(left[0]))
    return None, whose


def recorded(record):
    """`(member, why, at)` of a takeover record, "member|why|at_ns": `at`
    in the clock's seconds, by the member's own clock; None where the
    record carries no time."""
    member, why, at = ((record or "").split("|") + ["", ""])[:3]
    return member, why, int(at) / 1e9 if at.isdigit() else None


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

    Each fault rests on a promise of the product's, named beside its
    check with the longest time that promise allows; what rests on none is
    printed (`notes`), never a fault (the decisions log, 2026-12-25, "Part
    3a's harness, a store held to nobody").

    Nobody holds it: an upgraded copy still holding it is a fault, and so is
    a published one, which cannot read the schema. Its takes are judged by
    the times the system recorded, not by when the watch looked (the
    decisions log, 2026-12-25, "Part 3a's harness after its second look",
    1). Each record that says a take (TAKES) is one: by a kept upgraded
    copy, a pod on `ours` the watch saw, at its own `at_ns`, no later than
    the Ready time of the broker's last server rolled back, as its
    condition gives it (`rolls.brokers_rolled`), plus twice the Lease's own
    `leaseDurationSeconds` as the watch last read it: a member stamps its
    record after its take, and how late is said. A published member never
    takes; a record with no time, with the servers never seen rolled, or of
    a Lease that gives no duration, shows nothing. The first writer's raise on a
    new database timeline (ON_A_NEW_TIMELINE) is allowed, and that of a
    member with an allowed take before it; a lapse is a take too, allowed
    only after a step-down whose release failed (`lapse_as_ruled`), and
    said (`notes`); any other cause is a fault. A Lease left naming such a
    process, unrenewed for its own duration, is nobody's (`holds`), said too.

    The records are not shown complete: a Lease can be taken and given up
    before a raise. So the Lease's own count of its takes is read too
    (`rises`): the Lease passes between members only by a take, so more
    members in turn in the records' order than the count rose by is a
    fault; fewer, and a second raise by one member, are said (`notes`); a
    Lease that gives no count is a fault, the product always writing it. A rise of the count,
    or a holder seen, between two looks both past the roll is a fault,
    recorded or not; so is a published holder seen at any look. What the
    records say of each take is kept for the watch (`took`:
    rolls.restarts_as_ruled)."""
    if not was:
        return ["no holder before the rollback"]
    lease, left, began = f"{full}-{component}", [], (roll.get("first") or {}).get("at", 0)
    pods = roll.get("pods") or {}
    # Promise: a refused writer steps down and gives its Lease up, or it
    # lapses (crates/member/src/member/refused.rs, `while_writing`;
    # crates/member/src/member.rs, `let_go_stepping_down`), within the
    # rollout's 600 s; a published copy refuses the newer schema and ends
    # (`SchemaAhead`: crates/config/src/migrations.rs, made final in
    # crates/conductor-bin/src/main.rs).
    if holder is None:
        left.append("no look of the watch's at its Lease was answered: who holds it is not known, and that is "
                    "never nobody")
    elif holder:
        pod = pods.get(holder)
        left.append(f"{holder}, " + ("a pod the watch never saw, is named by its Lease" if pod is None
                                     else "on the upgraded release, still holds its Lease past the rollout's bound"
                                     if ours in pod["images"] else "of the published release, holds its Lease")
                    + "; nobody wanted until the release is applied again")
    rolled = brokers_rolled(roll, ours) if roll.get("first", {}).get("pods") else None
    past = rolled and min(rolled[0] + 1, rolled[1])
    never = "never saw every server of the broker rolled back: no take is shown to be before"
    after_it = "after every server of the broker was rolled back" + (f" (+{rolled[0] - began:.0f}s)" if rolled else "")
    # Promise: no member takes a Lease with no connection the broker takes
    # its traffic on (M2 4.1.1; crates/member/src/member/asked.rs,
    # `not_taking`), and every take adds one to the Lease's count
    # (crates/member/src/lease.rs, `look_once`): no bound, between two
    # looks both past the roll.
    for event in roll.get("events") or []:
        if event["who"] != lease or event["what"] not in ("holder", "rise") or event["what"] == "holder" and not event["held"]:
            continue
        seen_after, at = event.get("after", event["at"]), f"+{round(event['at'] - began)}s into the rollback"
        saw = (f"the watch saw {event['held']} take its Lease {at}" if event["what"] == "holder"
               else f"its Lease's count of takes rose by {event['by']}, seen {at}")
        if event["what"] == "holder" and ours not in pods.get(event["held"], {}).get("images", []):
            left.append(f"{saw}, no pod of the upgraded release it saw; a published member never takes")
        elif past is None:
            left.append(f"{saw}, and the watch {never}")
        elif seen_after >= past:
            left.append(f"{saw}, {after_it}; nobody takes then")
    takers, took, spent, notes = set(), [], set(), []
    lasts = ((roll.get("last") or {}).get("lasts") or {}).get(lease)
    gone = "" if holder else ended(roll.get("last") or {}, lease)
    notes += [f"the {component}, held to nobody: {gone}: counted as nobody's, a step-down whose release failed"] if gone else []
    for each in sorted(raised):
        member, why, at = recorded(raised[each])
        said = f"epoch {each} raised by {member or 'no member recorded'}, {why or 'no cause recorded'}"
        if why == ON_A_NEW_TIMELINE and member in (was, *takers):
            continue
        fault, whose = lapse_as_ruled(roll, lease, member, at, spent) if why == LAPSED and at is not None else (None, None)
        if why not in TAKES and whose is None:
            left.append(f"{said}; only {was}'s own, {ON_A_NEW_TIMELINE}, or a kept copy's take of the Lease before the "
                        f"broker's last server was rolled back, wanted, that one saying \"{TAKEN_FREE[0]}\", "
                        f"\"{TAKEN_FREE[1]}\" or, after it, a new timeline's words"
                        + (f"; a lapse only after a step-down whose release failed, and {fault}" if fault else ""))
            continue
        notes += [f"the {component}, held to nobody: {said}, allowed: {whose} stepped down saying its Lease was not "
                  f"given up, and it went unrenewed for its own duration"] if whose else []
        took.append((at, member))
        if whose is None and at is not None:
            passed(roll, lease, member, at, spent)  # the look that saw this take is not a later record's
        # Promise: the published copy refuses the newer schema, so a raise
        # is a pod's on our image (crates/config/src/migrations.rs).
        # Then: a member stamps its record after its take
        # (crates/member/src/member.rs, `taking_over`), having waited for
        # its elector twice and reached its store, and gives its Lease
        # back one duration after a take it got nothing through
        # (crates/member/src/member/taking.rs, `seated_and_raised`,
        # `its_own_still`, `let_go_reaching`); a renewal holds the elector
        # one renew (member.rs, `renew_while_writing`), a third of a
        # duration at most (crates/member/src/lease.rs, `check`). Bound: the
        # roll's Ready time plus twice the Lease's own duration.
        if ours not in pods.get(member, {}).get("images", []):
            left.append(f"{said}: no pod of the upgraded release the watch saw; a published member never takes")
        elif at is None:
            left.append(f"{said}: its record carries no time, so it is not shown to be before the broker rolled")
        elif past is None:
            left.append(f"{said}, +{at - began:.1f}s by its record: the watch {never}")
        elif not lasts:
            left.append(f"{said}: its Lease gave no duration (leaseDurationSeconds) at the last look, so its record is "
                        f"not shown to be within the time a take is recorded in")
        elif at > rolled[0] + 2 * lasts:
            left.append(f"{said}, +{at - began:.1f}s by its record, {after_it} by more than twice its Lease's own "
                        f"{lasts}s, the longest a take is recorded after it; nobody takes then")
        else:
            takers.add(member)
            notes.append(f"the {component}, held to nobody: {said}, recorded {at - rolled[0]:+.1f}s against the Ready "
                         f"time of the broker's last server, {rolled[0] + 2 * lasts - at:.1f}s inside the bound, twice "
                         f"its Lease's own {lasts}s" + ("; its take, made before its record, is not shown to be "
                                                       "before the roll" if at > past else ""))
    roll.setdefault("took", {})[lease] = [one for one in took if one[0] is not None]
    # Promise: a Lease passes between members only by a take, and each
    # take adds one to its count (crates/member/src/lease.rs, `look_once`:
    # `transitions + 1` for any holder but itself). A record names its pod
    # (member.rs, `taking_over`), so a pod's two processes read as one
    # member. How many raises a member made rests on no promise: printed.
    rose = [((roll.get(look) or {}).get("rises") or {}).get(lease) for look in ("first", "last")]
    turns = [one[1] for n, one in enumerate(took) if not n or took[n - 1][1] != one[1]]
    if None in rose or rose[1] < rose[0]:
        told = ""
        left.append("its Lease gave no count of its takes (leaseTransitions) at the first look and the last, or one that "
                    f"fell ({rose[0]}, {rose[1]}): the product always writes it, and without it no raise is held to one take")
    elif len(turns) > rose[1] - rose[0]:
        told = ""
        left.append(f"{len(turns)} member(s) in turn recorded a take of its Lease ({', '.join(turns)}), and its Lease's "
                    f"own count of takes rose by {rose[1] - rose[0]} in the rollback: it passes between members only by "
                    f"a take, each adding one")
    else:
        told = (f"its Lease's count of takes rose by {rose[1] - rose[0]} in the rollback, {len(turns)} of them recorded "
                f"with a raise: {rose[1] - rose[0] - len(turns)} taken and given up before one"
                + (f"; {len(took) - len(turns)} raise(s) more by a member whose own came just before, a second raise "
                   f"by one member, not judged" if len(took) > len(turns) else ""))
    roll.setdefault("notes", []).extend(notes + ([f"the {component}, held to nobody: {told}"] if told else []))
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
        member, why, _ = recorded(record)
        return f"epoch {each} raised by {member or 'no member recorded'}, {why or 'no cause recorded'}"
    return ([f"the {component}: {named(each, now[each])}, since the rollback read its takeovers; nobody takes until "
             f"the release is applied again" for each in sorted(set(now) - set(read))]
            + [f"the {component}: {named(each, read[each])}, as the rollback read it, is "
               + (f"now {named(each, now[each])}" if each in now else "no longer recorded")
               for each in sorted(read) if now.get(each) != read[each]])


def none_raised_since(s, free, leases, read, records, when="before the second upgrade"):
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
    rollback's own does. `free`, for the watch that begins next. Read once
    more after that watch's first look (`when` says which read; rolls.py,
    `Rolls.begin`'s `again`): a take between this read and the look, given
    up before it, is in neither (the decisions log, 2026-12-25, "Part 3a's
    harness after its second look", 5)."""
    left = [why for component in free
            for why in raised_since(component, read.get(component), records(component, leases[component][1], 2 ** 62))]
    s.check(not left, f"{when}: no store held to nobody recorded a takeover since the rollback read "
            f"its records, read again now ({', '.join(free) or 'none held to nobody'}"
            + (f"; {'; '.join(left)}" if left else "") + ")")
    return free
