"""moved.py's own tests, and `rollout.refused_as_ruled`'s for a leased store
whose schema moved, rolled back across the bus's grammar change: the state
PR CI 51739735267 met (the decisions log, 2026-12-25), and each state that
must stay a fault. Run by `rollout.py --self-test`."""

import json
import os
import pathlib

import moved
from rollout import (BROKER_REFUSED, DISCONNECTED, NO_SURGE, SCHEMA_AHEAD, SURGE, deployment, lease_kept,
                     refused_as_ruled, rollback_read)

OURS, THEIRS = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:6bd95d0"
AHEAD = f"ERROR the configuration store's database is at schema version 46, which is {SCHEMA_AHEAD} (44)"
CAUSE = 'ERROR stepping down: this member no longer writes why="the broker refuses this writer\'s login"'
BUS = f'ERROR meridian_bus::nats::refused: {BROKER_REFUSED} error=Permissions Violation'
LOGIN = 'ERROR meridian_bus::nats::login: the broker refused this member\'s login user="conductor"'
STANDBY = "WARN a standby: not ready, the broker refuses its login connection=78"
ASKED = "WARN a standby: not ready, the broker refused its ask on this connection connection=78"
LOST = f"INFO async_nats: {DISCONNECTED}"
CONNECTED = "INFO async_nats: event: connected"


def a_store_on_a_login_the_broker_knows(holds):
    """The instrument store keeps its login over a rollback: it is refused
    what it asks on a connection, and a word of its login is no such one."""
    asked = CAUSE.replace("login", "subscriptions")

    def left(before, *now):
        return moved.kept_as_ruled("instrument", "instrument", [
            ("new-a", False, "Running", 1, [75], before, [BUS]), ("new-b", False, "Running", 0, [], "", list(now))])
    holds(not left(asked, ASKED) and not left(asked, BUS), True, "the instrument store refused on its connection passes")
    for before, now in ((CAUSE, ASKED), (asked, STANDBY), (asked, LOGIN)):
        holds(bool(left(before, now)), True, f"planted: the instrument store saying {before} and {now} fails")


def workload(component, *args, **kwargs):
    item = deployment(component, *args, **kwargs)
    item["metadata"]["labels"] = {"meridian.dev/component": component}
    return item


def copy(name, image, ready, restarts=0, exit_code=None, phase="Running"):
    component = name.rsplit("-", 2)[0]
    status = {"name": component, "restartCount": restarts, "state": {"running": {}}}
    if exit_code is not None:
        status["lastState"] = {"terminated": {"exitCode": exit_code}}
    return {"metadata": {"name": name, "labels": {"meridian.dev/component": component}},
            "spec": {"containers": [{"name": component, "image": image}]},
            "status": {"phase": phase, "containerStatuses": [status],
                       "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}


def met():
    """The release as PR CI 51739735267 left it rolled back: config moved 44
    to 46; the conductor's published copy ended on the schema, its writer
    stepped down once, both kept copies refused standbys; the dashboard's
    published copy waiting, its kept one refused."""
    return {"deployments": [workload("conductor", 2, 1, 0, total=3, strategy=SURGE),
                            workload("dashboard", 2, 1, 0, strategy=NO_SURGE),
                            workload("launcher", 2, 2, 2, strategy=SURGE)],
            "statefulsets": [], "ours": OURS,
            "pods": [copy("conductor-new-a", OURS, False, 1, 75), copy("conductor-new-b", OURS, False),
                     copy("conductor-old-x", THEIRS, False, 2, 1), copy("dashboard-new-a", OURS, False),
                     copy("dashboard-old-x", THEIRS, False), copy("launcher-old-x", THEIRS, True),
                     copy("launcher-old-y", THEIRS, True)],
            "said": {"conductor-new-a": f"{LOST}\n{LOGIN}\n{CAUSE}\n{moved.AGAIN}\n{LOGIN}",
                     "conductor-new-b": f"{moved.AGAIN}\n{LOST}\n{STANDBY}",
                     "conductor-old-x": AHEAD, "dashboard-new-a": f"{moved.AGAIN}\n{LOST}\n{BUS}",
                     "dashboard-old-x": "WARN the access records could not be read"}}


def a_moved_leased_store_rolled_back_across_the_grammar_serves_nothing(holds, judge=refused_as_ruled):
    def judged(want, what, moved_stores=("config",), across=True, leased=("conductor", "bor", "lake"), **planted):
        state = {**met(), **planted}
        why = judge(list(moved_stores), **state, across=across, leased=leased)
        holds(not why, want, f"a moved leased store rolled back across the grammar, {what} ({why or 'as ruled'})")

    def pods(**changed):
        return [changed.get(p["metadata"]["name"], p) for p in met()["pods"]]

    def said(**changed):
        return {**met()["said"], **{name.replace("_", "-"): text for name, text in changed.items()}}
    judged(True, "as PR CI 51739735267 met it: one step-down, both kept copies refused, the dashboard's refused")
    judged(True, "the dashboard's kept copy still ready",
           pods=pods(**{"dashboard-new-a": copy("dashboard-new-a", OURS, True)}),
           deployments=[workload("conductor", 2, 1, 0, total=3, strategy=SURGE),
                        workload("dashboard", 2, 1, 1, strategy=NO_SURGE), workload("launcher", 2, 2, 2, strategy=SURGE)])
    # What must stay a fault, each by itself.
    judged(False, "a kept copy silent about its refusal on the connection it has now",
           said=said(conductor_new_b=f"{moved.AGAIN}\n{STANDBY}\n{LOST}\n{CONNECTED}"))
    judged(False, "a kept copy whose refusal was its container's before", said=said(conductor_new_b=f"{LOGIN}\n{moved.AGAIN}"))
    for what, words in (("the bus's line", BUS), ("a standby's word", ASKED)):
        judged(False, f"a store that signs in as itself saying {what} of a refusal on a connection, and none of its login",
               said=said(conductor_new_b=f"{moved.AGAIN}\n{LOST}\n{words}"))
    judged(False, "its step-down saying the cause of a refused subscription",
           said=said(conductor_new_a=f"{LOGIN}\n{CAUSE.replace('login', 'subscriptions')}\n{moved.AGAIN}\n{LOGIN}"))
    a_store_on_a_login_the_broker_knows(holds)
    judged(False, "a standby ready while refused", pods=pods(**{"conductor-new-b": copy("conductor-new-b", OURS, True)}))
    # Each step-down is judged by itself, not counted to one (the decisions
    # log, 2026-12-25, "Part 3a's harness after its second red round", 2):
    # the writer may take its seat again on a server not rolled back yet,
    # and so may the other copy. How many, and after which take, is the
    # watch's to hold (rolls.restarts_as_ruled).
    judged(True, "a second step-down of the writer", pods=pods(**{"conductor-new-a": copy("conductor-new-a", OURS, False, 2, 75)}))
    judged(True, "a second copy stepped down", pods=pods(**{"conductor-new-b": copy("conductor-new-b", OURS, False, 1, 75)}),
           said=said(conductor_new_b=f"{CAUSE}\n{moved.AGAIN}\n{STANDBY}"))
    judged(False, "a second copy restarted with 75, not saying its cause",
           pods=pods(**{"conductor-new-b": copy("conductor-new-b", OURS, False, 1, 75)}))
    judged(False, "a second copy ended with 1", pods=pods(**{"conductor-new-b": copy("conductor-new-b", OURS, False, 1, 1)}),
           said=said(conductor_new_b=f"{CAUSE}\n{moved.AGAIN}\n{STANDBY}"))
    judged(False, "no kept copy stepped down", pods=pods(**{"conductor-new-a": copy("conductor-new-a", OURS, False)}))
    judged(False, "a kept copy ended with 1", pods=pods(**{"conductor-new-a": copy("conductor-new-a", OURS, False, 1, 1)}))
    judged(False, "the step-down not saying its cause", said=said(conductor_new_a=f"{moved.AGAIN}\n{STANDBY}"))
    judged(False, "the published copy not naming the schema", said=said(conductor_old_x="ERROR the key could not be read"))
    judged(False, "the dashboard's kept copy silent", said=said(dashboard_new_a=f"{moved.AGAIN}\n{BUS}\n{LOST}"))
    judged(False, "the dashboard's kept copy restarted",
           pods=pods(**{"dashboard-new-a": copy("dashboard-new-a", OURS, False, 1, 1)}))
    judged(False, "the same state in a rollback on one grammar", across=False)
    judged(False, "the same state for a store that did not move", moved_stores=())
    judged(False, "the same state for a moved store that holds no Lease", leased=())
    # A moved store's readers: held to the bus's own line, never restarted.
    lake = {"deployments": [workload("lake", 2, 1, 0, total=3, strategy=SURGE),
                            workload("lake-reader", 1, 0, 0, strategy=NO_SURGE), workload("conductor", 2, 2, 2, strategy=SURGE),
                            workload("dashboard", 2, 2, 2, strategy=NO_SURGE)],
            "pods": [copy("lake-new-a", OURS, False, 1, 75), copy("lake-new-b", OURS, False), copy("lake-old-x", THEIRS, False, 2, 1),
                     copy("lake-reader-old-x", THEIRS, False, 2, 1), copy("conductor-old-x", THEIRS, True),
                     copy("dashboard-old-x", THEIRS, True)],
            "said": {"lake-new-a": f"{CAUSE}\n{moved.AGAIN}\n{STANDBY}", "lake-new-b": f"{moved.AGAIN}\n{STANDBY}",
                     "lake-old-x": AHEAD, "lake-reader-old-x": AHEAD}}
    judged(True, "the lake's, its one reader replaced and ended on the schema", moved_stores=("lake",), **lake)
    # In ha its writer has two clients: a refused login is read in the whole run, whichever connected since. Every
    # other store's is read since its last connection.
    for want, what, *lines in ((True, "both lost, then refused", LOST, LOST, LOGIN),
                               (True, "one lost and refused, then the other lost", LOST, LOGIN, LOST),
                               (True, "refused, connected, and refused again", LOST, LOGIN, CONNECTED, LOST, LOGIN, LOST),
                               (True, "one refused, then the other connected", LOST, LOGIN, CONNECTED),
                               (True, "one refused, the other lost, then connected again", LOST, LOGIN, LOST, CONNECTED),
                               (True, "the other connected and lost since", LOST, LOGIN, CONNECTED, LOST),
                               (False, "both lost and connected, no refusal said", LOST, LOST, CONNECTED, CONNECTED)):
        judged(want, f"the lake's two clients, {what}", moved_stores=("lake",),
               **{**lake, "said": {**lake["said"], "lake-new-b": "\n".join([moved.AGAIN, CONNECTED, CONNECTED, *lines])}})
    for what, *lines in (("then connected again", LOST, LOGIN, CONNECTED), ("connected again and lost since", LOST, LOGIN, CONNECTED, LOST)):
        judged(False, f"a kept conductor's login refused, {what}",
               said=said(conductor_new_b="\n".join([moved.AGAIN, CONNECTED, *lines])))
    two = {**lake, "deployments": [lake["deployments"][0], workload("lake-reader", 2, 1, 0, strategy=NO_SURGE),
                                   lake["deployments"][2]]}
    reader = copy("lake-reader-new-a", OURS, False)
    judged(True, "the lake's, a kept reader refused on its connection", moved_stores=("lake",),
           **{**two, "pods": lake["pods"] + [reader], "said": {**lake["said"], "lake-reader-new-a": f"{moved.AGAIN}\n{LOGIN}"}})
    judged(False, "the lake's, a kept reader saying only a standby's word", moved_stores=("lake",),
           **{**two, "pods": lake["pods"] + [reader], "said": {**lake["said"], "lake-reader-new-a": f"{moved.AGAIN}\n{STANDBY}"}})
    judged(False, "the lake's, a kept reader restarted", moved_stores=("lake",),
           **{**two, "pods": lake["pods"] + [copy("lake-reader-new-a", OURS, False, 1, 75)],
              "said": {**lake["said"], "lake-reader-new-a": f"{CAUSE}\n{moved.AGAIN}\n{LOGIN}"}})


def a_kept_copys_words_are_read_from_its_last_connection(holds):
    """`rollback_read` keeps, of a kept copy, what its container said before
    it last ended and this run of it from its last connection on."""
    state = met()

    def cluster(args, **_):
        class Done:
            returncode, stderr, stdout = 0, "", ""
        if args[3] == "get":
            Done.stdout = json.dumps({"items": state[args[4]] if args[4] != "statefulsets" else []})
        elif "--previous" in args:
            Done.stdout = CAUSE if args[4] == "conductor-new-a" else ""
        elif args[4].startswith("conductor-new"):
            # Two clients: the second loses its connection once the first's login was refused.
            Done.stdout = "\n".join([LOGIN, CONNECTED, *["INFO earlier"] * 300, LOST, LOGIN, LOST, STANDBY])
        elif args[4] == "dashboard-new-a":
            Done.stdout = f"{LOST}\n{BUS}\n" + "WARN the access records could not be read\n" * 60
        else:
            Done.stdout = AHEAD if args[4] == "conductor-old-x" else ""
        return Done
    _, why, told = rollback_read("ns", "fo", ["config"], OURS, run=cluster, across=True, leased=["conductor"])
    holds(told.get("conductor-new-a") == f"{CAUSE}\n{moved.AGAIN}\n{LOST}\n{LOGIN}\n{LOST}\n{STANDBY}", True,
          "a kept copy's words: before it ended, then this run from its first loss since its last connection on")
    holds(why == [], True, f"the release read so is as ruled, the dashboard's refusal sixty lines back ({why})")
    _, why, _ = rollback_read("ns", "fo", ["config"], OURS, run=cluster, across=True)
    holds(bool(why), True, "and read with no leased store named, it is not")


def the_dashboards_kept_copy_is_held_to_its_refusal_ready_or_not(holds, judge=refused_as_ruled):
    """The kept upgraded copy of a workload that waits on a moved leased
    store: Running, never restarted, saying the refusal on the connection
    it has now, whether it is ready or not (the coordinator and the CTO,
    2026-12-25). Its readiness is not judged: PR CI 51739735267's stayed
    ready for about ten minutes while refused."""
    ready = [workload("conductor", 2, 1, 0, total=3, strategy=SURGE), workload("dashboard", 2, 1, 1, strategy=NO_SURGE),
             workload("launcher", 2, 2, 2, strategy=SURGE)]

    def judged(want, what, copy_now, words=f"{moved.AGAIN}\n{LOST}\n{BUS}"):
        state = met()
        state.update(deployments=ready, said={**state["said"], "dashboard-new-a": words},
                     pods=[copy_now if p["metadata"]["name"] == "dashboard-new-a" else p for p in state["pods"]])
        why = judge(["config"], **state, across=True, leased=("conductor",))
        holds(not why, want, f"the dashboard's kept copy, {what} ({why or 'as ruled'})")
    judged(True, "ready and saying the refusal on the connection it has now", copy("dashboard-new-a", OURS, True))
    judged(False, "ready and silent about the refusal", copy("dashboard-new-a", OURS, True),
           words=f"{moved.AGAIN}\n{BUS}\n{LOST}\nINFO connected")
    judged(False, "ready, its refusal its connection's before", copy("dashboard-new-a", OURS, True),
           words=f"{BUS}\n{moved.AGAIN}\nINFO listening")
    judged(False, "ready and restarted", copy("dashboard-new-a", OURS, True, 1, 1))
    judged(False, "ready and not Running", copy("dashboard-new-a", OURS, True, phase="Pending"))


FULL = "fo-meridian-runtime"


def a_moved_leased_stores_lease_is_nobodys_while_rolled_back(holds, judge=None):
    """Check 2 (the decisions log, 2026-12-25, option A, point 3): across
    the grammar a moved leased store's Lease is held by nobody, no take-over
    is seen or recorded while rolled back, and the kept writer's own raises
    before it gave the Lease up are on a new timeline alone. As PR CI
    51739735267 met it: cd5dd held it at 107, raised to 119 on timeline 5,
    gave it up 47 s into the rollback; nobody since."""
    judge = judge or moved.lease_free
    was, old, other = "conductor-new-a", "conductor-old-x", "conductor-new-b"
    timeline = f"{was}|{moved.ON_A_NEW_TIMELINE}"

    def roll(*held, pods=None):
        seen = {was: {"images": [OURS]}, other: {"images": [OURS]}, old: {"images": [THEIRS]}}
        return {"first": {"at": 100, "holders": {f"{FULL}-conductor": was, f"{FULL}-bor": "bor-old-x"},
                          "rises": {f"{FULL}-conductor": 4}},
                "last": {"rises": {f"{FULL}-conductor": 4 + len([who for who in held if who])}},  # the Lease's own count
                "pods": seen if pods is None else pods,
                "events": [{"at": 105, "what": "holder", "who": f"{FULL}-bor", "held": "bor-old-y"}]
                + [{"at": 147 + 10 * n, "what": "holder", "who": f"{FULL}-conductor", "held": who}
                   for n, who in enumerate(held)]}

    def judged(want, what, holder="", raised=None, watched=None, before=was):
        why = judge("conductor", before, holder, {119: timeline} if raised is None else raised,
                    roll("") if watched is None else watched, OURS, FULL)
        holds(not why, want, f"a moved leased store's Lease while rolled back, {what} ({why or 'nobody holds it, as ruled'})")
    judged(True, "as PR CI 51739735267 met it: given up, the writer's one raise on a new timeline before")
    judged(True, "no raise at all", raised={})
    judged(True, "another store's Lease changing hands beside it")
    # What must stay a fault, each by itself.
    judged(False, "an upgraded copy keeping the Lease past the bound", holder=was, watched=roll())
    judged(False, "the other upgraded copy holding it", holder=other, watched=roll("", other))
    judged(False, "a published copy holding it", holder=old, watched=roll("", old))
    judged(False, "a holder the watch never saw", holder="conductor-new-z")
    # The review's finding 6: a look at the Lease that was not answered is no
    # answer, never "nobody" (None, from `rolls.Rolls.holder`).
    judged(False, "who holds it not known, no look at it answered", holder=None)
    judged(False, "a take seen and given up again, no server of the broker seen rolled back", watched=roll("", other, ""))
    judged(False, "the writer taking it back, then free, the same", watched=roll("", was, ""))
    judged(False, "a take-over recorded by another member, no take of its seen",
           raised={119: timeline, 120: f"{other}|{moved.ON_A_NEW_TIMELINE}"})
    # The review's finding 2, by hand: the writer, refused, steps down; the
    # other copy, still taken by a server not rolled back, takes the free
    # Lease, is refused in turn and steps down. A correct run.
    # Each take's record carries its time (`at_ns`): +3.5 s into the roll.
    took, at = f"{other}|{moved.TAKEN_FREE[0]}|103500000000", "|103500000000"

    def sequence(take, give=None, taker=other, rolled=4, end=8):
        """Looks a second apart: the broker's last server rolled back at
        `rolled`, the writer's Lease free at 2, `taker` holding it from
        `take` to `give`."""
        from rolls_self_test import brokers, pod, watched
        copies = [pod(was), pod(other), pod(old, THEIRS, ready=False)]
        return watched([([*copies, *brokers(min(at, 3) if at < rolled else 3, ready=at >= rolled)],
                         {"conductor": was if at < 2 else taker if take <= at < (give or end) else ""})
                        for at in range(end)])
    judged(True, "finding 2's sequence: the other copy takes before the last server rolled, and steps down",
           watched=sequence(3, 6), raised={119: timeline, 120: took})
    judged(True, "the same, the take seen at the look that saw the last server rolled",
           watched=sequence(4, 6), raised={119: timeline, 120: took})
    judged(True, "the same, the writer itself taking it again", watched=sequence(3, 6, taker=was),
           raised={119: timeline, 120: f"{was}|{moved.TAKEN_FREE[1]}{at}"})
    judged(False, "a take after the last server of the broker was rolled back", watched=sequence(5, 7),
           raised={119: timeline, 120: took})
    judged(False, "a take with the last server never seen rolled", watched=sequence(3, 6, rolled=99),
           raised={119: timeline, 120: took})
    judged(False, "a published member's take before the last server rolled", watched=sequence(3, 6, taker=old),
           raised={119: timeline})
    judged(False, "an allowed take never given up", holder=other, watched=sequence(3), raised={119: timeline, 120: took})
    judged(False, "an allowed take, and a raise recorded by a member that took nothing", watched=sequence(3, 6),
           raised={119: timeline, 120: f"{old}|{moved.TAKEN_FREE[0]}"})
    # The cause of an allowed take's raise is the product's own for a take
    # of a free Lease (the decisions log, 2026-12-25, "the third session's
    # points", 4), read here from the product.
    changes = (pathlib.Path(__file__).resolve().parents[2] / "crates/changes/src/lib.rs").read_text()
    lease = (pathlib.Path(__file__).resolve().parents[2] / "crates/member/src/lease.rs").read_text()
    holds([f'pub const {name}: &str = "{said}";' in changes and f"meridian_changes::{name}" in lease.split(
        "pub fn takeover(&self)")[1].split("\n    }\n")[0] for name, said in zip(("LEASE_RELEASED", "LEASE_FREE"), moved.TAKEN_FREE)]
          == [True, True] and f'pub const DATABASE_TIMELINE: &str = "{moved.ON_A_NEW_TIMELINE}";' in (
              pathlib.Path(__file__).resolve().parents[2] / "crates/changes/src/timeline.rs").read_text(), True,
          f"the causes allowed are the product's words for a take of a released Lease and of a free one "
          f"(crates/changes/src/lib.rs; crates/member/src/lease.rs, `takeover`): {moved.TAKEN_FREE}")
    judged(True, "an allowed take of a Lease its taker never saw held", watched=sequence(3, 6),
           raised={119: timeline, 120: f"{other}|{moved.TAKEN_FREE[1]}{at}"})
    judged(True, "an allowed take, its taker raising again on a new timeline while it held", watched=sequence(3, 6),
           raised={119: timeline, 120: took, 121: f"{other}|{moved.ON_A_NEW_TIMELINE}"})
    for cause in ("the writer's lease lapsed", "the writer started, holding no lease", "the lease was free", ""):
        why = judge("conductor", was, "", {119: timeline, 120: f"{other}|{cause}"}, sequence(3, 6), OURS, FULL)
        holds(len(why) == 1 and "epoch 120 raised by conductor-new-b" in why[0], True,
              f"planted: an allowed take whose raise is recorded as \"{cause or 'no cause'}\" fails: a refused writer "
              f"gives its Lease up, and a take of it is of a free Lease ({why})")
    judged(False, "a take-over recorded by the published copy", raised={120: f"{old}|the lease lapsed"})
    judged(False, "the writer's raise with another cause", raised={119: f"{was}|the lease lapsed"})
    judged(False, "a raise naming no member", raised={119: ""})
    judged(False, "no holder before the rollback", before="")
    # Whom it is asked of: a moved store that steps down, across the grammar.
    leases = {"conductor": (was, 107), "launcher": ("launcher-new-a", 3)}
    holds(moved.held_to_nobody(leases, ["conductor", "bor", "lake"], True) == ["conductor"], True,
          "asked of a moved store whose writer the broker's refusal steps down, by name; never the launcher")
    holds(moved.held_to_nobody(leases, ["conductor", "bor", "lake"], False), False,
          "not asked in a rollback on one grammar: the Lease is kept there (rollout.lease_kept)")
    holds(moved.held_to_nobody({}, ["conductor", "bor", "lake"], True), False, "nor of a store that did not move")
    kept = lease_kept((was, 107), ("", 119), {119: timeline})
    holds(bool(kept), True, f"and on one grammar the same state is the fault it was ({kept})")


def a_held_stores_takeovers_are_read_again_just_before_the_second_upgrade(holds):
    """The review's finding 3, its last part (the decisions log, 2026-12-25,
    "Part 3a's harness after its second red round", 3): no watch runs from
    the rollback's end to the second upgrade's first look, so a take there
    that was given up again is seen by neither. Each one raised the store's
    epoch: its takeover records are read again just before the second
    upgrade begins, and a raise since the rollback's read is a fault,
    naming its epoch, member and cause."""
    from rolls_self_test import Checks
    timeline, released = f"conductor-new-a|{moved.ON_A_NEW_TIMELINE}", "the writer released its lease"
    leases, read = {"conductor": ("conductor-new-a", 107), "launcher": ("launcher-new-a", 3)}, {"conductor": {119: timeline}}

    def judged(want, what, now, read=read, free=("conductor",)):
        s, asked = Checks(), []

        def records(component, above, upto):
            asked.append((component, above, upto))
            return now
        back = moved.none_raised_since(s, list(free), leases, read, records)
        holds(back == list(free) and len(s.checked) == 1 and asked == [(c, leases[c][1], 2 ** 62) for c in free],
              True, f"each store held to nobody is asked once, above the epoch before the rollback, and one check made ({asked})")
        holds(not s.failed(), want, f"a held store's takeovers read again before the second upgrade, {what} "
              f"({s.failed() or s.checked})")
        return " ".join(s.failed())
    judged(True, "the same records as the rollback read", {119: timeline})
    judged(True, "no store held to nobody: nothing asked", {}, free=())
    why = judged(False, "a take between the two, given up again",
                 {119: timeline, 120: f"conductor-new-b|{released}"})
    holds("epoch 120" in why and "conductor-new-b" in why and released in why, True,
          f"and the fault names its epoch, its member and its cause ({why})")
    judged(False, "the first writer raising again on a new timeline", {119: timeline, 121: timeline})
    judged(False, "a raise naming no member", {119: timeline, 120: ""})
    judged(False, "a record the rollback read, gone", {})
    judged(False, "a record the rollback read, changed", {119: f"conductor-new-b|{moved.ON_A_NEW_TIMELINE}"})
    judged(False, "a store whose takeovers the rollback never read", {119: timeline}, read={})
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "failover", "run.py")) as source:
        run = source.read()
    begins = [line for line in run.splitlines() if 'ROLLS.begin(s, "the second upgrade"' in line]
    holds(len(begins) == 1 and "ruled_moved.none_raised_since(s, free, leases, recorded, took_over_records)" in begins[0]
          and "recorded.setdefault(workload, took_over_records(workload, at, 2 ** 62))" in run, True,
          "the run keeps what the rollback read of each store, and reads again in the line that begins the second "
          "upgrade's watch, before its first look and the apply")


def self_test(holds):
    holds(moved.BUS_REFUSED[0] == BROKER_REFUSED, True, "the bus's line of a refused subscription is rollout.py's")
    holds(STANDBY.split("WARN ")[1].split(" connection=")[0] in moved.LOGIN_REFUSED_NOW, True,
          "a standby's own word of a refused ask is one a kept copy is held to")
    a_moved_leased_store_rolled_back_across_the_grammar_serves_nothing(holds)
    a_kept_copys_words_are_read_from_its_last_connection(holds)
    the_dashboards_kept_copy_is_held_to_its_refusal_ready_or_not(holds)
    a_moved_leased_stores_lease_is_nobodys_while_rolled_back(holds)
    a_held_stores_takeovers_are_read_again_just_before_the_second_upgrade(holds)
