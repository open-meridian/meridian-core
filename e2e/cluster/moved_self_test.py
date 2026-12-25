"""moved.py's own tests, and `rollout.refused_as_ruled`'s for a leased store
whose schema moved, rolled back across the bus's grammar change: the state
PR CI 51739735267 met (the decisions log, 2026-12-25), and each state that
must stay a fault. Run by `rollout.py --self-test`."""

import json

import moved
from rollout import (BROKER_REFUSED, DISCONNECTED, NO_SURGE, SCHEMA_AHEAD, SURGE, deployment, refused_as_ruled,
                     rollback_read)

OURS, THEIRS = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:6bd95d0"
AHEAD = f"ERROR the configuration store's database is at schema version 46, which is {SCHEMA_AHEAD} (44)"
CAUSE = 'ERROR stepping down: this member no longer writes why="the broker refuses this writer\'s subscriptions"'
BUS = f'ERROR meridian_bus::nats::refused: {BROKER_REFUSED} error=Permissions Violation'
STANDBY = "WARN a standby: not ready, the broker refused its ask on this connection connection=78"
LOST = f"INFO async_nats: {DISCONNECTED}"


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
            "said": {"conductor-new-a": f"{BUS}\n{CAUSE}\n{moved.AGAIN}\n{LOST}\n{BUS}\n{STANDBY}",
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
           said=said(conductor_new_b=f"{moved.AGAIN}\n{STANDBY}\n{LOST}\nINFO connected"))
    judged(False, "a kept copy whose refusal was its container's before", said=said(conductor_new_b=f"{BUS}\n{moved.AGAIN}"))
    judged(False, "a standby ready while refused", pods=pods(**{"conductor-new-b": copy("conductor-new-b", OURS, True)}))
    judged(False, "a second step-down of the writer", pods=pods(**{"conductor-new-a": copy("conductor-new-a", OURS, False, 2, 75)}))
    judged(False, "a second copy stepped down", pods=pods(**{"conductor-new-b": copy("conductor-new-b", OURS, False, 1, 75)}),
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
    two = {**lake, "deployments": [lake["deployments"][0], workload("lake-reader", 2, 1, 0, strategy=NO_SURGE),
                                   lake["deployments"][2]]}
    reader = copy("lake-reader-new-a", OURS, False)
    judged(True, "the lake's, a kept reader refused on its connection", moved_stores=("lake",),
           **{**two, "pods": lake["pods"] + [reader], "said": {**lake["said"], "lake-reader-new-a": f"{moved.AGAIN}\n{BUS}"}})
    judged(False, "the lake's, a kept reader saying only a standby's word", moved_stores=("lake",),
           **{**two, "pods": lake["pods"] + [reader], "said": {**lake["said"], "lake-reader-new-a": f"{moved.AGAIN}\n{STANDBY}"}})
    judged(False, "the lake's, a kept reader restarted", moved_stores=("lake",),
           **{**two, "pods": lake["pods"] + [copy("lake-reader-new-a", OURS, False, 1, 75)],
              "said": {**lake["said"], "lake-reader-new-a": f"{CAUSE}\n{moved.AGAIN}\n{BUS}"}})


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
            Done.stdout = f"{BUS}\nINFO earlier\n{LOST}\nINFO connected\n{STANDBY}"
        elif args[4] == "dashboard-new-a":
            Done.stdout = f"{LOST}\n{BUS}\n" + "WARN the access records could not be read\n" * 60
        else:
            Done.stdout = AHEAD if args[4] == "conductor-old-x" else ""
        return Done
    _, why, told = rollback_read("ns", "fo", ["config"], OURS, run=cluster, across=True, leased=["conductor"])
    holds(told.get("conductor-new-a") == f"{CAUSE}\n{moved.AGAIN}\n{LOST}\nINFO connected\n{STANDBY}", True,
          "a kept copy's words: before it ended, then this run from its last connection on")
    holds(why == [], True, f"the release read so is as ruled, the dashboard's refusal sixty lines back ({why})")
    _, why, _ = rollback_read("ns", "fo", ["config"], OURS, run=cluster, across=True)
    holds(bool(why), True, "and read with no leased store named, it is not")


def self_test(holds):
    holds(moved.BUS_REFUSED[0] == BROKER_REFUSED, True, "the bus's line of a refused subscription is rollout.py's")
    holds(STANDBY.split("WARN ")[1].split(" connection=")[0] in moved.REFUSED_NOW, True,
          "a standby's own word of a refused ask is one a kept copy is held to")
    a_moved_leased_store_rolled_back_across_the_grammar_serves_nothing(holds)
    a_kept_copys_words_are_read_from_its_last_connection(holds)
