"""The cases of a leased store the broker refuses at its login, on no
connection (the decisions log, 2026-12-26, batch 1226y, point 1): what the
watch makes of its standby's word (rolls.py). Run by `rollout.py
--self-test`, beside rolls_self_test.py, which is at its size."""

from unittest import mock

import refusals
import rolls
from rolls_self_test import CAUSE, FULL, OURS, REFUSAL, STEPPED, brokers, word

LOGIN = "not ready, the broker refuses its login"
LOST = "not ready, it has no connection to the broker now"
ASK = "not ready, the broker refused its ask on this connection"
FIRST = "not ready, nothing asked yet on this connection"
READY = "ready, it could take the lease"


def a_refused_login_is_a_refusal_until_every_server_is_rolled(holds):
    holds((rolls.meant(LOGIN), rolls.meant(LOST)) == (rolls.REFUSED, rolls.SETTLING), True,
          "a standby refused at its login is refused; one with no connection still settles")

    def held(rolled, *said, end=60):
        epoch = rolls.said_at(word(0, READY))
        return rolls.held_up(rolls.of_readiness(rolls.words([word(*one) for one in said])), epoch + 10, epoch + end,
                             epoch + rolled)[0]
    # Its number is that of the connection it lost, so the loss and the refusal are two runs on one connection.
    refused = (1, READY, 1), (10, LOST, 1), (11, LOGIN, 1)
    holds(held(55, *refused) == [], True, "refused at its login until 5 s after the last server: no fault")
    late = held(50, *refused)
    holds(len(late) == 1 and "refused 10.0s after every server of the broker was rolled, past 7s" in late[0], True,
          f"planted: refused at its login 10 s after the last server fails ({late})")
    silent = held(55, *refused[:2])
    holds(len(silent) == 1 and LOST in silent[0] and "past 22s" in silent[0], True,
          f"planted: one with no connection that says no refusal is held to its settling still ({silent})")
    again = held(12, *refused, (14, FIRST, 2), end=37)
    holds(len(again) == 1 and FIRST in again[0] and "lasted 23.0s, past 22s" in again[0], True,
          f"planted: the connection made after it is held to its own settling ({again})")


def a_refused_login_is_no_spell_on_a_connection(holds):
    def longest(*said):
        return rolls.longest_refused({"standby": {"bor-a": [word(*one) for one in said]},
                                      "pods": {"bor-a": {"component": "bor", "images": [OURS]}}}, ["bor"], OURS)
    holds(longest((1, LOGIN, 1), (31, FIRST, 2)) == (None, 0), True, "a login refused for 30 s is no time taken to move")
    holds(longest((1, ASK, 1), (5, LOGIN, 1), (31, FIRST, 2)) == (None, 0), True,
          "nor is a refused ask whose connection was lost and whose login was then refused")
    holds(longest((1, ASK, 1), (9, FIRST, 2), (12, LOGIN, 2), (40, FIRST, 3))[1] == 1, True, "the spell before it is kept")


def in_a_roll_forward_a_login_refused_is_held_by_when_its_connection_was_lost(holds):
    """`slow_to_be_ready`, the roll's first look at 0: lost in the roll, as
    "no connection" is held; refused at the first look, until every server
    is rolled; a loss not placed, as one in the roll. One restarted and at
    its first connection says no standby word: timed from the first look, by
    the bus's own line of its refused login (`log`)."""
    who, zero = "conductor-new-b", rolls.said_at(word(0, READY))

    def slow(*said, ready, rolled=48, tried=0, log=()):
        # Ready at the first look where its last word before it says so, and seen not ready since.
        there = [one[1] for one in said if one[0] < 0][-1:] == [READY]
        pods = {who: {"component": "conductor", "images": [OURS], "ready": there}}
        events = [{"at": zero + at, "what": what, "who": who, "going": False}
                  for at, what in [(14, "not ready")] * there + [(ready, "ready")]]
        lines = [word(*one) if len(one) == 3 else word(*one).split(" connection=")[0] for one in said]
        roll = {"tried": zero + tried, "first": {"at": zero, "pods": pods, "holders": {}}, "last": {"at": zero + 90}, "pods": pods,
                "standby": {who: lines}, "events": events,
                "words": {who: [("u1", "conductor", f"{word(at, READY).split(' ')[0]} {what}") for at, what in log]}}
        with mock.patch.object(rolls, "brokers_rolled", lambda *_, **__: (zero + rolled, zero + rolled, [])), \
                mock.patch.object(rolls, "counted_at", lambda *_: None), mock.patch.object(rolls, "holder_at", lambda *_: ""):
            return rolls.slow_to_be_ready(roll, ("conductor",), OURS, FULL, nobody=("conductor",))[0]

    def back(at):
        return (at, FIRST, 4), (at + 1, READY, 4)
    was = (-60, FIRST, 3), (-59, READY, 3)
    lost = *was, (10, LOST, 3), (11, LOGIN, 3)
    holds(slow(*lost, *back(30), ready=33) == [], True, "lost in this roll and refused for 20 s in all: no fault")
    # Conductor 7kz49 of the recorded ha run, 2026-12-27: lost at 06:06:13, the first look 06:16:34, connected at +34.5 s.
    kept = (-625, READY, 3), (-621, LOST, 3), (-620, LOGIN, 3), (34.5, FIRST, 4), (35, READY, 4)
    holds(slow(*kept, ready=39) == [], True, "refused since before the first look, connected before the last server: no fault")
    holds(slow((-620, LOGIN, 3), *back(34), ready=39) == [], True, "nor where the lines read begin with the refusal")
    again = (-90, LOST, 1), (-89, LOGIN, 1), (-60, FIRST, 1), (-59, READY, 1), (10, LOST, 1), (11, LOGIN, 1)
    for what, wanted, faults in (
            ("lost in this roll and refused for 30 s in all", "past 22s", slow(*lost, *back(40), ready=43)),
            ("refused at the first look and 12 s after the last server", "past 7s", slow(*kept[:3], *back(60), ready=63)),
            ("said ready before the first look and refused after, its loss not said", "past 22s",
             slow(*was, (2, LOGIN, 3), *back(40), ready=43)),
            ("a refusal of no numbered connection", "past 22s", slow((-9, LOGIN), *back(40), ready=43)),
            ("lost between the first look tried and the one answered", "past 22s",
             slow(*was, (-3, LOST, 3), (-2, LOGIN, 3), *back(40), ready=43, tried=-5)),
            ("a number used again by a container restarted since", "past 22s", slow(*again, *back(40), ready=43))):
        holds(len(faults) == 1 and wanted in faults[0], True, f"planted: {what} fails ({faults})")
    refused, connected = "ERROR meridian_bus::nats::login: the broker refused this member's login", "INFO async_nats: event: connected"
    holds(slow(*back(34), ready=39, log=[(-300, refused), (33.5, connected)]) == [], True,
          "restarted before the first look, refused at its first login until a server took it: no fault")
    holds(slow(*back(20), ready=23, log=[(2, refused), (19.5, connected)]) == [], True,
          "nor one whose first login was refused in this roll, for 18 s")
    for what, wanted, faults in (
            ("its first word 120 s after the last server", "refused 120.0s after every server of the broker was rolled, past 7s",
             slow(*back(168), ready=171, log=[(-300, refused)])),
            ("no refused login in its log", "no word of its readiness for 34.0s, past 15s", slow(*back(34), ready=39)),
            ("its first login refused in this roll, for 30 s", "past 22s", slow(*back(32), ready=35, log=[(2, refused)])),
            ("a login taken since, and one refused in this roll", "past 22s",
             slow(*back(40), ready=43, log=[(-300, refused), (-200, connected), (3, refused)]))):
        holds(len(faults) == 1 and wanted in faults[0], True, f"planted: at its first connection, {what} fails ({faults})")
    watch = rolls.Watch("ns", "fo", run=lambda *a, **k: mock.Mock(returncode=1, stdout="", stderr=""), clock=iter((5, 6)).__next__)
    looks = [watch.look(), watch.look()]
    holds((looks, watch.roll.get("tried")) == ([False, False], 5), True, "the first look tried is the one timed, answered or not")


def a_step_down_says_the_refusal_of_its_own_store(holds):
    """`restarts_as_ruled`, of one exit of a writer that held its Lease."""
    login = CAUSE.replace("subscriptions", "login")
    lost, refused = "INFO async_nats: event: disconnected", "ERROR meridian_bus::nats::login: the broker refused this member's login"

    def judged(component, *said, exit_=75):
        who = f"{component}-new-w"
        event = {"what": "restarted", "runtime": True, "who": who, "container": component, "by": 1, "exit": exit_,
                 "at": 20, "after": 19, "count": 1, "said": list(said)}
        pods = {name["metadata"]["name"]: {"component": "broker", "images": [OURS]} for name in brokers()}
        return rolls.restarts_as_ruled(
            {"looks": 2, "events": [event], "pods": {who: {"component": component, "images": [OURS]}},
             "first": {"pods": pods, "holders": {f"{FULL}-{component}": who}, "at": 1}},
            ("conductor", "instrument", "lake"), OURS, FULL, across=True)
    faults, allowed = judged("conductor", lost, refused, login)
    holds(faults == [] and "shown of its login" in allowed[0], True, f"a refused login's step-down passes ({faults})")
    holds(judged("instrument", *STEPPED)[0] == [], True, "a store refused on its connections steps down as before")
    for what, component, said in (("no refused login in its log", "conductor", [login]),
                                  ("a login taken again since", "conductor", [lost, refused, "INFO async_nats: event: connected", login]),
                                  ("the other cause", "conductor", [lost, refused, CAUSE]),
                                  ("a refusal on its connections alone", "conductor", [*STEPPED[:-1], login]),
                                  ("a login's words", "instrument", [lost, refused, login]),
                                  ("a login's refusal and its own cause", "instrument", [lost, refused, CAUSE])):
        holds(len(judged(component, *said)[0]) == 1, True, f"planted: the {component}'s step-down with {what} fails")
    holds(len(judged("conductor", lost, refused, login, exit_=1)[0]) == 1, True, "planted: any other exit fails")
    connected = "INFO async_nats: event: connected"
    holds(judged("conductor", lost, refused, lost, login)[0] == [], True, "its second client's loss ends no refusal")
    holds(len(judged("conductor", lost, refused, connected, lost, login)[0]) == 1, True,
          "planted: a login refused before its last connection was made fails")
    holds(rolls.login_refused([REFUSAL], False, "conductor") is None, True, "lines not reaching the last connection show nothing")
    # In ha the lake's writer opens a second client, whose connection says nothing of the first's refused login.
    holds(judged("lake", lost, refused, connected, lost, login)[0] == [], True,
          "the lake's step-down passes where its second client connected after its login was refused")
    for what, said in (("no refused login in its run", [lost, connected, login]),
                       ("a login refused after it alone", [connected, login, lost, refused]),
                       ("the other cause", [lost, refused, connected, CAUSE])):
        holds(len(judged("lake", *said)[0]) == 1, True, f"planted: the lake's step-down with {what} fails")
    holds(rolls.login_refused([connected, login], False, "lake") is None, True, "lines short of the lake's whole run show nothing")
    run = [connected, lost, refused, connected, *["INFO later"] * 300, lost]
    holds((refusals.of_a_login(run, "lake")[0], refusals.of_a_login(run, "conductor")) == (refused, [lost]), True,
          "of the lake's run its last refused login on is kept; of another store's, what follows its last connection")


def self_test(holds):
    a_step_down_says_the_refusal_of_its_own_store(holds)
    a_refused_login_is_a_refusal_until_every_server_is_rolled(holds)
    a_refused_login_is_no_spell_on_a_connection(holds)
    in_a_roll_forward_a_login_refused_is_held_by_when_its_connection_was_lost(holds)
