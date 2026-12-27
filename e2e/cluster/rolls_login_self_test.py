"""The cases of a leased store the broker refuses at its login, on no
connection (the decisions log, 2026-12-26, batch 1226y, point 1): what the
watch makes of its standby's word (rolls.py). Run by `rollout.py
--self-test`, beside rolls_self_test.py, which is at its size."""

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
            ("conductor", "instrument"), OURS, FULL, across=True)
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
    holds(rolls.login_refused([REFUSAL], whole=False) is None, True, "lines not reaching the last connection show nothing")


def self_test(holds):
    a_step_down_says_the_refusal_of_its_own_store(holds)
    a_refused_login_is_a_refusal_until_every_server_is_rolled(holds)
    a_refused_login_is_no_spell_on_a_connection(holds)
