"""The cases of a leased store the broker refuses at its login, on no
connection (the decisions log, 2026-12-26, batch 1226y, point 1): what the
watch makes of its standby's word (rolls.py). Run by `rollout.py
--self-test`, beside rolls_self_test.py, which is at its size."""

import rolls
from rolls_self_test import OURS, word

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


def self_test(holds):
    a_refused_login_is_a_refusal_until_every_server_is_rolled(holds)
    a_refused_login_is_no_spell_on_a_connection(holds)
