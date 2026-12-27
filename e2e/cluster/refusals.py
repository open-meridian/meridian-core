"""What the broker's refusal of a member reads as in its log: of what it
asks on a connection, or of its login, on none (the decisions log,
2026-12-26, batch 1226y, point 1). For rolls.py, moved.py, rollout.py and
broker_logins.py; it imports none of them."""

# What a broker client says as its connection is lost: a refusal said before
# the pod's last is of an earlier connection, and no reason (the review of
# PR 254's merge, F4). Not "event: connected": in ha the lake's writer, of
# either release, opens a second client for its write-ahead stream once it
# has subscribed (crates/lake-bin/src/main.rs, write_ahead_on), which says
# its own, and a refusal just before it was read as an earlier connection's
# (the review of 2026-12-23, F7). Either client's loss ends the refusal:
# that can turn a run red, never green.
DISCONNECTED = "event: disconnected"
# What the bus says, once until a connection is made, of a login a server
# refused: on a connection lost, or at a process's first
# (crates/bus/src/nats/login.rs, `say`).
LOGIN_REFUSED = "the broker refused this member's login"
# Why a writer refused at its login for a lease duration steps down
# (crates/member/src/member/refused.rs, REFUSED_AT_THE_LOGIN).
REFUSED_AT_THE_LOGIN = "the broker refuses this writer's login"


def on_its_connection(lines):
    """Those of `lines`, a pod's log in order, after its last DISCONNECTED:
    on the connection it has now, or since it lost its last."""
    return lines[max((at for at, line in enumerate(lines) if DISCONNECTED in line), default=-1) + 1:]


def login_refused(said, whole):
    """Whether a stepped-down writer's last lines show its login refused
    since its last connection. None where they are not `whole` and do not
    reach back to that connection's loss."""
    if any(LOGIN_REFUSED in line for line in on_its_connection(said)):
        return True
    return False if whole or any(DISCONNECTED in line for line in said) else None
