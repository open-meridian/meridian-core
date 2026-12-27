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
# And as one is made, by any client of its.
CONNECTED = "event: connected"
# What the bus says, once until a connection is made, of a login a server
# refused: on a connection lost, or at a process's first
# (crates/bus/src/nats/login.rs, `say`).
LOGIN_REFUSED = "the broker refused this member's login"
# Why a writer refused at its login for a lease duration steps down
# (crates/member/src/member/refused.rs, REFUSED_AT_THE_LOGIN).
REFUSED_AT_THE_LOGIN = "the broker refuses this writer's login"
# A standby's own words with no connection (crates/member/src/member/asked.rs).
NO_CONNECTION = "not ready, it has no connection to the broker now"
# Refused at its login it has no connection: the number it says is of the one
# it lost. The refusal ends when a server that knows the login takes it.
AT_THE_LOGIN = "not ready, the broker refuses its login"


# The one store whose writer has two clients in ha (DISCONNECTED says of
# what). Its write-ahead client may connect to a server not yet rolled back
# once its bus's login is refused, and both say the same "event: connected":
# read since the last, a correct step-down showed no refusal (the review of
# 2026-12-27, R5).
TWO_CLIENTS = "lake"


def placed_in_a_roll(readiness, first, settling):
    """A standby's words of its readiness in a roll forward (`rolls.
    of_readiness`), each refused login held as "no connection" is
    (`settling`) but where its log shows the connection lost before the
    roll's `first` look was tried: that one stays a refusal, until every
    server is rolled. A loss is as early as the first word, of those just
    before it on the same connection's number, that says there is none; one
    not placed so is held as one in the roll, so a doubt turns red
    (ruled 2026-12-27, B3 part 3, fix d)."""
    held, lost = [], None
    for at, kind, text, on in readiness:
        if text not in (NO_CONNECTION, AT_THE_LOGIN) or not on:
            lost = None
        elif not lost or lost[1] != on:
            lost = at, on
        before = lost and lost[0] < first
        held.append((at, settling if text == AT_THE_LOGIN and not before else kind, text, on))
    return held


def at_its_first_connection(readiness, log, first, refused, settling):
    """`readiness` of a copy there and not ready at a roll's `first` look
    tried, which said no word of it by then: restarted, it waits for its
    first connection, and says none until it has one. Before its first word
    go its refused logins in `log`, `(when, line)` as the bus says them: one
    from before the look is a refusal, as a connection lost before it is
    (`placed_in_a_roll`), one said in the roll `settling`. A connection made
    ends one only for the next to be a new one."""
    found, stands = [], False
    for at, line in sorted((at, line) for at, line in log if at is not None and (not readiness or at < readiness[0][0])):
        if LOGIN_REFUSED in line and not stands:
            found.append((at, refused if at < first else settling, AT_THE_LOGIN, ""))
        stands = LOGIN_REFUSED in line or stands and CONNECTED not in line
    return found + readiness


def on_its_connection(lines):
    """Those of `lines`, a pod's log in order, after its last DISCONNECTED."""
    return lines[max((at for at, line in enumerate(lines) if DISCONNECTED in line), default=-1) + 1:]


def since_its_connection(lines):
    """Those of `lines`, a pod's log in order, after the last connection any
    client of its made (CONNECTED). A refused login is read here: the bus
    says it once until a connection is made, so another client's loss after
    it ends nothing."""
    return lines[max((at for at, line in enumerate(lines) if CONNECTED in line), default=-1) + 1:]


def said_of_a_login(lines, component):
    """Those of `lines`, one run of a store's container in order, its refused
    login is read in: since its last connection; the whole run, for the lake's
    writer alone (TWO_CLIENTS; ruled 2026-12-27, B3 part 3, fix e)."""
    return lines if component == TWO_CLIENTS else since_its_connection(lines)


def of_a_login(lines, component):
    """What to keep of a pod's log to read its refused login in
    (`said_of_a_login`): from the first loss or refusal said since its last
    connection; of the lake's writer, from the last refusal of its run."""
    last = max((at for at, line in enumerate(lines) if LOGIN_REFUSED in line), default=None)
    if component == TWO_CLIENTS and last is not None:
        return lines[last:]
    since = since_its_connection(lines)
    return since[next((at for at, line in enumerate(since) if DISCONNECTED in line or LOGIN_REFUSED in line), 0):]


def login_refused(said, whole, component):
    """Whether a stepped-down writer's last lines show its login refused
    since its last connection; of the lake's, before its step-down in that
    run (`said_of_a_login`). None where they are not `whole` and do not reach
    back to it."""
    two = component == TWO_CLIENTS
    if two:
        said = said[:next((at for at, line in enumerate(said) if REFUSED_AT_THE_LOGIN in line), None)]
    if any(LOGIN_REFUSED in line for line in said_of_a_login(said, component)):
        return True
    return False if whole or not two and any(CONNECTED in line for line in said) else None
