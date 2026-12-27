"""A frozen holder's requests and its subscription (M5 5.5 and T23; run.py's
node-freeze, the book's writer).

A member frozen while it is subscribed to its writer group keeps its share
of the group's requests until the broker drops its connection. Held here:

- each order the driver sent, from a call's time before the freeze to the
  later of its successor's answer and the broker's drop of it, ends recorded
  or refused. One that ended "not known" is sent again by the driver
  under its own key and settles once. One refused is settled as it is: the
  driver's history says it failed, so it is never sent again;
- one not known whose refusal carried a retry-after figure had recorded
  nothing: that is read before it is sent again (one_outcome.py, promised);
- one entry and one row for each recorded, none for a refused;
- the broker dropped the frozen member's connection, and its subscription as
  the group's owner with it, inside the ping bound (PING_BOUND_S), by the
  broker's own record of the connection;
- the frozen writer's container ended after it woke, and when.

`h` is the harness (run.py's module), as second_database.py has it.
"""

from __future__ import annotations

import calendar
import json
import re
import time
import types

import one_outcome as one

# The broker's, for a client that says nothing (broker-config-bin/src/lib.rs,
# `ping_interval` and `ping_max`; self_test_one_outcome.py holds them equal).
PING_INTERVAL_S, PING_MAX = 2, 2
# When a silent client is dropped, at the latest, from its last word. The
# broker looks at it each interval, and pings it only once it has been silent
# for a whole one: so the first ping leaves inside two intervals. Each look
# after sends one more, and the look that finds PING_MAX unanswered drops it.
PING_BOUND_S = PING_INTERVAL_S * (2 + PING_MAX)
# An owner's subscription: the internal or routed subject's last token.
OWNER = re.compile(r"\.g\d+$")
# A request's subject of any form the contract has (crates/bus/src/bus_tables.rs,
# `owner_form`): its owner's, its readers' or any member's. What a connection
# makes anew ends in none of them: an inbox, an event's, a member's own.
REQUEST = re.compile(r"\.(g\d+|r\d+|any)$")
# The broker's reason for a client that answered no ping.
STALE = "Stale Connection"
OPEN = "/connz?subs=detail&limit=4096"
# The driver's instance that sends each kind of write (run.py's DRIVERS).
DRIVES = {"price": "drive-data", "order": "drive-oms"}


def owner_connections(said, ip, form=OWNER):
    """The connections from `ip` in a /connz answer that hold an owner's
    subscription, or one of `form`: (its id, those subjects)."""
    found = []
    for connection in said.get("connections") or []:
        subjects = sorted(sub.get("subject", "") for sub in connection.get("subscriptions_list_detail") or []
                          if form.search(sub.get("subject", "")))
        if connection.get("ip") == ip and subjects:
            found.append((connection["cid"], subjects))
    return found


def seconds(said):
    """A broker's time, as RFC 3339 in UTC to the nanosecond, in seconds."""
    whole, _, fraction = said.rstrip("Z").partition(".")
    return calendar.timegm(time.strptime(whole, "%Y-%m-%dT%H:%M:%S")) + float(f"0.{fraction or 0}")


def clock_ahead(now, asked_at, answered_at):
    """How far a server's clock is ahead of the harness's, by the time `now`
    its answer names, asked and answered at those times here: none where the
    asking's own time explains the difference."""
    least, most = seconds(now) - answered_at, seconds(now) - asked_at
    return 0.0 if least <= 0 <= most else least


def drop_faults(said, frozen_at):
    """The faults of one connection of the frozen member, by the broker's
    /connz of it alone, open or closed; and how long after the freeze, by
    that broker's clock, it was dropped, None where it was not."""
    found = said.get("connections") or []
    if len(found) != 1:
        return [f"wanted the broker's record of the connection, read {len(found)}"], None
    if not found[0].get("stop"):
        return ["wanted the connection dropped, read it open"], None
    after, reason = seconds(found[0]["stop"]) - frozen_at, found[0].get("reason")
    if after < 0 or reason != STALE:
        return [f"wanted it dropped after the freeze as a {STALE}, read {reason} and read {after:.1f} s"], None
    if after > PING_BOUND_S:
        return [f"wanted it dropped inside {PING_BOUND_S} s, read {after:.1f} s ({reason})"], after
    return [], after


def unsettled(sent, answers):
    """The writes sent whose last word is "not known", or that have none."""
    return sorted(key for key in sent if (answers.get(key) or [(one.UNKNOWN, "-")])[-1][0] == one.UNKNOWN)


def settled(answers):
    """Each write's endings, less each "not known" a later one settled."""
    return {key: [each for each in said[:-1] if each[0] != one.UNKNOWN] + said[-1:] for key, said in answers.items()}


def read(h, server, path):
    status, text = h.monitored(server, [path]).get(path, (0, ""))
    return json.loads(text) if status == 200 else {}


def before(h, component):
    """The frozen member's part before its node is paused. The driver's
    requests are the class's subject, so a writer on the driver's node is
    replaced first, by the standby, which is on another: frozen with it, the
    driver would send nothing."""
    writer = h.writer_pod(component)
    if h.node_of(writer) == h.node_of(h.driver_pod("drive-oms")):
        print(f"  the {component} writer shares the driver's node: its standby takes over first", flush=True)
        h.kubectl("delete", "pod", writer, "--wait=false")
        h.wait_for(f"{component} on another node", lambda: h.members_settled(component)
                   and h.writer_pod(component) not in (writer, "", None), seconds=300)
        writer = h.writer_pod(component)
    ip, node = h.pod_ip(writer), h.node_of(writer)
    held = []
    for server in h.broker_servers():
        asked_at = time.time()
        said = read(h, server, OPEN)
        ahead = clock_ahead(said["now"], asked_at, time.time()) if said else 0.0
        held += [(server, h.node_of(server) == node, ahead, *each) for each in owner_connections(said, ip)]
    return types.SimpleNamespace(held=held, began_at=0.0, frozen_at=0.0, woken_at=0.0)


def after(s, h, asked, writer, took_over_at):
    """Held once the frozen member is back and its successor serves."""
    dropped_at = dropped_in_time(s, h, asked)
    pod = json.loads(h.out("get", "pod", writer, "-o", "json", check=False) or "{}")
    ends = [each["lastState"]["terminated"] for each in pod.get("status", {}).get("containerStatuses", [])
            if (each.get("lastState") or {}).get("terminated")]
    said = [f"{seconds(end['finishedAt']) - asked.woken_at:.0f} s after it woke, exit {end.get('exitCode')}"
            for end in ends if end.get("finishedAt") and seconds(end["finishedAt"]) >= int(asked.woken_at)]
    s.check(bool(said), f"node-freeze: the frozen writer's own end, once awake ({'; '.join(said) or 'none seen'})")
    unanswered = orders_settled(s, h, int((asked.began_at - one.CALL_S) * 1000),
                                int(max(took_over_at, dropped_at) * 1000))
    s.check(bool(unanswered), f"node-freeze: an order sent to the frozen writer's group ended not known, refused by "
            f"no one, and was settled by its re-send ({unanswered} read, wanted 1 or more)")


def dropped_in_time(s, h, asked):
    """The frozen member's connections dropped inside the bound; and when the
    last was, by the harness's clock: the bound's end where it isn't known."""
    ends = [asked.frozen_at + PING_BOUND_S] if not asked.held else []
    s.check(bool(asked.held), f"node-freeze: the writer held an owner's subscription before it froze "
            f"({len(asked.held)} connection(s))")
    for server, frozen_too, ahead, cid, subjects in asked.held:
        if frozen_too:
            # Its own broker server was frozen with it, so no ping of its
            # timed it: nothing this run can say.
            s.note(f"node-freeze: NOT SHOWN: the frozen writer's connection was to {server}, on the same node; the "
                   f"ping bound is not measured by this run")
            ends.append(asked.frozen_at + PING_BOUND_S)
            continue
        faults, took = drop_faults(read(h, server, f"/connz?cid={cid}&state=all"), asked.frozen_at + ahead)
        ends.append(asked.frozen_at + (PING_BOUND_S if took is None else took))
        s.check(not faults, f"node-freeze: the broker dropped the frozen writer, and its share of the group with it, "
                f"inside {PING_BOUND_S} s ({'none' if took is None else f'{took:.1f} s'}; {len(subjects)} subjects; "
                f"{server}{'; ' + '; '.join(faults) if faults else ''})")
    return max(ends)


def orders_settled(s, h, began_ms, until_ms):
    """The orders sent to a frozen writer's group, each ended once; how many
    were not known, with no figure, before any was sent again."""
    return writes_settled(s, h, began_ms, until_ms, ("order",),
                          "node-freeze: every order sent while the writer was frozen")


def writes_settled(s, h, began_ms, until_ms, kinds, what):
    """The writes of `kinds` sent in a window, `what` in words: each not known
    sent again by the driver as it was, then each held to its one ending."""
    def now():
        sent = {key for key in one.sent_between(h.driver_lines("/tmp/sent"), began_ms, until_ms) if key[0] in kinds}
        return sent, one.ended(h.driver_lines("/tmp/ended"))

    def ask():
        open_kinds = {kind for kind, _ in unsettled(*now())}
        for kind in sorted(open_kinds):
            h.kubectl("exec", h.driver_pod(DRIVES[kind]), "-c", "plugin", "--", "sh", "-c",
                      f"echo unsettled > {one.KEYED_ASK}.new && mv {one.KEYED_ASK}.new {one.KEYED_ASK}")
        return not open_kinds

    # Every call's own bound first: from then on each has ended, and the
    # driver sends again none whose promise was not read.
    h.happens(lambda: now()[0] <= set(now()[1]), one.CALL_S + one.READ_EVERY_S, every=one.READ_EVERY_S)
    sent, first = now()
    promises = one.promised(sent, first)
    broken = one.promise_faults(promises, one.held_now(h)) if promises else []
    h.happens(ask, one.KEYED_WITHIN_S, every=one.READ_EVERY_S)
    # Read again while it has a fault, as a move's window is: a row just
    # acknowledged may not be in its table yet.
    for attempt in range(one.READ_TIMES):
        if attempt:
            time.sleep(one.READ_EVERY_S)
        sent, answers = now()
        faults = one.outcome_faults(sent, settled(answers), one.held_now(h), kinds=kinds)
        if not faults:
            break
    faults = broken + faults
    s.check(not faults, f"{what} ended once, those not known sent again as they were, and the rows and entries held "
            f"are those acknowledged, none twice ({one.counted(sent, first, kinds=kinds)} before any was sent again, "
            f"{len(promises)} of them refused with a retry-after figure, so read to hold nothing first"
            f"{'; ' + str(len(faults)) + ' at fault: ' + '; '.join(faults[:5]) if faults else ''})")
    return sum(1 for key in sent if first.get(key, [])[:1] == [(one.UNKNOWN, "-")])
