"""A broker's server lost with writes in flight (M5 T12, over R3 and R4;
run.py's `broker`).

The driver writes on through the class. Held here:

- each price and each order it sent, from just before the cut until the book
  answered and every component below was subscribed again, ends recorded or refused; one that ended "not known" is
  sent again as it was and settles once; the rows and entries held are those
  acknowledged, none twice (frozen_holder.py, writes_settled);
- each component holds, after the cut, every request subject it held before
  it, by the broker's own word: its owner's, its readers' and any member's
  (frozen_holder.py, REQUEST). Its pods are taken together: a reader that
  became the writer holds the writer's as well as its own, and the writer
  that stepped down no longer does. The book and the lake are wanted by name.

The product states no bound for a reconnect. The class's own is asked: in
tolerant the broker's, for every component; in ha the largest of HA, the
lake's. By reading, both ways back fit there: a writer whose connection is
lost keeps its Lease and connects again (5 s for the heartbeat to find the
server silent, 2 s for a dead one tried first), and a standby that must take
the Lease as well is there in 10 to 12 s (crates/member/src/member/asked.rs).

`h` is the harness (run.py's module), as second_database.py has it.
"""

from __future__ import annotations

import json
import re
import time
import types
from concurrent.futures import ThreadPoolExecutor

import frozen_holder as frozen
import one_outcome as one

# How long the driver has, before the cut, to write once to each store.
WRITING_WITHIN_S = 90


def owned(h):
    """Each server's answer now, in the order they came: when, and the
    request subjects each component holds there; None where it gave none."""
    pods = json.loads(h.out("get", "pods", "-l", f"app.kubernetes.io/instance={h.RELEASE}", "-o", "json",
                            check=False) or "{}").get("items", [])
    names = {}
    for pod in pods:
        labels, ip = pod["metadata"].get("labels") or {}, (pod.get("status") or {}).get("podIP")
        if ip:
            names[ip] = labels.get("meridian.dev/component") or labels.get("meridian.dev/instance") or ip

    def ask(server):
        said = frozen.read(h, server, frozen.OPEN)
        answered_at, held = time.time(), {}
        for ip, name in names.items():
            for _, subjects in frozen.owner_connections(said, ip, frozen.REQUEST):
                held.setdefault(name, set()).update(subjects)
        return answered_at, held if said else None
    servers = h.broker_servers()
    # At once: a server going down may keep its reader waiting.
    with ThreadPoolExecutor(max(1, len(servers))) as each:
        return sorted(each.map(ask, servers), key=lambda answer: answer[0])


def together(answers):
    """What the servers' answers hold between them, by component."""
    held = {}
    for _, said in answers:
        for name, subjects in (said or {}).items():
            held.setdefault(name, set()).update(subjects)
    return held


def before(s, h):
    """What the cut must not lose, and the driver writing to both stores."""
    answers = owned(h)
    held = together(answers)
    owners = {name for name, subjects in held.items() if any(map(frozen.OWNER.search, subjects))}
    s.check({"bor", "lake"} <= owners and all(said is not None for _, said in answers),
            f"broker: every server says which request subscriptions it has before the cut, an owner's of the book "
            f"and of the lake among them ({'owners: ' + ', '.join(sorted(owners)) if owners else 'no owner'}; "
            f"{', '.join(f'{name} {len(held[name])}' for name in sorted(held)) or 'none'})")
    began_ms = int(time.time() * 1000)

    def written():
        sent = one.sent_between(h.driver_lines("/tmp/sent"), began_ms, 2**62)
        return {kind for kind, _ in sent & set(one.ended(h.driver_lines("/tmp/ended")))} >= {"price", "order"}
    if h.DRIVEN:
        h.happens(written, WRITING_WITHIN_S, every=0.5)
    return types.SimpleNamespace(held=held, began_ms=began_ms)


def subscribed_again(s, h, asked, began):
    """Each component's subjects held again, by when from the cut. Says when
    the last was, or the time now where one is not."""
    bound = h.TOLERANT_BROKER if h.PROFILE == "tolerant" else max(h.HA.values())
    took, now = {}, {}

    def back():
        now.clear()
        for answered_at, said in owned(h):
            for name, subjects in (said or {}).items():
                now.setdefault(name, set()).update(subjects)
            for name, subjects in asked.held.items():
                if name not in took and subjects <= now.get(name, set()):
                    took[name] = answered_at - began
        return len(took) == len(asked.held)
    h.happens(back, max(1.0, bound + 30 - (time.time() - began)), every=0.5)
    faults = []
    for name, subjects in sorted(asked.held.items()):
        h.figure("broker: a component's subscriptions back", component=name, seconds=took.get(name), bound=bound)
        if name not in took:
            faults.append(f"{name}: wanted {', '.join(sorted(subjects - now.get(name, set()))[:3])}, "
                          f"read it held by none")
        elif took[name] > bound:
            faults.append(f"{name}: wanted it inside {bound} s, read it back later")
    s.check(not faults, f"broker: each component that held request subscriptions before the cut holds the same "
            f"again inside {bound} s, itself or its successor ({', '.join(sorted(asked.held)) or 'none'}"
            f"{'; ' + '; '.join(faults) if faults else ''})")
    return began + max(took.values()) if took and len(took) == len(asked.held) else time.time()


def writes_ended(s, h, asked, until):
    """The driver's writes from before the cut to `until`, once settled."""
    if h.DRIVEN:
        frozen.writes_settled(s, h, asked.began_ms, int(until * 1000), ("price", "order"),
                              "broker: every price and order sent from before the cut until the book "
                              "answered and every component was subscribed again")


# ── What the broker says of it (broker-crash-loop; the restarts' bound spec, T12) ──

# Its words (crates/broker-config-bin/src/supervise.rs), and how long the
# next report and its reading are waited for: a report every 20 s, by a
# server just started again.
SUPERVISED = re.compile(r"supervised restarts since this container started: (\d+)")
REPORTED_WITHIN_S = 90


def reported(h):
    """Each server of the broker in the conductor's answer, as the
    deployment admin's `read_resilience` has it, by pod: the supervised
    restarts its words say, and the cluster's own count beside them."""
    dash = h.Dashboard()
    try:
        dash.connect()
        members = dash.call("dashboard__read_resilience", {}).get("members") or []
    finally:
        dash.close()
    said = {}
    for member in members:
        words = SUPERVISED.search(member.get("detail") or "")
        if member.get("component") == "broker" and words:
            said[member.get("member")] = (int(words.group(1)), member.get("restarts"))
    return said


def restarts_named_apart(s, h, before, crashed):
    """After the crashes (`crashed`, by pod): each server killed says so
    many more supervised restarts than `before` it, and beside them, never
    added, the cluster's own count of its pod's restarts."""
    last = {}

    def right():
        try:
            last.update(reported(h))
        except SystemExit as unanswered:
            last["unanswered"] = str(unanswered)[:200]
            return False
        return all(pod in last and last[pod][0] == before.get(pod, (0, 0))[0] + crashes
                   and last[pod][1] == h.restarts(pod) for pod, crashes in crashed.items())
    held = h.happens(right, REPORTED_WITHIN_S, every=5)
    s.check(held, f"broker-crash-loop: within {REPORTED_WITHIN_S}s the broker's report says its supervised "
            f"restarts, and the cluster's own count apart from them (crashed {crashed}; supervised and the "
            f"cluster's before {before}, after {last})")
