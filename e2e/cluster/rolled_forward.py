"""An upgrade as it went forward: when each pod turned ready, and the stop
for serving as callers met it."""

import calendar
import re
import time


def ready_at(pod):
    """When a pod (as the API answers it) last turned Ready, in unix
    seconds, or None while it is not."""
    for c in pod.get("status", {}).get("conditions") or []:
        if c.get("type") == "Ready" and c.get("status") == "True" and c.get("lastTransitionTime"):
            return calendar.timegm(time.strptime(c["lastTransitionTime"], "%Y-%m-%dT%H:%M:%SZ"))
    return None


def taken_at(event):
    """When a Lease passed to its holder, of the event that saw it: the
    Lease's own `acquireTime`, where it lies after the look before and no
    later than the look that saw it; that look's own time where it gives
    none, or one outside them."""
    stamp = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z", event.get("acquired") or "")
    if not stamp:
        return event["at"]
    taken = calendar.timegm(time.strptime(stamp[1], "%Y-%m-%dT%H:%M:%S")) + float(stamp[2] or 0)
    return taken if event["after"] < taken <= event["at"] else event["at"]


def longest_run(times_ms, apart_ms):
    """The longest run of `times_ms`, each within `apart_ms` of the one
    before: (when it began, when it ended, how many runs there are), or
    (None, None, 0) for no times."""
    best, runs, began, last = (None, None), 0, None, None
    for at in sorted(times_ms):
        if last is None or at - last > apart_ms:
            runs, began = runs + 1, at
        last = at
        if best[0] is None or at - began > best[1] - best[0]:
            best = (began, at)
    return best[0], best[1], runs


def rolled_forward(began, servers, members, unanswered, apart_ms=5000):
    """An upgrade as it went forward, for the job's log, each time counted
    in seconds from `began`, the upgrade's start (unix seconds): when the
    broker's last server turned ready, as the pods now there say (`servers`);
    when each member did (`members`: each component and its pods); and the
    stop for serving as callers met it (`unanswered`: each kind of write,
    the component serving it, and the unix ms of each write not answered
    since `began`), its longest run. PR 247: new members were ready only
    once the broker's servers were this release's too, so the stop ends at
    the first member ready and not at the first seat taken (M2 2.5).
    Returned as (the lines, the same as a figure)."""
    def since(at):
        return "not ready" if at is None else ("ready since before the upgrade began" if at < began
                                               else f"ready +{round(at - began)}s")

    def named(pods):
        return ", ".join(f"{p['metadata']['name']} {since(ready_at(p))}" for p in pods) or "no pod running"

    lines, measured = [], {}
    rolled = [ready_at(p) for p in servers]
    if servers and None not in rolled:
        measured["broker_last_server_ready_s"] = round(max(rolled) - began)
        last = f"its last server ready +{measured['broker_last_server_ready_s']}s after the upgrade began"
    else:
        last = "not every server is ready"
    lines.append(f"the broker: {last} ({named(servers)})")
    for component, pods in members:
        turned = [at for at in map(ready_at, pods) if at is not None and at >= began]
        if turned:
            measured[f"{component}_first_ready_s"] = round(min(turned) - began)
        lines.append(f"{component}: {named(pods)}")
    for kind, component, times_ms in unanswered:
        first, last, runs = longest_run(times_ms, apart_ms)
        if first is None:
            lines.append(f"the stop for serving, {kind} ({component}): every write was answered")
            measured[f"{component}_stop_s"] = 0
            continue
        measured[f"{component}_stop_s"] = round((last - first) / 1000, 1)
        lines.append(f"the stop for serving, {kind} ({component}): writes not answered from "
                     f"+{round(first / 1000 - began)}s to +{round(last / 1000 - began)}s, "
                     f"{measured[f'{component}_stop_s']}s, the longest of {runs} run(s) and "
                     f"{len(times_ms)} write(s) not answered")
    return lines, measured
