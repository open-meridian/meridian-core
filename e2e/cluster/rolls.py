"""A roll of a release watched while it runs: each pod's Ready transitions,
each Lease's holder, each container that restarted and how it ended, and
what a pod said last before its Deployment deleted it. A roll replaces the
pods, and their words and their history go with them: what stalled PR
254's ha rollback and second upgrade (run 51472980591) was read from twelve
lines a pod, and three questions stayed open for want of the rest.

And what a watched roll is held to (the decisions log, 2026-12-23, "A
leased component's roll across a grammar change"):

- an upgrade restarts no container, and no standby of this checkout's
  release turns not ready while a pod of the published one holds its Lease
  (`restarts_as_ruled`, `unready_beside_a_published_holder`) unless its
  log says why it could not take the seat: a standby is ready exactly when
  it could, answered or not (the third round of 2026-12-23);
- a rollback across the bus's grammar change restarts nothing either, but
  one thing. The writer of this checkout's release that a store's
  Deployment kept is refused its subscriptions by the rolled-back broker,
  makes its connection again after one lease duration and, refused there
  too, gives its Lease up and ends with exit 75 (STEPPED_DOWN), saying
  REFUSED_BY_THE_BROKER (M2 4.1.2). That one exit,
  on that pod, once, is allowed; any other restart is a fault, there and
  everywhere else;
- and then a pod of the published release holds the store's Lease
  (`seats_passed`).

Which pod a Deployment's roll deletes first is the ReplicaSet controller's
to pick, and the old writer kept is the case that stalled. So before each
roll the Lease's holder is given a pod deletion cost above its standby's
(`steered`; DELETION_COST). Kubernetes' documentation (Concepts, ReplicaSet,
"Pod deletion cost", read 2026-12-23): on a scale down pending pods go
first, then "the pod with the lower value will come first"; the implicit
value is 0; "this is honored on a best-effort basis, so it does not offer
any guarantees on pod deletion order". So it is a preference, and the log
says which pod went first (`went_first`).

Shared with e2e/failover/run.py, whose ha upgrade run watches each of its
three rolls (`Rolls`).
`rollout.py --self-test` holds the judgments to cases, no cluster
(rolls_self_test.py).
"""

import json
import re
import subprocess
import threading
import time

DELETION_COST = "controller.kubernetes.io/pod-deletion-cost"
# Above the implicit 0 of the standby beside it: the standby comes first.
KEPT_COST = "1000"
# How a member that stepped down ends (crates/member/src/member.rs,
# STEPPED_DOWN), and the cause a writer the broker refuses gives
# (crates/member/src/member/refused.rs, REFUSED_BY_THE_BROKER).
STEPPED_DOWN = 75
REFUSED_BY_THE_BROKER = "the broker refuses this writer's subscriptions"
# The containers a roll is held to restarting none of: the runtime's, of
# either release (as e2e/cluster/run.py's upgrade holds them).
RUNTIME = "meridian-runtime"
# What a standby's log says of its readiness, after its level and target,
# and the reasons it gives for not being ready, each with its connection's
# number after (crates/member/src/member/asked.rs). Said once each time the
# reason or the connection changes; nothing is said before its first ask
# returns, when it has never been ready.
STANDBY = "a standby: "
NOT_READY = ("the broker refused its ask on this connection",
             "nothing asked yet on this connection",
             "it has no connection to the broker now",
             "the broker does not hold its change log's tail yet")


def seen(pod):
    """What a roll keeps of a pod as the API answers it."""
    meta, status = pod["metadata"], pod.get("status", {})
    spec = pod.get("spec", {}).get("initContainers", []) + pod.get("spec", {}).get("containers", [])
    statuses = (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or [])
    return {"component": meta.get("labels", {}).get("meridian.dev/component", ""),
            "images": sorted({c.get("image", "") for c in spec}),
            "runtime": sorted(c["name"] for c in spec if RUNTIME in c.get("image", "")),
            "ready": any(c.get("type") == "Ready" and c.get("status") == "True"
                         for c in status.get("conditions") or []),
            "going": bool(meta.get("deletionTimestamp")),
            "runs": {c["name"]: (c.get("restartCount", 0),
                                 ((c.get("lastState") or {}).get("terminated") or {}).get("exitCode"))
                     for c in statuses}}


def look(pods, leases, at):
    """One look at a release: its pods (`seen`) and who holds each Lease,
    by the Lease's name, from both as the API answers them. The holder is a
    process: its pod's name, then `_` and its start."""
    return {"at": at, "pods": {p["metadata"]["name"]: seen(p) for p in pods},
            "holders": {item["metadata"]["name"]: ((item.get("spec") or {}).get("holderIdentity") or "").split("_", 1)[0]
                        for item in leases}}


def changed(before, now):
    """What changed between two looks, each a record: a pod made, ready or
    not ready, going (its deletion begun) or gone; a container restarted,
    by how many and how it last ended; a Lease's holder."""
    at, events = now["at"], []
    for name, pod in sorted(now["pods"].items()):
        was = before["pods"].get(name)
        if was is None:
            events.append({"at": at, "what": "made", "who": name})
        if pod["ready"] != (was or {"ready": False})["ready"]:
            events.append({"at": at, "what": "ready" if pod["ready"] else "not ready", "who": name,
                           "going": pod["going"]})
        if pod["going"] and not (was or {}).get("going"):
            events.append({"at": at, "what": "going", "who": name})
        for container, (count, ended) in sorted(pod["runs"].items()):
            by = count - (was or {"runs": {}})["runs"].get(container, (0, None))[0]
            if by > 0:
                events.append({"at": at, "what": "restarted", "who": name, "container": container, "by": by,
                               "exit": ended, "runtime": container in pod["runtime"], "said": []})
    events += [{"at": at, "what": "gone", "who": name} for name in sorted(set(before["pods"]) - set(now["pods"]))]
    for lease in sorted(set(before["holders"]) | set(now["holders"])):
        if before["holders"].get(lease, "") != now["holders"].get(lease, ""):
            events.append({"at": at, "what": "holder", "who": lease, "held": now["holders"].get(lease, "")})
    return events


def holder_at(roll, lease, at):
    """Who held `lease` at `at`, as the roll saw it: its holder at the
    roll's first look, or at the last change seen at or before `at`."""
    held = roll["first"]["holders"].get(lease, "")
    for event in roll["events"]:
        if event["what"] == "holder" and event["who"] == lease and event["at"] <= at:
            held = event["held"]
    return held


def steered(holders, pods, leased, full):
    """Each leased store's pod to keep, `{component: pod}`: its Lease's
    holder, where that is a pod of the store now there and not going.
    `holders` and `pods` as `look` gives them."""
    kept = {}
    for component in leased:
        held = holders.get(f"{full}-{component}", "")
        pod = pods.get(held)
        if pod and not pod["going"] and pod["component"] == component:
            kept[component] = held
    return kept


def went_first(roll, component):
    """The first of a store's pods there at the roll's start whose deletion
    the roll saw begin: none where it saw none."""
    old = {name for name, pod in roll["first"]["pods"].items() if pod["component"] == component}
    return next((e["who"] for e in roll["events"] if e["what"] in ("going", "gone") and e["who"] in old), "")


def restarts_as_ruled(roll, leased, ours, full, across=False, refusing=()):
    """`(faults, allowed)`: why the runtime's containers that restarted in
    a watched roll are not as ruled, and the restarts allowed, a line each.

    No container restarts. `across`, a rollback across the bus's grammar
    change and nothing else, one exit is allowed for each leased store
    (`leased`, by component): of a pod on this checkout's image (`ours`)
    that the roll saw holding its store's Lease before, its first restart
    in the roll and by one, ended with STEPPED_DOWN, and saying
    REFUSED_BY_THE_BROKER before it ended. A second pod of the store, a
    second exit of that pod, another exit code, a pod that never held the
    Lease, a pod of the published release, a store with no Lease, and a
    restart whose last words were not read are each a fault. A roll never
    looked at is one too.

    Not judged here: the pods off this checkout's image of the workloads
    `refusing`, and their readers', which a rollback across a ruled
    migration holds to ending with exit 1 on a schema ahead of them
    (rollout.refused_as_ruled)."""
    if not roll["looks"]:
        return ["the roll was never looked at: no restart could have been seen"], []
    faults, allowed, stepped = [], [], {}
    for event in (e for e in roll["events"] if e["what"] == "restarted" and e["runtime"]):
        who, pod = event["who"], roll["pods"].get(event["who"], {})
        component = pod.get("component", "")
        if ours not in pod.get("images", []) and component.removesuffix("-reader") in refusing:
            continue
        ended = f"{who}/{event['container']} restarted {event['by']} time(s), ended with exit {event['exit']}"
        why = None
        if not across:
            why = "no container restarts in this roll"
        elif component not in leased or ours not in pod.get("images", []):
            why = "only a leased store's writer on the upgraded release may step down"
        elif component in stepped:
            why = f"{stepped[component]} already stepped down for the {component}: one exit a store"
        elif event["by"] != 1 or event["exit"] != STEPPED_DOWN:
            why = f"one exit with {STEPPED_DOWN} wanted"
        elif not any(REFUSED_BY_THE_BROKER in line for line in event["said"]):
            why = f"it did not say \"{REFUSED_BY_THE_BROKER}\" before it ended"
        elif who not in {roll["first"]["holders"].get(f"{full}-{component}", "")} | {
                e["held"] for e in roll["events"] if e["what"] == "holder" and e["who"] == f"{full}-{component}"
                and e["at"] <= event["at"]}:
            why = "the roll never saw it hold its store's Lease"
        if why:
            faults.append(f"{ended}: {why}")
        else:
            stepped[component] = who
            allowed.append(f"{ended}, saying \"{REFUSED_BY_THE_BROKER}\": the {component}'s kept writer, stepped down")
    return faults, allowed


def not_ready_for(lines):
    """Why a standby is not ready, by its own word: the reason its log, in
    order in `lines`, last gave, or nothing. A standby says why it is or is
    not ready once each time that changes (STANDBY, NOT_READY; crates/
    member/src/member/asked.rs), and its pod turns not ready up to three
    probes after, so the log read then may say ready again already: the
    reason is the last of its readiness's last two words. A reason said
    before it was last ready twice over is another turn's."""
    said = [line.split(STANDBY, 1)[1] for line in lines if STANDBY in line]
    for word in reversed(said[-2:]):
        for why in NOT_READY:
            if word.startswith(f"not ready, {why}"):
                return why
    return None


def unready_beside_a_published_holder(roll, leased, ours, full):
    """`(faults, refused)`, from a watched upgrade. A standby is ready
    exactly when it could take the seat: its last ask taken by its server
    on the connection it has now, answered or not (the decisions log,
    2026-12-23, "third round"). So each time a pod of a leased store on
    this checkout's image (`ours`) turned not ready, its deletion not
    begun, while a pod of another release held the store's Lease, is a
    fault unless its log, read as it turned, says why it could not
    (`not_ready_for`): the broker refused its ask, its server not rolled
    yet; or its server rolled under it -- no connection now, nothing asked
    yet on the one made, the tail not held there yet. The published writer
    never answers it, and the standby that was not ready beside one is what
    kept that writer for good (run 51472980591).

    One that said why is named in `refused`, and is a fault where it is
    still there and not ready at the roll's last look, every server
    rolled."""
    faults, refused = [], []
    for event in roll["events"]:
        who, pod = event["who"], roll["pods"].get(event["who"], {})
        if event["what"] != "not ready" or event.get("going") or pod.get("component") not in leased \
                or ours not in pod.get("images", []):
            continue
        held = holder_at(roll, f"{full}-{pod['component']}", event["at"])
        if not held or held == who or ours in roll["pods"].get(held, {}).get("images", [ours]):
            continue
        when = (f"{who} turned not ready +{round(event['at'] - roll['first']['at'])}s while {held}, of the "
                f"published release, held the {pod['component']}'s Lease")
        now = roll["last"]["pods"].get(who)
        why = not_ready_for(event.get("said", []))
        if not why:
            faults.append(f"{when}, and its log does not say why it could not take the Lease")
        elif now and not now["going"] and not now["ready"]:
            faults.append(f"{when}, saying \"{why}\", and is still not ready at the roll's end")
        else:
            refused.append(f"{when}, saying \"{why}\": ready again once its server rolled")
    return faults, refused


def seats_passed(holders, pods, leased, ours, full):
    """Why a leased store's seat has not passed to the published release,
    after a rollback across the grammar change; nothing where each store's
    Lease is held by a pod of it that is there, ready, not going and not on
    this checkout's image (`ours`). `holders` and `pods` as `look` gives
    them."""
    left = []
    for component in leased:
        held = holders.get(f"{full}-{component}", "")
        pod = pods.get(held)
        if not held:
            left.append(f"{component}: nobody holds its Lease")
        elif pod is None or pod["going"] or pod["component"] != component:
            left.append(f"{component}: its Lease names {held}, no pod of it now there")
        elif ours in pod["images"]:
            left.append(f"{component}: {held}, on the upgraded release, still holds its Lease")
        elif not pod["ready"]:
            left.append(f"{component}: {held}, of the published release, holds its Lease and is not ready")
    return left


def told(roll, last=12):
    """A watched roll for the job's log, a line each in the order seen,
    each time in seconds from its first look: every Ready transition, every
    Lease's change of holder, every pod made, going and gone, every restart
    with what the container said before it, and each deleted pod's last
    lines."""
    began, lines = roll["first"]["at"], []
    lines.append(f"watched for {round(roll['last']['at'] - began)}s: {roll['looks']} look(s), {roll['missed']} not "
                 f"answered; at its start: " + "; ".join(
                     f"{lease} held by {held or 'nobody'}" for lease, held in sorted(roll["first"]["holders"].items())))
    for event in roll["events"]:
        when, who = f"+{round(event['at'] - began)}s", event["who"]
        if event["what"] == "holder":
            lines.append(f"{when} {who}: held by {event['held'] or 'nobody'}")
        elif event["what"] == "restarted":
            lines.append(f"{when} {who}/{event['container']}: restarted {event['by']} time(s), ended with exit "
                         f"{event['exit']}")
            lines += [f"    {who}/{event['container']}, before: {line[:300]}" for line in event["said"][-last:]]
        else:
            lines.append(f"{when} {who}: {event['what']}")
            if event["what"] == "gone":
                lines += [f"    {who}, last: {line[:300]}" for line in roll["said"].get(who, [])[-last:]]
    return lines


class Watch:
    """A release watched from `start` to `stop`: a look every `every`
    seconds on a thread of its own, each change kept (`changed`), a
    restarted container's last words read when its restart is seen, and a
    pod's last lines read at each look from when its deletion begins until
    it is gone. A look the cluster does not answer is counted, never the
    run's end. `run` is how kubectl is run."""

    def __init__(self, namespace, release, run=subprocess.run, every=1.0, clock=time.time):
        self.namespace, self.release, self.run, self.every, self.clock = namespace, release, run, every, clock
        self.roll = {"first": None, "last": None, "events": [], "pods": {}, "said": {}, "looks": 0, "missed": 0}
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.follow, daemon=True)

    def asked(self, *args):
        try:
            done = self.run(["kubectl", "--namespace", self.namespace, *args], capture_output=True, text=True,
                            errors="replace", timeout=30)
        except (OSError, subprocess.SubprocessError):
            return None
        return done.stdout if done.returncode == 0 else None

    def lines(self, *args):
        return re.sub(r"\x1b\[[0-9;]*m", "", self.asked("logs", *args, "--timestamps") or "").splitlines()

    def look(self):
        """One look, its changes kept: False where the cluster did not answer."""
        at = self.clock()
        pods = self.asked("get", "pods", "-l", f"app.kubernetes.io/instance={self.release}", "-o", "json")
        leases = self.asked("get", "leases", "-o", "json")
        try:
            now = look(json.loads(pods)["items"], json.loads(leases)["items"], at)
        except (TypeError, ValueError, KeyError):
            self.roll["missed"] += 1
            return False
        roll = self.roll
        roll["looks"] += 1
        roll["pods"].update(now["pods"])
        if roll["first"] is None:
            roll["first"] = now
        for event in changed(roll["last"] or now, now):
            if event["what"] == "restarted":
                event["said"] = self.lines(event["who"], "-c", event["container"], "--previous", "--tail=40")
            elif event["what"] == "not ready" and not event["going"]:
                event["said"] = self.lines(event["who"], "--all-containers", "--tail=400")
            roll["events"].append(event)
        for name, pod in now["pods"].items():
            if pod["going"]:
                roll["said"][name] = self.lines(name, "--all-containers", "--tail=40") or roll["said"].get(name, [])
        roll["last"] = now
        return True

    def follow(self):
        while not self.done.is_set():
            self.look()
            self.done.wait(self.every)

    def start(self, threaded=True):
        self.look()
        if threaded:
            self.thread.start()
        return self

    def stop(self):
        """The roll as watched, after one last look."""
        self.done.set()
        if self.thread.is_alive():
            self.thread.join(timeout=60)
        self.look()
        if self.roll["first"] is None:
            self.roll["first"] = self.roll["last"] = {"at": self.clock(), "pods": {}, "holders": {}}
        return self.roll


class Rolls:
    """One release's rolls, each watched from `begin` to `end` and held to
    the rules above. `leased` are the components that may hold a Lease, of
    which a roll takes those whose Lease someone holds as it begins;
    `stepping` those of them whose writer the broker's refusal steps down
    (crates/member/src/member/refused.rs: a store's, never the launcher's).
    `ours` is this checkout's image. `s` is the run's checks (`check`,
    `note`); `say` prints a line of the run's log."""

    def __init__(self, namespace, release, full, ours, leased, stepping, run=subprocess.run, say=print,
                 threaded=True):
        self.namespace, self.release, self.full, self.ours = namespace, release, full, ours
        self.all, self.stepping, self.run, self.say, self.threaded = leased, stepping, run, say, threaded
        self.watch, self.leased, self.kept = None, [], {}

    def begin(self, s, what):
        """Before a roll is applied: the watch started, and each leased
        store's writer steered to be the pod its Deployment keeps."""
        self.watch = Watch(self.namespace, self.release, self.run).start(self.threaded)
        first = self.watch.roll["first"] or {"holders": {}, "pods": {}}
        self.leased = [c for c in self.all if first["holders"].get(f"{self.full}-{c}")]
        self.kept = steered(first["holders"], first["pods"], self.leased, self.full)
        told = [pod for _, pod in sorted(self.kept.items())
                if self.watch.asked("annotate", "pod", pod, f"{DELETION_COST}={KEPT_COST}", "--overwrite") is not None]
        s.note(f"{what}: watched from here; each leased store's writer steered to be the pod its Deployment keeps, "
               f"by {DELETION_COST}={KEPT_COST}, a preference ({', '.join(told) or 'none'}"
               + (f"; not annotated: {', '.join(sorted(set(self.kept.values()) - set(told)))}"
                  if set(self.kept.values()) - set(told) else "")
               + (f"; no holder there to keep: {', '.join(sorted(set(self.leased) - set(self.kept)))}"
                  if set(self.leased) - set(self.kept) else "") + ")")

    def seats(self, but=()):
        """Why, at the watch's last look, a leased store's seat has not
        passed to the published release (`seats_passed`); the workloads
        `but` are not asked."""
        now = self.watch.roll["last"] or {"holders": {}, "pods": {}}
        return seats_passed(now["holders"], now["pods"], [c for c in self.leased if c not in but], self.ours,
                            self.full)

    def end(self, s, what, across=False, upgrade=False, but=()):
        """After a roll: the watch stopped, what it saw printed, and the
        roll held to its rules. An `upgrade` restarts nothing and keeps each
        standby the broker takes the ask of ready beside a published
        holder; a rollback restarts nothing, or `across` the grammar change
        one kept writer a store, stepped down, and each seat has then
        passed. The workloads `but` are held to another ruling: a schema
        ahead of the published release (rollout.refused_as_ruled)."""
        roll, self.watch = self.watch.stop(), None
        for line in told(roll):
            self.say(f"    | {what}, watched: {line}")
        for component, pod in sorted(self.kept.items()):
            first = went_first(roll, component)
            s.note(f"{what}: the {component}'s writer {pod} was steered to be kept: "
                   + (f"{first} went first, the writer itself: the preference was not honoured" if first == pod
                      else f"{first} went first, as steered" if first else "the roll deleted no pod of it"))
        faults, allowed = restarts_as_ruled(roll, self.stepping if across else (), self.ours, self.full,
                                            across=across, refusing=but)
        s.check(not faults, f"{what}: no container of the runtime restarted"
                + (f", but a kept writer the rolled-back broker refused, once a store, ended with {STEPPED_DOWN} "
                   f"saying \"{REFUSED_BY_THE_BROKER}\" ({'; '.join(allowed) or 'none stepped down'})"
                   if across else "") + (f"; not as ruled: {'; '.join(faults)}" if faults else ""))
        others = [f"{e['who']}/{e['container']} ({e['by']}, exit {e['exit']})" for e in roll["events"]
                  if e["what"] == "restarted" and not e["runtime"]]
        if others:
            s.note(f"{what}: containers not the runtime's restarted, not judged here: {'; '.join(others)}")
        if upgrade:
            unready, refused = unready_beside_a_published_holder(roll, self.leased, self.ours, self.full)
            s.check(not unready, f"{what}: no standby of the upgraded release turned not ready while a pod of the "
                    f"published one held its Lease but said why it could not take it, and was ready again once "
                    f"its server rolled ({'; '.join(unready + refused) or 'none turned not ready'})")
        if across:
            stepped = {line.split("/")[0] for line in allowed}
            for component, pod in sorted(self.kept.items()):
                if component in self.stepping and pod not in stepped:
                    s.note(f"{what}: the {component}'s kept writer {pod} did not step down: "
                           f"its seat went another way (the lines above say how)")
            last = roll["last"]
            left = seats_passed(last["holders"], last["pods"], [c for c in self.leased if c not in but], self.ours,
                                self.full)
            s.check(not left, f"{what}, across the bus's grammar change: each leased store's Lease is held by a "
                    f"pod of the published release, ready" + (f" ({'; '.join(left)})" if left else ""))
        return roll
