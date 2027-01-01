"""Each store's own broker login over an upgrade, a rollback and the upgrade
made again (M5 section 9), for the two runs that make them: e2e/cluster/run.py
(tolerant) and e2e/failover/run.py (ha).

A password is compared by a digest made here, never printed or kept. Who is
signed in is the broker's own word: `/connz?auth=true`, each connection's
address and its `authorized_user`.
"""

import hashlib
import json
import re
import time

import rolls_published
from refusals import LOGIN_REFUSED, on_its_connection, since_its_connection

STORES = ("bor", "conductor", "lake", "street")
# The login the four shared until contract 32.1, kept for the release before (tools/interims.tsv).
SHARED = "runtime"
CONNECTIONS = "/connz?auth=true&limit=4096"
PASSWORD = "-password"
# The four stores' logins are in a Secret of their own, named after the broker's, which no release before states.
STORES_SECRET = "-stores"


def by_its_own_login(component):
    """Whether a component, or a store's reader, signs in to the broker as
    its store: a release before 32.1 does not know the login."""
    return component.removesuffix("-reader") in STORES


def digests(data):
    """Each key of a Secret's data with a digest of its value, never the value."""
    return {key: hashlib.sha256(str(value).encode()).hexdigest() for key, value in (data or {}).items()}


def held(kubectl, secret):
    """The broker's Secret and the stores' own, read as one now, each value as
    its digest. The release before has the first alone."""
    broker = json.loads(kubectl("get", "secret", secret, "-o", "json")).get("data")
    stores = kubectl("get", "secret", secret + STORES_SECRET, "-o", "json", "--ignore-not-found").strip()
    return {**digests(broker), **digests(json.loads(stores).get("data") if stores else {})}


def _passwords(kept):
    return {key: value for key, value in kept.items() if key.endswith(PASSWORD) or key == ".routes"}


def upgrade_faults(before, after):
    """What an upgrade did to the logins that it may not: a password held
    before it changed or gone, or any key added but the four stores'."""
    was, now = _passwords(before), _passwords(after)
    faults = [f"{key} {'changed' if key in now else 'gone'}" for key in sorted(was) if now.get(key) != was[key]]
    ours = {key for store in STORES for key in (store, store + PASSWORD)}
    faults += [f"{key} not made" for key in sorted(ours - set(after))]
    return faults + [f"{key} added" for key in sorted(set(after) - set(before) - ours)]


def changed(before, after, names=STORES):
    """Those of `names` whose password is not the one held before."""
    return [name for name in names if not before.get(name + PASSWORD)
            or after.get(name + PASSWORD) != before[name + PASSWORD]]


def signed_in(said, pods):
    """The users each pod is signed in as, {(component, pod): {user}}: `said`
    is each server's CONNECTIONS answer, `pods` the pods' own list."""
    at = {}
    for pod in pods:
        if pod.get("status", {}).get("podIP") and not pod["metadata"].get("deletionTimestamp"):
            labels = pod["metadata"].get("labels") or {}
            at[pod["status"]["podIP"]] = (labels.get("meridian.dev/component", "other"), pod["metadata"]["name"])
    users = {}
    for answer in said:
        for connection in answer.get("connections") or []:
            who = at.get(connection.get("ip"), ("unknown", connection.get("ip")))
            users.setdefault(who, set()).add(connection.get("authorized_user") or "no user")
    return users


def signed_in_faults(users, pods):
    """Why the pods of this release are not signed in each as itself: a
    store's pod with no connection or another's user, or any pod on SHARED."""
    faults = [f"{pod} ({component}) is signed in as {SHARED}" for (component, pod), as_ in sorted(users.items())
              if SHARED in as_]
    for component in STORES:
        names = [p["metadata"]["name"] for p in pods if not p["metadata"].get("deletionTimestamp")
                 and (p["metadata"].get("labels") or {}).get("meridian.dev/component") == component]
        faults += [] if names else [f"{component} has no pod"]
        faults += [f"{name} is signed in as {', '.join(sorted(users.get((component, name), ()))) or 'nobody'}"
                   for name in names if users.get((component, name), set()) - {SHARED} != {component}]
    return faults


def ready(pod):
    return any(c["type"] == "Ready" and c["status"] == "True" for c in pod.get("status", {}).get("conditions") or [])


def shared_faults(users, pods, theirs):
    """Why the rolled-back release does not serve on SHARED: a ready store's
    pod of its images (`theirs`) on another user or none; no such pod."""
    serving = [((p["metadata"].get("labels") or {}).get("meridian.dev/component"), p["metadata"]["name"]) for p in pods
               if ready(p) and not p["metadata"].get("deletionTimestamp")
               and any(c["image"] in theirs for c in p["spec"]["containers"])]
    serving = [who for who in serving if who[0] in STORES]
    return [f"{who[1]} is signed in as {', '.join(sorted(users.get(who, ()))) or 'nobody'}"
            for who in serving if users.get(who) != {SHARED}] + ([] if serving else ["no store's pod is ready"])


def seats(leases, pods, theirs):
    """Each Lease's changes of holder so far, and why one is not a new pod's:
    held by nobody, by a pod gone or going, or by one on an image of
    `theirs`, the release before's."""
    new = {p["metadata"]["name"] for p in pods if not p["metadata"].get("deletionTimestamp")
           and not any(c["image"] in theirs for c in p["spec"]["containers"])}
    turns, faults = {}, []
    for lease in leases:
        name, spec = lease["metadata"]["name"], lease.get("spec") or {}
        turns[name] = spec.get("leaseTransitions") or 0
        # The holder is a process: its pod's name, then `_` and its start.
        holder = (spec.get("holderIdentity") or "").split("_", 1)[0]
        faults += [] if holder in new else [f"{name} is held by {holder or 'nobody'}"]
    return turns, faults


def refusals_on_its_connection(text):
    """The broker's refusals a pod logged and that stand: of its login, on no
    connection, since the last one it made; and of what it asks, on the one it
    has now (refusals.py's DISCONNECTED says why not since `event: connected`)."""
    lines = text.splitlines()
    said = [(line, line.find(LOGIN_REFUSED)) for line in since_its_connection(lines)]
    said += [(line, line.lower().find("permissions violation")) for line in on_its_connection(lines)]
    return [line[at:at + 200].strip() for line, at in said if at >= 0]


def refusal_faults(pods, own, log):
    """Each running container of this release (on `own(component)`, its image) the broker
    still refuses, by `log((pod, container))`, None where not read; and how
    many were read."""
    faults, read = [], 0
    for pod in pods:
        if pod["metadata"].get("deletionTimestamp") or pod["status"].get("phase", "Running") != "Running":
            continue
        kept = [c for c in pod["spec"].get("initContainers", []) if c.get("restartPolicy") == "Always"]
        ours = own((pod["metadata"].get("labels") or {}).get("meridian.dev/component", ""))
        for container in (c for c in kept + pod["spec"]["containers"] if c["image"] == ours):
            who = (pod["metadata"]["name"], container["name"])
            text = log(who)
            if text is None:
                faults.append(f"{'/'.join(who)}: its log was not read")
                continue
            read += 1
            refused = refusals_on_its_connection(text)
            if refused:
                faults.append(f"{'/'.join(who)}: {refused[0]} ({len(refused)} such lines)")
    return (faults, read) if faults or read else (["no pod runs this release"], 0)


class Logins:
    """The checks, over a run's own `kubectl` (its text), `connections` (each
    broker server's CONNECTIONS answer), `pods` (the release's) and `helm`
    (what `helm version --short` said: what a rollback keeps is Helm's)."""

    def __init__(self, s, kubectl, connections, pods, secret, helm):
        self.s, self.kubectl, self.connections, self.pods, self.secret = s, kubectl, connections, pods, secret
        self.before = held(kubectl, secret)
        self.first, self.clock, self.wait = None, time.time, time.sleep
        self.theirs = {c["image"] for p in pods() for c in p["spec"]["containers"] if "/meridian-runtime:" in c["image"]}
        self.turns, _ = seats(self._leases(), [], ())
        s.note(f"broker logins, over Helm {helm.strip()}: before, the Secret holds "
               + ", ".join(k for k in sorted(self.before) if "-" not in k))

    def _leases(self):
        every = json.loads(self.kubectl("get", "leases.coordination.k8s.io", "-o", "json")).get("items") or []
        return [lease for lease in every if "_" in ((lease.get("spec") or {}).get("holderIdentity") or "_")]

    def _gone_holders(self, watched):
        """The published release's gone holders (rolls_published.py,
        `gone_holder`), waited out: a line for each, or none where any Lease
        is not held by a pod of this release for another reason, each of
        those a fault at once. `watched` is the roll's watch and the
        published chart's version."""
        import rolls_going  # here: rolls.py reads this module as it is read
        now = self.clock()  # before the Leases are read: a Lease is never judged past as of a later time
        (roll, version), leases, pods, waits = watched, self._leases(), self.pods(), []
        there = {p["metadata"]["name"] for p in pods}
        for lease in leases:
            if not seats([lease], pods, self.theirs)[1]:
                continue
            name, spec = lease["metadata"]["name"], lease.get("spec") or {}
            holder = (spec.get("holderIdentity") or "").split("_", 1)[0]
            last = [e for e in roll["events"] if e["what"] == "holder" and e["who"] == name][-1:]
            took = next(((e, seen) for e, seen in rolls_going.taken_going(roll, {name})
                         if last and e is last[0] and e["held"] == holder and rolls_going.going_before(e, seen)), None)
            why, until = rolls_published.gone_holder(
                version, name, spec, bool(holder) and holder not in there, roll["pods"].get(holder, {}).get("images", []),
                self.theirs, took, now)
            if why:
                return []
            began = roll["first"]["at"]
            waits.append((until, f"{name}: {holder}, of the published release {version} and gone, seen going "
                          f"{took[1] - began:+.0f}s and holding {took[0]['at'] - began:+.0f}s into the roll; its Lease "
                          f"lapses by its own renewTime {spec['renewTime']} and {spec['leaseDurationSeconds']}s"))
        if waits:
            waited = max(0.0, max(until for until, _ in waits) - self.clock())
            self.wait(waited)
            return [f"{line}, and two looks: waited {waited:.1f}s and judged again" for _, line in waits]
        return []

    def _seated(self, when, watched=None):
        allowed = self._gone_holders(watched) if watched else []
        for line in allowed:
            self.s.note(f"{when}: allowed, for the published release alone (rolls_published.py): {line}")
        turns, faults = seats(self._leases(), self.pods(), self.theirs)
        self.s.check(not faults, f"{when}: every Lease is held by a pod of this release"
                     + (f" ({'; '.join(faults[:6])})" if faults else f" ({len(turns)})"))
        self.s.note(f"{when}: seat changes in the roll: " + (", ".join(
            f"{name} {count - self.turns.get(name, 0)}" for name, count in sorted(turns.items())) or "no Lease"))

    def _settles(self, judged, seconds=120):
        """`judged(users, pods)`'s faults, once none or at the end."""
        end = time.time() + seconds
        while True:
            pods = self.pods()
            users = signed_in(self.connections(), pods)
            faults = judged(users, pods)
            if not faults or time.time() > end:
                stores = {f"{pod}: {', '.join(sorted(as_))}" for (component, pod), as_ in users.items()
                          if component in STORES}
                self.s.note(f"broker logins, by the broker's own list: {'; '.join(sorted(stores)) or 'no store'}")
                return faults
            time.sleep(5)

    def upgraded(self, watched=None):
        self.first = held(self.kubectl, self.secret)
        faults = upgrade_faults(self.before, self.first)
        self.s.check(not faults, "after the upgrade every broker password held before is unchanged, and the four "
                     "stores' keys are the only ones added" + (f" ({'; '.join(faults)})" if faults else ""))
        self.each_as_itself("after the upgrade")
        self._seated("after the upgrade", watched)

    def each_as_itself(self, when):
        faults = self._settles(signed_in_faults)
        self.s.check(not faults, f"{when}: each store's pod is signed in to the broker as itself, and no pod as "
                     f"{SHARED}" + (f" ({'; '.join(faults[:6])})" if faults else ""))

    def upgraded_over_itself(self):
        moved = changed(self.first, held(self.kubectl, self.secret))
        self.s.check(not moved, "upgraded over this chart again: none of the four stores' passwords changed"
                     + (f" ({', '.join(moved)})" if moved else ""))

    def rolled_back(self):
        now = held(self.kubectl, self.secret)
        self.s.check(not changed(self.before, now, (SHARED,)) and now.get(SHARED) == self.before.get(SHARED),
                     f"rolled back: {SHARED}'s key is in the broker's Secret, as it was before the upgrade")
        moved = changed(self.first, now)
        self.s.check(not moved, "rolled back: each of the four stores' passwords is the one the first upgrade made"
                     + (f" (changed or gone: {', '.join(moved)})" if moved else ""))
        faults = self._settles(lambda users, pods: shared_faults(users, pods, self.theirs))
        self.s.check(not faults, f"rolled back: every ready store's pod of the published release is signed in as "
                     f"{SHARED}" + (f" ({'; '.join(faults[:6])})" if faults else ""))

    def upgraded_again(self):
        now = held(self.kubectl, self.secret)
        was = changed(self.before, now, [k[:-len(PASSWORD)] for k in self.before if k.endswith(PASSWORD)])
        moved = changed(self.first, now)
        self.s.check(not was + moved, "upgraded again: every broker password is unchanged, the four stores' as the "
                     "first upgrade made them" + (f" ({', '.join(was + moved)})" if was + moved else ""))
        self.each_as_itself("upgraded again")


AHEAD = "e2e-ahead"
TABLES = ("select relname || ' ' || (n_tup_ins + n_tup_upd + n_tup_del) from pg_stat_user_tables order by relname")


def told(text, most=14):
    """The last different lines a pod said, no broker address in any."""
    lines = []
    for line in text.splitlines():
        line = re.sub(r"nats://\S+", "nats://...", re.sub(r"\x1b\[[0-9;]*m", "", line)).strip()
        line = re.sub(r"^\d{4}-\S+Z\s+", "", line)
        if line and line not in lines:
            lines.append(line[:300])
    return lines[-most:]


class Ahead:
    """A pod of this release's book under the rolled-back release's broker,
    where one member is each store and no Lease holds it: what it says and
    what it writes, for no rule yet. `kept`, before the rollback, takes its
    pod as the chart makes it and its login; `shown` runs it alone, the
    release's own book scaled to none meanwhile: once as it is, once with
    the login it had, which a pod still running over the rollback holds."""

    def __init__(self, s, kubectl, apply, psql, secret, deployment):
        self.s, self.kubectl, self.apply, self.psql = s, kubectl, apply, psql
        self.secret, self.deployment = secret + STORES_SECRET, deployment
        self.template = json.loads(kubectl("get", "deployment", deployment, "-o", "json"))["spec"]["template"]
        data = json.loads(kubectl("get", "secret", self.secret, "-o", "json"))["data"]
        apply(json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": AHEAD}, "data": {"bor": data["bor"]}}))

    def _written(self):
        return dict(line.rsplit(" ", 1) for line in self.psql(TABLES).splitlines() if " " in line)

    def _one(self, name, secret, seconds=75):
        spec = json.loads(json.dumps(self.template["spec"]).replace(json.dumps(self.secret), json.dumps(secret)))
        self.kubectl("delete", "pod", name, "--ignore-not-found")
        before = self._written()
        self.apply(json.dumps({"apiVersion": "v1", "kind": "Pod", "spec": spec,
                               "metadata": {"name": name, "labels": self.template["metadata"].get("labels") or {}}}))
        time.sleep(seconds)
        pod = json.loads(self.kubectl("get", "pod", name, "-o", "json"))
        after = self._written()
        state = [(c.get("restartCount"), c.get("state")) for c in pod["status"].get("containerStatuses") or []]
        said = told(self.kubectl("logs", name, "--tail=200")) if state and "waiting" not in state[0][1] else []
        self.s.note(f"{name}, {seconds} s: {pod['status'].get('phase')}, ready {ready(pod)}, restarts and state {state}")
        self.s.note(f"{name} said: " + (" | ".join(said) or "nothing"))
        self.s.note(f"{name}: tables written to meanwhile, by any member: " + (", ".join(
            f"{table} {int(count) - int(before.get(table, 0)):+d}" for table, count in sorted(after.items())
            if count != before.get(table, "0")) or "none"))
        self.kubectl("delete", "pod", name)

    def shown(self):
        count = self.kubectl("get", "deployment", self.deployment, "-o", "jsonpath={.spec.replicas}").strip() or "1"
        self.kubectl("scale", "deployment", self.deployment, "--replicas=0")
        try:
            time.sleep(15)
            self._one("e2e-ahead-as-made", self.secret, 30)
            self._one("e2e-ahead-running", AHEAD)
        except (Exception, SystemExit) as failed:  # evidence alone: the run goes on without it
            self.s.note(f"a pod of this release under the rolled-back broker: not read: {str(failed)[:300]}")
        finally:
            self.kubectl("scale", "deployment", self.deployment, f"--replicas={count}")
            self.kubectl("delete", "secret", AHEAD, "--ignore-not-found")
