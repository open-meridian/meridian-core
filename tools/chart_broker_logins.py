"""chart-check: each store has its own broker login, and reads no other.

    chart_broker_logins.py <helm template command...>

The broker's configuration names a password variable for each of its users,
and the broker starts only where every one is set. Which users those are is
not listed here: they are the ones meridian-broker-config wrote in
deploy/nats/permissions.conf (check-nats-permissions holds that file to the
contract) beside the development run's own instances.
"""

import json
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
STORES = ("bor", "conductor", "lake", "street")
BUNDLED = ["--set", "deployment.id=DEP-check", "--set", "key.existingSecret=k"]
OWN = ["--set", "database.existingSecret=d", "--set", "broker.existingSecret=b"]
NAMED = [part for store in STORES for part in ("--set", f"broker.{store}Key=its-{store}")]


def configured():
    """The users the broker is configured with in every deployment."""
    nats = ROOT / "deploy" / "nats"
    users = set(re.findall(r"user: ([a-z0-9-]+), password: \$MERIDIAN_NATS_", (nats / "permissions.conf").read_text()))
    instances = json.loads((nats / "dev-instances.json").read_text())["instances"]
    return users - {instance["instance_id"] for instance in instances}


def documents(template, *values):
    done = subprocess.run([*template, "check", str(ROOT / "deploy" / "chart"), *values],
                          capture_output=True, text=True, check=False)
    if done.returncode:
        sys.exit(f"chart-check FAILED: the broker logins' render did not render: {done.stderr.strip()}")
    return re.split(r"^---.*$", done.stdout, flags=re.M)


def named(document):
    kind = re.search(r"^kind: (\S+)", document, re.M)
    name = re.search(r"^  name: (\S+)", document, re.M)
    return (kind and kind[1], name and name[1].strip('"'))


def reads(document):
    """Each variable a pod template reads from a Secret: (variable, Secret, key)."""
    return re.findall(r"- name: (\w+)\n\s+valueFrom:\n\s+secretKeyRef:\n\s+name: \"?([\w.-]+)\"?\n\s+key: \"?([\w.-]+)", document)


def faults(rendered, secret, key_of):
    found, by_store = [], {}
    for document in rendered:
        kind, name = named(document)
        for variable, of, key in reads(document):
            if of != secret:
                continue
            if key.startswith("runtime"):
                found.append(f"the {kind} {name} reads the shared login, {of}'s `{key}`")
            store = re.search(r'args: \["meridian-(\w+)"', document)
            if variable == "MERIDIAN_BROKER_URL" and store and store[1] in STORES:
                by_store.setdefault(store[1], set()).add(key)
    for store in STORES:
        if by_store.get(store) != {key_of(store)}:
            found.append(f"the {store} reads its broker login from {sorted(by_store.get(store, []))}, "
                         f"not from its own key `{key_of(store)}`")
    return found


def asked_before_the_roll(rendered, key_of):
    """The upgrade preflight reads the four keys of an administrator's own
    Secret, each optional so that a missing one is said by the check and not
    by a pod that can't start; and of the chart's own broker, none."""
    job = next((d for d in rendered if named(d) == ("Job", "check-meridian-runtime-preflight")), "")
    wanted = {} if key_of is None else {f"MERIDIAN_PREFLIGHT_BROKER_URL_{s.upper()}": ("b", key_of(s)) for s in STORES}
    given = {variable: (of, key) for variable, of, key in reads(job) if "_BROKER_URL" in variable}
    found = [] if given == wanted else [f"the upgrade preflight reads the broker logins {given}, not {wanted}"]
    if key_of is None:
        return found
    if len(re.findall(r"name: MERIDIAN_PREFLIGHT_BROKER_URL_\w+\n(?:\s+\S.*\n){4}\s+optional: true", job)) != len(STORES):
        found.append("the upgrade preflight's broker keys are not each optional")
    keys = " ".join(f"{s}={key_of(s)}" for s in STORES)
    if not re.search(rf'- name: MERIDIAN_PREFLIGHT_BROKER_KEYS\n\s+value: "{re.escape(keys)}"\n', job):
        found.append(f"the upgrade preflight is not given MERIDIAN_PREFLIGHT_BROKER_KEYS as `{keys}`")
    # A store's login is its component's name, whatever the release's.
    if "- name: MERIDIAN_RELEASE\n" in job:
        found.append("the upgrade preflight is given MERIDIAN_RELEASE, which nothing in it reads")
    return found


def main():
    template = sys.argv[1:]
    bundled = documents(template, *BUNDLED)
    found = faults(bundled, "check-meridian-runtime-broker", lambda store: store)
    keys = {named(d)[1]: set(re.findall(r"^  ([\w.-]+): ", d.partition("\ndata:")[2], re.M))
            for d in bundled if named(d)[0] == "Secret"}
    logins = keys.get("check-meridian-runtime-broker", set())
    variables = keys.get("check-meridian-runtime-broker-passwords", set())
    for user in sorted(configured() | set(STORES) | {"runtime"}):
        if not {user, f"{user}-password"} <= logins:
            found.append(f"the broker Secret holds no login for `{user}`")
        if f"MERIDIAN_NATS_{user.upper().replace('-', '_')}" not in variables:
            found.append(f"the broker's configuration has the user `{user}` and the chart sets no password variable "
                         "for it, so the broker does not start")
    found += asked_before_the_roll(bundled, None)
    found += faults(documents(template, *BUNDLED, *NAMED), "check-meridian-runtime-broker", lambda store: store)
    for values, key_of in ((OWN, lambda store: store), ([*OWN, *NAMED], lambda store: f"its-{store}")):
        rendered = documents(template, *BUNDLED, *values)
        found += faults(rendered, "b", key_of)
        found += asked_before_the_roll(rendered, key_of)
    for fault in found:
        print(f"chart-check FAILED: {fault}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
