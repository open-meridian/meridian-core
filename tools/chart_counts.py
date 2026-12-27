"""The chart refuses a store's lowered counts where it must (decided
2026-12-23), run by `make chart-check`: the chart's own helper,
`meridian-runtime.countsNotLowered`, handed the running and the asked counts
as values through a scratch chart whose one template calls it, since `helm
template` reads no cluster. What the chart reads in a cluster is held by the
cluster's failover run. A database added to a book that still runs one
partition is refused the same way: `databaseNotAddedOnOnePartition`, handed
the Deployment and the pods as a lookup would answer them; and several
databases asked with one partition, `databasesNeedPartitions`.

    python3 tools/chart_counts.py <scratch directory> <helm template command...>
"""

import json
import pathlib
import subprocess
import sys

HELPERS = pathlib.Path("deploy/chart/templates/_helpers.tpl")
KEEP_BOTH = "Keep {store}.writerGroups at 2 or more and {store}.databases at 2 or more"
IN_HA = "In the ha profile"

# (running groups, databases), (asked groups, databases), what else is so,
# and what the refusal says; None where the upgrade is taken.
BOTH = [
    ((2, 2), (1, 2), {}, KEEP_BOTH),
    ((2, 2), (2, 1), {}, KEEP_BOTH),
    ((2, 2), (1, 1), {}, KEEP_BOTH),
    ((2, 2), (1, 1), {"ha": True}, KEEP_BOTH),
    ((3, 2), (2, 2), {}, "runs 3 writer groups on 2 databases"),
    ((2, 1), (1, 1), {"ha": True}, IN_HA),
    ((2, 1), (1, 1), {}, None),
    ((1, 1), (1, 1), {}, None),
    ((1, 1), (2, 2), {}, None),
    ((2, 1), (2, 2), {"ha": True}, None),
    ((2, 2), (2, 2), {}, None),
    ((2, 2), (3, 3), {}, None),
]
CASES = [(store, *case) for store in ("lake", "bor") for case in BOTH] + [
    ("lake", (2, 1), (1, 1), {"streamed": True}, IN_HA),
    ("lake", (2, 1), (1, 1), {"running.streaming": True}, IN_HA),
    ("bor", (2, 1), (1, 1), {"running.leased": True}, IN_HA),
    ("bor", (2, 1), (1, 1), {"streamed": True}, None),
]


def book(partitions, labels=None, name="old", **more):
    """A Deployment or a pod of the book, as a lookup answers it."""
    env = [] if partitions is None else [{"name": "MERIDIAN_BOR_PARTITIONS", "value": str(partitions)}]
    spec = {"containers": [{"name": "sidecar"}, {"name": "bor", "env": env}]}
    if labels is None:
        return {"metadata": {"name": "r-bor"}, "spec": {"template": {"spec": spec}}}
    return {"metadata": {"name": name, "labels": {"app.kubernetes.io/instance": "r", **labels}, **more.pop("metadata", {})},
            "spec": spec, "status": {"phase": "Running", **more}}


def pod(partitions, component="bor", **more):
    return book(partitions, {"meridian.dev/component": component}, **more)


GOING = {"metadata": {"deletionTimestamp": "2026-12-25T00:00:00Z"}}
# What is so, the running and the asked databases, the book's Deployment (None
# where nothing can be read), its pods, and what the refusal names; None where
# the upgrade is taken.
ADDED = [
    ("the book runs one partition", 1, 2, book(1), [pod(1)], "Deployment r-bor, pod old"),
    ("the book's Deployment says no partitions", 1, 2, book(None), [], "Deployment r-bor"),
    ("the roll to several is not done", 1, 2, book(8), [pod(8, name="new"), pod(1)], "(pod old)"),
    ("the old writer is terminating", 1, 2, book(8), [pod(8, name="new"), pod(1, **GOING)], "(pod old)"),
    ("a group's old writer is left", 1, 2, book(8), [pod(1, "bor-group-1")], "(pod old)"),
    ("the roll is done", 1, 2, book(8), [pod(8), pod(8, "bor-group-1"), pod(8, "bor-reader")], None),
    ("an old pod has ended", 1, 2, book(8), [pod(1, phase="Failed"), pod(1, phase="Succeeded")], None),
    ("another component's pod says one", 1, 2, book(8), [pod(1, "migrate"), pod(None, "lake")], None),
    ("another release's book runs one", 1, 2, book(8),
     [book(1, {"meridian.dev/component": "bor", "app.kubernetes.io/instance": "other"})], None),
    ("a fresh install, or no cluster read", 1, 2, None, None, None),
    ("the partitions are several already", 1, 2, book(2), [pod(2)], None),
    ("no database is added", 1, 1, book(1), [pod(1)], None),
    ("two databases on one partition already", 2, 2, book(1), [pod(1)], "(Deployment r-bor, pod old). Raising bor.partitions there could"),
    ("two databases on several partitions already", 2, 2, book(8), [pod(8)], None),
]
# The book's databases and partitions asked, at any render, and what the
# refusal names; None where it is taken.
TOGETHER = [
    (2, 1, "bor.databases is 2 and bor.partitions 1"),
    (3, 1, "bor.databases is 3 and bor.partitions 1"),
    (2, 2, None),
    (2, 8, None),
    (1, 1, None),
    (1, 4, None),
]


def render(template, scratch, helper, values):
    return subprocess.run([*template, "counts", str(scratch), "--set", f"helper=meridian-runtime.{helper}", *values],
                          capture_output=True, text=True, check=False)


def right(done, says):
    if says is None:
        return done.returncode == 0 and "taken: true" in done.stdout
    return done.returncode != 0 and says in done.stderr and "Nothing was changed" in done.stderr


def database_added(template, scratch):
    failed = 0
    for what, running, asked, deployment, pods, says in ADDED:
        values = {"running": running, "asked": asked, "instance": "r", "deployment": deployment or {},
                  "pods": {} if pods is None else {"items": pods}}
        done = render(template, scratch, "databaseNotAddedOnOnePartition",
                      [part for name, value in values.items() for part in ("--set-json", f"{name}={json.dumps(value)}")])
        if not right(done, says):
            failed += 1
            print(f"chart-check FAILED: a book on {running} databases asked for {asked}, {what}: "
                  f"{'taken' if says is None else 'refused'} was expected, and Helm answered {done.returncode}: "
                  f"{(done.stderr or done.stdout).strip()}", file=sys.stderr)
    return failed


def databases_need_partitions(template, scratch):
    failed = 0
    for databases, partitions, says in TOGETHER:
        done = render(template, scratch, "databasesNeedPartitions",
                      ["--set", f"databases={databases},partitions={partitions}"])
        if not right(done, says):
            failed += 1
            print(f"chart-check FAILED: a book asked for {databases} databases and {partitions} partitions: "
                  f"{'taken' if says is None else 'refused'} was expected, and Helm answered {done.returncode}: "
                  f"{(done.stderr or done.stdout).strip()}", file=sys.stderr)
    return failed


def main():
    scratch, template = pathlib.Path(sys.argv[1]), sys.argv[2:]
    (scratch / "templates").mkdir(parents=True, exist_ok=True)
    (scratch / "Chart.yaml").write_text("apiVersion: v2\nname: counts\nversion: 0.0.0\n")
    (scratch / "templates" / "_helpers.tpl").write_text(HELPERS.read_text())
    # Written once, the helper it calls a value: a file rewritten between two
    # renders can reach Helm's container cut short.
    (scratch / "templates" / "counts.yaml").write_text("{{- include .Values.helper .Values }}\ntaken: true\n")
    failed = 0
    for store, running, asked, also, says in CASES:
        values = {"component": store, "running.groups": running[0], "running.databases": running[1],
                  "asked.groups": asked[0], "asked.databases": asked[1], "ha": False, "streamed": False,
                  "running.streaming": False, "running.leased": False, **also}
        done = render(template, scratch, "countsNotLowered",
                      ["--set", ",".join(f"{name}={str(value).lower()}" for name, value in values.items())])
        what = f"{store} running (writer groups, databases) {running}, asked {asked}, {also or 'tolerant'}"
        if not right(done, says and says.format(store=store)):
            failed += 1
            print(f"chart-check FAILED: {what}: {'taken' if says is None else 'refused'} was expected, and Helm "
                  f"answered {done.returncode}: {(done.stderr or done.stdout).strip()}", file=sys.stderr)
    failed += database_added(template, scratch)
    failed += databases_need_partitions(template, scratch)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
