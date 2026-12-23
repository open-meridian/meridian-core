"""The chart refuses a store's lowered counts where it must (decided
2026-12-23), run by `make chart-check`: the chart's own helper,
`meridian-runtime.countsNotLowered`, handed the running and the asked counts
as values through a scratch chart whose one template calls it, since `helm
template` reads no cluster. What the chart reads in a cluster is held by the
cluster's failover run.

    python3 tools/chart_counts.py <scratch directory> <helm template command...>
"""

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


def main():
    scratch, template = pathlib.Path(sys.argv[1]), sys.argv[2:]
    (scratch / "templates").mkdir(parents=True, exist_ok=True)
    (scratch / "Chart.yaml").write_text("apiVersion: v2\nname: counts\nversion: 0.0.0\n")
    (scratch / "templates" / "_helpers.tpl").write_text(HELPERS.read_text())
    (scratch / "templates" / "counts.yaml").write_text(
        '{{- include "meridian-runtime.countsNotLowered" .Values }}\ntaken: true\n')
    failed = 0
    for store, running, asked, also, says in CASES:
        values = {"component": store, "running.groups": running[0], "running.databases": running[1],
                  "asked.groups": asked[0], "asked.databases": asked[1], "ha": False, "streamed": False,
                  "running.streaming": False, "running.leased": False, **also}
        done = subprocess.run(
            [*template, "counts", str(scratch), "--set",
             ",".join(f"{name}={str(value).lower()}" for name, value in values.items())],
            capture_output=True, text=True, check=False)
        what = f"{store} running (writer groups, databases) {running}, asked {asked}, {also or 'tolerant'}"
        if says is None:
            right = done.returncode == 0 and "taken: true" in done.stdout
        else:
            right = done.returncode != 0 and says.format(store=store) in done.stderr \
                and "Nothing was changed" in done.stderr
        if not right:
            failed += 1
            print(f"chart-check FAILED: {what}: {'taken' if says is None else 'refused'} was expected, and Helm "
                  f"answered {done.returncode}: {(done.stderr or done.stdout).strip()}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
