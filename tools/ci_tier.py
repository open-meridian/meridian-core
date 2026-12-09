#!/usr/bin/env python3
"""CI's two tiers (the PO's ruling of 2026-11-08): the pull request runs a fast
tier, and the cluster jobs the paths it touches select; the merge queue runs
everything, every job that ran before the tiers, and is the only authority
for main.

A queue run passes only if every job of the full table succeeded on the
exact tree it merges and on the same outside inputs, in this run or in one
earlier run of ci that recorded so itself as it finished (`proof`); a job
that did not run never counts, and a missing, unreadable, old or unmatched
record means the queue runs everything (`reuse`).

This file holds what ci.yaml's tiered jobs run, as data -- the stage legs, the
harness groups, the cluster runs -- and decides, for a run, which of them run:

  ci_tier.py plan --event E [--base B --head H] [--base-ref R] [--proved-by N]
      key=value lines for $GITHUB_OUTPUT: each job's matrix, as JSON, and
      what the pull request leaves to the queue. Any event but pull_request,
      a pull request into a branch other than main (R, the branch it merges
      into: a stage branch has no merge queue, ruling 205 of 2026-11-19), a
      pull request whose changes cannot be read, and one whose head commit H
      carries the trailer `Ci-Tier: full`, run everything. A merge queue's
      run told run N proved its tree (`reuse`) runs none of the table, and
      the jobs that carry a check's name carry every one.
  ci_tier.py left --event E [--base B --head H] [--base-ref R]
      the jobs this run leaves to the merge queue, by name, as Markdown for
      the run's summary: each still shows as a passed check (a required
      check must), so a green pull request does not mean they ran.
  ci_tier.py inputs --cli C --platform P --sdk S --sdk-ref R --chart V
      the run's outside inputs, as the tier job read them, for
      $GITHUB_OUTPUT: each a full SHA (the chart, a version) or empty where
      it was not read, and `sdk_ref`, the SDK's commit where it was read and
      its ref R where not, which the jobs check out.
  ci_tier.py proof --event E --attempt A --same-repo B --full F --needs J
                   --tree T --run R --repository O --cli C ... --chart V
      the proof of this run's tree, as `key=value` lines for the release
      candidate's annotations (tools/release-candidate.sh tag --proof), or
      nothing where this run proves nothing: only a pull request's run from
      this repository or the merge queue's, on its first attempt, whose plan
      was everything and whose every job (J, the `needs` of the job that
      tags) succeeded, on outside inputs all read.
  ci_tier.py reuse --event E --base B --registry G --repository O --cli C ... --chart V
                   [--verify --proved-by N --decided-at T]
      the merge queue's: the run whose proof of this tree this run reuses,
      as one `proved_by=` line, empty for none, and a `decided_at=` line;
      why, escaped to one line, goes to the log alone. Reused only
      where the queue commit merges one pull request onto B, its changes
      touch none of GUARDED, the outside inputs read are all read and the
      proof's, and both candidates in G carry the same proof, from a first
      attempt of a pull request's or the queue's run of O, younger than a
      day, of this tree and the commit carried, with a version naming it.
      Any failure to read names none. With --verify (ci-local's), fails
      unless the proof read again at T names run N.
  ci_tier.py withdraw --needs J
      `withdraw=true` where a job of the table failed in this run (J, the
      `needs` of the job that withdraws, or what cannot be read as them):
      the proof of the run's tree is taken off its candidates, so a tree a
      run failed on is not reused (tools/release-candidate.sh withdraw).
  ci_tier.py table
      every job, today / pull request (fast tier) / merge queue, as Markdown.
  ci_tier.py suites
      every harness suite the groups run, one a line (make ci-mirror-check).
  ci_tier.py check [--workflow .github/workflows/ci.yaml]
      the merge queue's plan runs every stage of ci-local, every harness
      group and every cluster run; every stage of ci-local runs in a tier;
      ci.yaml takes each tiered job's matrix from this file's plan; the
      aggregate ci-local fails a non-pull-request run where a job did not
      succeed (a skipped job passes a required check, so none may pass the
      queue by being skipped); and ci-local and the release candidate wait
      on the claims ledger's check and the footprint's judge, and ci-local
      on every job of the table; a reuse skips every job of the table but
      the tier job, the checks stage and ci-local, which reads the proof
      again and passes only a queue's run whose tier job and checks stage
      succeeded; the jobs that carry a check's name run only where the plan
      leaves them one; the tier job's bounded steps fit inside its limit,
      its reads inside theirs, and a lookup that fails or runs out of time
      runs everything; the proof is reused, and read again by ci-local, only
      where the files that write and read it are the base's; the queue's run
      fails where its commit's tree is not its branch's; the last job,
      always, withdraws the proof of a tree a job of the table failed on;
      and the release candidate's version and publish name the commit by
      the same COMMIT_ABBREV characters.
  ci_tier.py --self-test

Standard library only, as the gate's other tools.
"""
from __future__ import annotations

import argparse
import datetime
import fnmatch
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import textwrap

# ── What runs today, every job of it (the merge queue's tier) ──────────────

# ci-local's stage legs after the images and compile jobs (ci.yaml `stages`).
# A leg's limit in minutes is ci.yaml's 45 where none is given. The stores
# leg's and the tests leg's, cut from one leg, by the rule for the cluster
# runs below: half again the slowest green run, rounded up to five. Over the
# 40 green runs of the one leg on 2026-12-05 to 08, the slowest was 31.1
# minutes (run 47826709264), of which test-store took 17.8 and the steps
# before make 1.9: the stores leg 1.9 + 17.8 + 0.1 for the gate and the
# report = 19.8, half again 29.7, so 30; the tests leg the rest, 31.1 - 17.8
# = 13.3, half again 19.95, so 20. Re-set by that rule, down as well as up,
# once they have green runs of their own.
STAGE_LEGS = [
    {"stage": "settings-page", "artifacts": "images settings-binary", "images": "runtime settings-binary"},
    {"stage": "tests dashboards", "artifacts": "images test-images", "images": "runtime tests interop", "timeout": 20},
    {"stage": "stores", "artifacts": "test-images", "images": "tests", "timeout": 30},
    {"stage": "sdk first-run image", "artifacts": "images", "images": "runtime interop version-check"},
]
# The stages the static, images and compile jobs run, every run.
STAGES_ALWAYS = ["checks", "lint", "images", "compile"]
# The harness's suites, a few a group (ruling 556).
HARNESS_GROUPS = [
    {"group": "lake", "suites": "e2e-lake e2e-prepared e2e-activity"},
    {"group": "orders", "suites": "e2e-orders e2e-access-per-role e2e-plugin-area harness-check"},
    {"group": "tickets", "suites": "e2e-tickets e2e-one-id e2e-service-account e2e-archive"},
]
# The cluster runs (ruling 1066; the k3s window, ruling 935; step 3b).
CLUSTERS = [
    # The plain base install, with the chart installed first where Pod
    # Security's restricted level is enforced (v31b item 7; a pre-step of one
    # existing cluster job, this one; e2e/cluster/run.py enforced_install).
    # A first limit, the sum of its parts: the base install's 20 (the rule
    # below) and the enforced install's longest waits ahead of it, first run
    # answered and its pods Ready within 600 s of the install, and its
    # namespace gone within 300 s, 15 minutes.
    # Re-set by the rule below, down as well as up, once it has green runs.
    # The other base installs (external, ldap, oidc, each k3s) run without it.
    {"target": "e2e-cluster", "enforced": True, "timeout": 35},
    {"target": "e2e-cluster-external"},
    {"target": "e2e-cluster-ldap"},
    {"target": "e2e-cluster-oidc"},
    # The tolerant upgrade from the chart published last, with the proof
    # (the volumes' owners, backups on a claim, the registry, an edge
    # plugin's storage and `meridian backup` of it, a rollback to the
    # published chart and back). A first limit, from typical durations,
    # not the waits' bounds: the job's whole run on main before these
    # steps, 10.0 minutes (merge-queue run 48090195120), and the steps'
    # typical times, estimated from that run's Helm applies and Jobs, 12
    # minutes (the published chart rendered again 1, two Helm applies 2,
    # four backup and four crane Jobs 4, `meridian backup` 1, the rollback
    # and the second upgrade with their checks 2, the database started again
    # 2): 22, under 30. No install where restricted is enforced: the plain
    # base install alone runs that. Re-set by the rule below, down as well
    # as up, once it has green runs.
    {"target": "e2e-cluster-upgrade", "timeout": 30},
    {"target": "e2e-cluster-backup"},
    # Storage that takes no group: a deployment of the published chart of
    # its own on hostPath volumes, its backups on backup.path with the WAL
    # archive, and an edge plugin on an image that names no user, upgraded,
    # rolled back and upgraded again (e2e/cluster/run.py, on_host_paths).
    # A first limit, from typical durations, not the waits' bounds: the
    # cluster, the images and the platform before the run starts, 4.6
    # minutes (that same run's, to its first step); the deployment's
    # install, three Helm applies, a rollback and its teardown, 7 minutes,
    # estimated from that run's applies; its four backups' steps, the
    # archive's stanza twice, two backup Jobs and the database's rollout,
    # 3 minutes; the plugin's three states, 1 minute: 15.6, rounded up to
    # five. Re-set by the rule below, down as well as up, once it has green
    # runs.
    {"target": "e2e-cluster-host-paths", "timeout": 20},
    {"target": "e2e-cluster", "k3s": "v1.33.13-k3s2"},
    {"target": "e2e-cluster", "k3s": "v1.34.12-k3s1"},
    {"target": "e2e-cluster", "k3s": "v1.35.9-k3s1"},
    {"target": "e2e-cluster", "k3s": "v1.37.1-k3s1"},
    # Each job's limit in minutes (ci.yaml's default, 20, where none is
    # given): half again its slowest green run over 25 runs on c30d
    # (2026-11-19), rounded up to five, so a runner that dies frees the queue
    # soon; a red that runs past it still prints its logs and the watchdog's
    # as the limit ends it (ci.yaml). Slowest green: the
    # base installs 12.9 (external), scaled 18.9, reconfigure 21.1, failover
    # tolerant 16.9, failover ha 31.6.
    {"target": "e2e-cluster-scaled", "agents": 3, "timeout": 30},
    {"target": "e2e-cluster-reconfigure", "agents": 3, "timeout": 35},
    {"target": "e2e-cluster-failover", "profile": "tolerant", "timeout": 30},
    # The ha run in two, each on an install of its own with half the
    # failure classes (FAILURE=, in the order the whole run takes them); the
    # whole run on one install is failover-repeat's. Part 2 holds the writer
    # groups and rebalance, which run.py runs after every class it is asked
    # for only where `rebalance` is among them. Their halves, from the whole
    # run's classes on merge-queue run 48090195120: part 1, 647 s of
    # classes; part 2, 74 + 127 s of classes and 448 s of writer groups and
    # rebalance, 649 s. Each limit by the rule above, from the slowest green
    # whole run of 47 (33.7 minutes, run 47898105246): its install, to the
    # first class, 693 s; its part 1 classes, 624 s; its end, after the last
    # class, 94 s: 1411 s, 23.5 minutes; half again 35.3, so 40. Part 2 the
    # same: 693 + 618 + 94 = 1405 s, 23.4 minutes, so 40. Re-set by the rule,
    # down as well as up, once they have green runs.
    {"target": "e2e-cluster-failover", "profile": "ha", "part": 1, "agents": 3, "timeout": 40,
     "failure": "lake-writer,bor-writer,street-writer,instrument-writer,split-brain,node-freeze,node,zone,"
                "network-policy,db-primary,broker,bit-rot,torn-write,volume-lost,replica-rot,order-plugin,"
                "memory-pressure,noisy-plugin,apiserver"},
    {"target": "e2e-cluster-failover", "profile": "ha", "part": 2, "agents": 3, "timeout": 40,
     "failure": "standing-coordinator,write-ahead-bound,rebalance"},
    # The ha upgrade in place from the chart published last (v31b item 7,
    # the volume pods' upgrade proof), on the failover runs' cluster, now
    # with a fresh ha install where restricted is enforced before it, and a
    # rollback to the published chart and a second upgrade after it. A first
    # limit, the sum of its parts: the job's slowest green run on main
    # before these steps, 11.7 minutes (merge-queue runs of 2026-12-08), and
    # the added steps' longest waits, 55 minutes (the enforced install's
    # settle up to 900 s, its stanza up to 300 s and its uninstall up to
    # 300 s; the rollback and the second upgrade up to 900 s each): 66.7,
    # rounded up to five. Re-set by the rule above, down as well as up, once
    # it has green runs.
    {"target": "e2e-cluster-upgrade", "profile": "ha", "agents": 3, "timeout": 70},
]


def cluster_name(run: dict) -> str:
    """The job's name, as ci.yaml names it: a required check's name."""
    extra = ((f", {run['profile']}" if run.get("profile") else "") + (f", part {run['part']}" if run.get("part") else "")
             + (f", k3s {run['k3s']}" if run.get("k3s") else ""))
    return f"e2e-cluster-k3d ({run['target']}{extra})"


# ── The pull request's tier ────────────────────────────────────────────────

# Every pull request: the checks and lint, the images and the compile, the
# unit and integration tests, the stores' and the dashboards' suites, and one
# base install.
FAST = {
    "stages": ["tests dashboards", "stores"],
    "harness": [],
    "clusters": ["e2e-cluster-k3d (e2e-cluster)"],
}
FAILOVER = ["e2e-cluster-k3d (e2e-cluster-failover, tolerant)", "e2e-cluster-k3d (e2e-cluster-failover, ha, part 1)",
            "e2e-cluster-k3d (e2e-cluster-failover, ha, part 2)",
            "e2e-cluster-k3d (e2e-cluster-scaled)", "e2e-cluster-k3d (e2e-cluster-reconfigure)",
            "e2e-cluster-k3d (e2e-cluster-upgrade, ha)"]
ALL_CLUSTERS = [cluster_name(run) for run in CLUSTERS]
# What else a path the pull request touches selects, after the pre-push
# gate's map where it fits (the Makefile's PRE_PUSH_MAP). "full" is every job.
RULES: list[tuple[list[str], dict]] = [
    # CI itself, the build and the dependencies: everything, on the pull request.
    ([".github/*", "tools/ci_tier.py", "tools/ci-*", "tools/gate.py", "tools/free-runner-disk.sh",
      "Makefile", "Dockerfile", "Dockerfile.rust", "Cargo.toml", "Cargo.lock", "deny.toml"], {"full": True}),
    # The chart and the cluster harness: every cluster run.
    (["deploy/chart/*", "e2e/cluster/*", "deploy/database/*", "deploy/backup/*"], {"clusters": ALL_CLUSTERS}),
    # Failover, the stores' takeover and fencing, their migrations.
    (["e2e/failover/*", "crates/changes/*", "crates/member/src/member*", "crates/*/src/postgres.rs",
      "crates/*/migrations/*", "deploy/claims-ledger.json", "tools/claims.py"],
     {"clusters": FAILOVER + ["e2e-cluster-k3d (e2e-cluster-upgrade)", "e2e-cluster-k3d (e2e-cluster-backup)"]}),
    (["e2e/backup/*"],
     {"clusters": ["e2e-cluster-k3d (e2e-cluster-backup)"]}),
    (["crates/first-run/*", "e2e/first-run/*"],
     {"stages": ["sdk first-run image"], "clusters": ALL_CLUSTERS[:7]}),
    # The dashboard and the crates it is built from: its settings pages, its
    # ways in, the harness's suites.
    (["crates/dashboard-base/*", "crates/dashboard-sign-in/*", "crates/dashboard-admin/*", "crates/dashboard-pages/*",
      "crates/dashboard-mcp/*", "crates/dashboard-bin/*", "crates/dashboard-migrations/*", "e2e/settings-page/*",
      "e2e/dashboard/*", "e2e/plugin-page/*"],
     {"stages": ["settings-page"], "harness": ["lake", "orders", "tickets"],
      "clusters": ["e2e-cluster-k3d (e2e-cluster-oidc)", "e2e-cluster-k3d (e2e-cluster-ldap)",
                   "e2e-cluster-k3d (e2e-cluster-external)"]}),
    # The contract and what speaks it: the SDK stage and every harness suite.
    (["proto/*", "codegen/*", "Dockerfile.codegen", "crates/sidecar/*", "crates/grants/*", "crates/domain/*",
      "crates/bus/*", "crates/access/*", "e2e/interop/*", "e2e/book/*", "deploy/harness/*", "deploy/nats/*", "deploy/contract/*",
      "crates/analytics-engine/reference_cases/*"],
     {"stages": ["sdk first-run image"], "harness": ["lake", "orders", "tickets"]}),
    # Each store and its suites.
    (["crates/lake/*", "crates/lake-migrations/*", "crates/analytics/*", "crates/analytics-engine/*", "e2e/lake/*",
      "e2e/prepared/*", "e2e/activity/*"], {"harness": ["lake"]}),
    (["crates/bor/*", "crates/bor-migrations/*", "e2e/orders/*", "e2e/access-per-role/*", "e2e/plugin-area/*"],
     {"harness": ["orders"]}),
    (["crates/config/*", "crates/conductor/*", "crates/instrument/*", "crates/street/*",
      "crates/street-migrations/*", "e2e/tickets/*", "e2e/one-id/*", "e2e/service-account/*", "e2e/archive/*"],
     {"harness": ["tickets"]}),
    (["crates/member/*", "crates/*-bin/*", "crates/launcher/*"],
     {"stages": ["sdk first-run image"], "clusters": ALL_CLUSTERS[:7] + FAILOVER}),
]


def changed_files(base: str, head: str) -> list[str] | None:
    done = subprocess.run(["git", "diff", "--name-only", f"{base}...{head}"], capture_output=True, text=True)
    if done.returncode != 0:
        return None
    return [line for line in done.stdout.splitlines() if line.strip()]


def select(paths: list[str] | None) -> dict:
    """What a pull request touching `paths` runs; None reads as everything."""
    if paths is None:
        return {"full": True, "why": ["the pull request's changes could not be read: everything runs"]}
    chosen = {key: set(value) for key, value in FAST.items()}
    why = []
    for globs, adds in RULES:
        hit = sorted({p for p in paths for g in globs if fnmatch.fnmatch(p, g)})
        if not hit:
            continue
        why.append(f"{hit[0]}{' and others' if len(hit) > 1 else ''}: "
                   + ("everything" if adds.get("full") else
                      ", ".join(sorted(set(adds.get("stages", [])) | set(adds.get("harness", []))
                                       | set(adds.get("clusters", []))))))
        if adds.get("full"):
            return {"full": True, "why": why}
        for key in chosen:
            chosen[key] |= set(adds.get(key, []))
    return {"full": False, "why": why, **{k: sorted(v) for k, v in chosen.items()}}


# The head commit's trailer that asks a pull request for every job: so the
# push meant to merge can be run in full on purpose, never by default.
TIER_TRAILER = "Ci-Tier"


def asked_tier(head: str) -> str:
    """What the head commit's `Ci-Tier:` trailer asks for, or nothing."""
    done = subprocess.run(["git", "log", "-1", f"--format=%(trailers:key={TIER_TRAILER},valueonly,separator=%x2C)",
                           head], capture_output=True, text=True)
    if done.returncode != 0:
        return ""
    return ",".join(value.strip() for value in done.stdout.split(",") if value.strip())


def plan(event: str, paths: list[str] | None, base_ref: str = "", asked: str = "",
         proved_by: str = "") -> dict[str, str]:
    """The outputs a run's tier job writes: each tiered job's matrix and
    what is left to the queue, as JSON. A pull request into a branch other
    than main runs everything: no merge queue runs after it (ruling 205).
    So does one whose head commit asks for it (`Ci-Tier: full`). A merge
    queue's run that reuses run `proved_by`'s proof runs none of the table:
    `reuse` says so to every job, and the jobs that carry a check's name
    carry every harness group's and cluster run's."""
    if event != "pull_request":
        chosen = {"full": True, "why": [f"{event}: everything runs"]}
    elif base_ref and base_ref != "main":
        chosen = {"full": True, "why": [f"a pull request into {base_ref}, which has no merge queue: everything runs"]}
    elif asked == "full":
        chosen = {"full": True, "why": [f"the head commit's `{TIER_TRAILER}: full` trailer: everything runs"]}
    else:
        chosen = select(paths)
    every = chosen["full"]
    stages = [leg for leg in STAGE_LEGS if every or leg["stage"] in chosen["stages"]]
    harness = [g for g in HARNESS_GROUPS if every or g["group"] in chosen["harness"]]
    clusters = [run for run in CLUSTERS if every or cluster_name(run) in chosen["clusters"]]
    left_harness = [g for g in HARNESS_GROUPS if g not in harness]
    left_clusters = [run for run in CLUSTERS if run not in clusters]
    out = {
        "full": "true" if every else "false",
        "stages": json.dumps({"include": stages}),
        "stage_names": json.dumps([leg["stage"] for leg in stages]),
        "harness": json.dumps({"include": harness}),
        "harness_any": "true" if harness else "false",
        "harness_left": json.dumps({"include": left_harness}),
        "harness_left_any": "true" if left_harness else "false",
        "clusters": json.dumps({"include": clusters}),
        "clusters_left": json.dumps({"include": left_clusters}),
        "clusters_left_any": "true" if left_clusters else "false",
        "why": json.dumps(chosen["why"]),
        "reuse": "false",
        "proved_by": "",
    }
    if event == "merge_group" and proved_by.isdigit():
        out.update({
            "reuse": "true",
            "proved_by": proved_by,
            "harness_left": json.dumps({"include": HARNESS_GROUPS}),
            "harness_left_any": "true",
            "clusters_left": json.dumps({"include": CLUSTERS}),
            "clusters_left_any": "true",
            "why": json.dumps([f"run {proved_by} proved this tree on these inputs: no job of the table runs again"]),
        })
    return out


def left(out: dict[str, str]) -> str:
    """A plan's jobs left to the merge queue, by their checks' names: the
    stage legs, harness groups and cluster runs it does not run, and the
    queue-only jobs. The harness and cluster ones still report a passed
    check (e2e-harness-left, e2e-cluster-left: a required check must pass),
    so the run's summary says plainly that they did not run."""
    if out.get("reuse") == "true":
        return (f"### Proved by run {out['proved_by']}\n\nNo job of the table runs in this run: run "
                f"{out['proved_by']} ran every one on this tree and these outside inputs, and each succeeded.")
    if out["full"] == "true":
        return "### Left to the merge queue\n\nNone: every job runs in this run."
    ran = set(json.loads(out["stage_names"]))
    names = [f"ci-local ({leg['stage']})" for leg in STAGE_LEGS if leg["stage"] not in ran]
    names += [f"e2e-harness ({g['group']}) -- shows as passed, not run" for g in json.loads(out["harness_left"])["include"]]
    names += [f"{cluster_name(r)} -- shows as passed, not run" for r in json.loads(out["clusters_left"])["include"]]
    names += ["e2e-cluster-k3d (e2e-cluster, arm64)", "release-candidate", "claims-check"]
    return (f"### Left to the merge queue: {len(names)} jobs not run here\n\n"
            "A green pull request does not mean these ran; the merge queue runs every one.\n\n"
            + "\n".join(f"- {name}" for name in names))


# ── The run's outside inputs ───────────────────────────────────────────────

# What a run reads from outside its own tree, read once by the tier job and
# by every job from there: the CLI's and the platform's commits at their
# main, the SDK's at the ref tools/ci-sdk.sh chose, and the version of the
# chart published last, which the upgrade run starts from.
INPUTS = ("cli", "platform", "sdk", "chart")
SHA = re.compile(r"^[0-9a-f]{40}$")
CHART_VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.+-]+)?$")


def valid_input(name: str, value: str) -> bool:
    return bool((CHART_VERSION if name == "chart" else SHA).match(value or ""))


def inputs(read: dict[str, str], sdk_ref: str) -> dict[str, str]:
    """The tier job's outputs for what it read: each input as read, or
    empty where it was not read or is not what it should be; and the ref
    the jobs check the SDK out at, its commit where read."""
    out = {name: (read.get(name, "").strip() if valid_input(name, read.get(name, "").strip()) else "")
           for name in INPUTS}
    out["sdk_ref"] = out["sdk"] or sdk_ref
    out["unread"] = " ".join(name for name in INPUTS if not out[name])
    return out


# ── The proof: every job passed on this tree ───────────────────────────────

# A run that ran every job, each to success, records that on the release
# candidate it tags, tested-<tree>: the list's annotations, under this
# prefix, name the tree, the commit the branch carried, the run, its event
# and attempt, the outside inputs it read and when it finished. Written by
# the job that tags, last in the run, and only by a run that proves the
# whole table: a pull request's run from this repository or the merge
# queue's, on its first attempt, its plan everything, every job of
# PROOF_JOBS succeeded. A tag written again by any other run carries no
# proof, so it can only be lost, never made up.
PROOF_PREFIX = "dev.open-meridian.ci.proof."
PROOF_FORMAT = "1"
PROOF_EVENTS = ("pull_request", "merge_group")
# Every job of the full table, by its id in ci.yaml: `check` holds the
# workflow's jobs to this list, so a job added there is added here.
PROOF_JOBS = ["tier", "static", "images", "compile", "stages", "e2e-harness", "e2e-cluster-k3d",
              "e2e-cluster-arm64", "claims-check", "footprint-judge", "ci-local"]
# Jobs that report a check the run leaves to the queue; never in a full run.
CARRIERS = ["e2e-harness-left", "e2e-cluster-left"]
WHEN = "%Y-%m-%dT%H:%M:%SZ"


def proof_record(event: str, attempt: str, same_repo: bool, full: str, needs: dict, tree: str, commit: str,
                 run: str, repository: str, read: dict[str, str],
                 now: datetime.datetime) -> tuple[dict[str, str] | None, str]:
    """The proof a run records on its candidate, or None and why not."""
    if event not in PROOF_EVENTS:
        return None, f"a {event} run proves nothing for the merge queue"
    if event == "pull_request" and not same_repo:
        return None, "a pull request's run from a fork proves nothing"
    if attempt != "1":
        return None, f"attempt {attempt} of a run proves nothing: only a first attempt does"
    if full != "true":
        return None, "this run's plan was not every job"
    for job in PROOF_JOBS:
        result = (needs.get(job) or {}).get("result", "not run")
        if result != "success":
            return None, f"{job} was {result}: a proof needs every job to have succeeded"
    if not (SHA.match(tree) and SHA.match(commit) and run.isdigit() and repository):
        return None, "this run's tree, commit, run or repository could not be read"
    unread = [name for name in INPUTS if not valid_input(name, read.get(name, ""))]
    if unread:
        return None, f"this run's {' '.join(unread)} was not read, so what it ran on is not known"
    record = {"format": PROOF_FORMAT, "tree": tree, "commit": commit, "run": run, "attempt": attempt,
              "event": event, "repository": repository, "time": now.strftime(WHEN),
              **{name: read[name] for name in INPUTS}}
    return {PROOF_PREFIX + key: value for key, value in record.items()}, f"run {run} proves tree {tree}"


def withdraw_wanted(needs) -> tuple[bool, str]:
    """Whether a run takes the proof of its tree off its candidates: where
    a job of the table failed, on any event, tier or attempt, or where the
    jobs' results cannot be read; not where every one succeeded, nor where
    they were only cancelled or skipped."""
    if not isinstance(needs, dict):
        return True, "this run's jobs could not be read: the proof of its tree is withdrawn"
    failed = [job for job in PROOF_JOBS if isinstance(needs.get(job), dict) and needs[job].get("result") == "failure"]
    if failed:
        return True, f"{failed[0]} failed on this tree: the proof of it is withdrawn"
    return False, "no job of the table failed on this tree: a proof of it stands"


def git_out(*args: str) -> str:
    done = subprocess.run(["git", *args], capture_output=True, text=True)
    return done.stdout.strip() if done.returncode == 0 else ""


def carried() -> str:
    """The commit the branch carried: the merge's second parent, as
    tools/release-candidate.sh names it, or the commit itself."""
    return git_out("rev-parse", "HEAD^2") or git_out("rev-parse", "HEAD")


# ── The queue reuses a proof: all or nothing ───────────────────────────────

# The merge queue's run reuses an earlier run's proof of its tree, and runs
# none of the table again, only where every one of these holds; anything
# else, an error reading the candidate included, runs everything. The queue
# commit merges one pull request onto its base; its diff touches none of the
# files that write or read the proof; the outside inputs this run read are
# all read and the proof's; and both candidates, tested-<tree>, carry the
# same proof, from a first attempt of a pull request's or the queue's run in
# this repository, younger than PROOF_MAX_AGE, naming this tree and the
# commit the branch carried, and say a version naming that commit as
# publish does, by its first COMMIT_ABBREV characters, which publish
# promotes. ci-local reads the proof again before it passes.
PROOF_MAX_AGE = datetime.timedelta(hours=24)
VERIFY_WITHIN = datetime.timedelta(hours=1)
GUARDED = (".github/*", "tools/ci_tier.py", "tools/release-candidate.sh")
CANDIDATES = ("meridian-runtime", "meridian-analytics")
PROOF_KEYS = ("format", "tree", "commit", "run", "attempt", "event", "repository", "time", *INPUTS)
# The characters of a commit a version names (release-candidate.sh version)
# and publish compares and tags (publish.yaml): one length in every place,
# never git's own, which grows with a checkout's objects.
COMMIT_ABBREV = 7
# Each read of a candidate, at most; the tier job's step that reads both
# has a limit they fit inside (`check`).
READ_SECONDS = 20


def guarded(changed: list[str] | None) -> str:
    """Why changes to these paths may not reuse a proof, or nothing."""
    if changed is None:
        return "the queue's changes could not be read"
    hit = sorted({path for path in changed for glob in GUARDED if fnmatch.fnmatch(path, glob)})
    if hit:
        return f"the queue's changes touch {hit[0]}, which writes or reads the proof"
    return ""


def proof_of(candidate: dict | None) -> dict[str, str] | None:
    """A candidate's proof, its annotations under PROOF_PREFIX, or None."""
    annotations = (candidate or {}).get("annotations")
    if not isinstance(annotations, dict):
        return None
    proof = {key[len(PROOF_PREFIX):]: value for key, value in annotations.items()
             if isinstance(key, str) and key.startswith(PROOF_PREFIX) and isinstance(value, str)}
    return proof or None


def refuse_proof(proof: dict[str, str], tree: str, commit: str, repository: str, current: dict[str, str],
                 now: datetime.datetime) -> str:
    """Why a proof does not hold for this run, or nothing where it does."""
    missing = [key for key in PROOF_KEYS if not proof.get(key)]
    if missing:
        return f"it names no {' '.join(missing)}"
    if proof["format"] != PROOF_FORMAT:
        return f"it is of format {proof['format']}, not {PROOF_FORMAT}"
    if proof["tree"] != tree:
        return f"it proves tree {proof['tree']}, not this run's {tree}"
    if proof["event"] not in PROOF_EVENTS:
        return f"it is a {proof['event']} run's"
    if proof["attempt"] != "1":
        return f"it is attempt {proof['attempt']}'s, not a first attempt's"
    if proof["repository"] != repository:
        return f"it is {proof['repository']}'s, not {repository}'s"
    if proof["commit"] != commit:
        return f"it names commit {proof['commit']}, not {commit}, the commit the branch carried"
    if not proof["run"].isdigit():
        return f"it names run {proof['run']}"
    for name in INPUTS:
        if proof[name] != current[name]:
            return f"its {name} is {proof[name]}, and this run read {current[name]}"
    try:
        when = datetime.datetime.strptime(proof["time"], WHEN).replace(tzinfo=datetime.timezone.utc)
    except ValueError:
        return f"its time {proof['time']} could not be read"
    if when > now:
        return f"its time {proof['time']} is after this run's"
    if now - when > PROOF_MAX_AGE:
        return f"it is from {proof['time']}, older than {PROOF_MAX_AGE}"
    return ""


def decide(event: str, base: str, first_parent: str, changed: list[str] | None, tree: str, commit: str,
           repository: str, current: dict[str, str], reader, now: datetime.datetime) -> tuple[str, str]:
    """The run whose proof this merge-queue run reuses, or nothing, and why.
    `reader(tree, image)` is a candidate as `release-candidate.sh read` says
    it, or None where it could not be read."""
    if event != "merge_group":
        return "", f"a {event} run reuses nothing"
    if not (SHA.match(base) and first_parent == base):
        return "", "the queue commit is not one pull request merged onto its base: everything runs"
    touched = guarded(changed)
    if touched:
        return "", f"{touched}: everything runs"
    unread = [name for name in INPUTS if not valid_input(name, current.get(name, ""))]
    if unread:
        return "", f"this run's {' '.join(unread)} was not read: everything runs"
    if not (SHA.match(tree) and SHA.match(commit)):
        return "", "this run's tree or commit could not be read: everything runs"
    proofs = []
    for image in CANDIDATES:
        candidate = reader(tree, image)
        if candidate is None:
            return "", f"{image}:tested-{tree} could not be read: everything runs"
        # promote's own rule: the version ends in +<the commit's first
        # COMMIT_ABBREV characters>, as publish names it.
        version = candidate.get("version") if isinstance(candidate, dict) else None
        if not (isinstance(version, str) and version.endswith("+" + commit[:COMMIT_ABBREV])):
            return "", f"{image}:tested-{tree} says version {version!r}, which does not name {commit}: everything runs"
        proof = proof_of(candidate)
        if proof is None:
            return "", f"{image}:tested-{tree} carries no proof: everything runs"
        why = refuse_proof(proof, tree, commit, repository, current, now)
        if why:
            return "", f"{image}:tested-{tree}'s proof does not hold: {why}: everything runs"
        proofs.append(proof)
    if any(proof != proofs[0] for proof in proofs):
        return "", "the candidates carry different proofs: everything runs"
    return proofs[0]["run"], f"run {proofs[0]['run']} proved tree {tree} on these inputs at {proofs[0]['time']}"


def read_candidate(tree: str, repository: str, command: tuple[str, ...] = ("tools/release-candidate.sh",),
                   seconds: int = READ_SECONDS) -> dict | None:
    """`release-candidate.sh read`'s answer, or None on any failure."""
    try:
        done = subprocess.run([*command, "read", tree, repository], capture_output=True, text=True, timeout=seconds)
        answer = json.loads(done.stdout) if done.returncode == 0 else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None
    return answer if isinstance(answer, dict) else None


def said(run: str, why: str, now: datetime.datetime) -> tuple[str, str]:
    """What the reuse step says: for $GITHUB_OUTPUT, one `proved_by=`
    line, a run's digits or empty, and a `decided_at=` line; for the log,
    why, escaped to one line. No text a candidate holds adds a line to
    either."""
    run = run if re.fullmatch(r"[0-9]+", run) else ""
    return f"proved_by={run}\ndecided_at={now.strftime(WHEN)}", f"ci-tier reuse: {json.dumps(why)}"


def verify(proved_by: str, decided_at: str, decide_again, now: datetime.datetime) -> str:
    """ci-local's: why a run told to reuse run `proved_by`'s proof at
    `decided_at` may not, or nothing where the proof still holds then.
    `decide_again(at)` is decide()'s answer at that time."""
    if not proved_by.isdigit():
        return f"the tier job named no run, {proved_by!r}"
    try:
        at = datetime.datetime.strptime(decided_at, WHEN).replace(tzinfo=datetime.timezone.utc)
    except ValueError:
        return f"the tier job's time {decided_at!r} could not be read"
    if not (datetime.timedelta(0) <= now - at <= VERIFY_WITHIN):
        return f"the tier job decided at {decided_at}, not within {VERIFY_WITHIN} before now"
    run, why = decide_again(at)
    if run != proved_by:
        return f"read again, the proof does not hold: {why}"
    return ""


# ── The table and the check ────────────────────────────────────────────────

JOBS_UNTIERED = ["ci-local (checks)", "ci-local (lint)", "ci-local (images)", "ci-local (compile)", "ci-local"]


def table() -> str:
    rows = ["| job | today | pull request into main (fast tier) | merge queue, and a pull request into a stage branch |",
            "|---|---|---|---|"]
    for name in JOBS_UNTIERED:
        rows.append(f"| {name} | runs | runs | runs |")
    for leg in STAGE_LEGS:
        fast = "runs" if leg["stage"] in FAST["stages"] else "by path"
        rows.append(f"| ci-local ({leg['stage']}) | runs | {fast} | runs |")
    for g in HARNESS_GROUPS:
        rows.append(f"| e2e-harness ({g['group']}) | runs | by path | runs |")
    for name in ALL_CLUSTERS:
        rows.append(f"| {name} | runs | {'runs' if name in FAST['clusters'] else 'by path'} | runs |")
    rows.append("| e2e-cluster-k3d (e2e-cluster, arm64) | runs | queue only | runs |")
    for name in ("release-candidate", "footprint-judge", "claims-check"):
        rows.append(f"| {name} | runs | {'runs' if name == 'footprint-judge' else 'queue only'} | runs |")
    return "\n".join(rows)


def makefile_stages(makefile: pathlib.Path) -> list[str]:
    text = makefile.read_text(encoding="utf-8")
    line = re.search(r"^ci-local:([^\n]*)$", text, re.M)
    return [s.removeprefix("stage-") for s in (line.group(1).split() if line else []) if s.startswith("stage-")]


def jobs_of(text: str) -> dict[str, str]:
    """Each job of a workflow, by its id, as its text: a line scanner, as
    tools/ci_mirror_check.py's, so the check needs no YAML parser."""
    body = text.split("\njobs:\n", 1)[-1]
    jobs = {}
    for block in re.split(r"(?m)^  (?=[A-Za-z0-9_.-]+:[ \t]*$)", body):
        found = re.match(r"([A-Za-z0-9_.-]+):[ \t]*\n", block)
        if found:
            jobs[found.group(1)] = block
    return jobs


def job_needs(block: str) -> list[str]:
    """The jobs a job's `needs:` names, one or a list."""
    found = re.search(r"(?m)^    needs:[ \t]*(\[[^\]]*\]|\S+)", block)
    if not found:
        return []
    return [name.strip() for name in found.group(1).strip("[]").split(",") if name.strip()]


# Where each job reads the run's outside inputs from the tier job.
READS_INPUTS = [
    ("images", "ref: ${{ needs.tier.outputs.cli }}"),
    ("images", "ref: ${{ needs.tier.outputs.sdk_ref }}"),
    ("stages", "ref: ${{ needs.tier.outputs.sdk_ref }}"),
    ("e2e-harness", "ref: ${{ needs.tier.outputs.sdk_ref }}"),
    ("e2e-cluster-k3d", "ref: ${{ needs.tier.outputs.platform }}"),
    ("e2e-cluster-k3d", "CHART: ${{ needs.tier.outputs.chart }}"),
    ("e2e-cluster-arm64", "ref: ${{ needs.tier.outputs.platform }}"),
    ("tier", "tools/ci_tier.py inputs"),
]


# The jobs whose failure keeps a change off main and its candidate untagged,
# besides ci-local's stages: the claims ledger's check and the footprint's
# judge run on the cluster jobs' measurements, so they gate both.
GATING = ["claims-check", "footprint-judge"]


# What a merge queue's run that reuses a proof runs: the tier job, the
# checks stage and ci-local, which reads the proof again. Every other job of
# the table, and the job that tags, is skipped by the tier job's `reuse`.
REUSE_GATE = "needs.tier.outputs.reuse != 'true'"
REUSE_RUNS = ["tier", "static", "ci-local"]


def job_if(block: str) -> str:
    """A job's own `if:`, folded or on one line."""
    found = re.search(r"(?ms)^    if:(.*?)(?=^    [A-Za-z_-]+:)", block)
    return " ".join(found.group(1).split()) if found else ""


def step_of(block: str, step_id: str) -> str:
    """A job's step by its `id:`, as its text, or nothing."""
    for step in re.split(r"(?m)^      - ", block):
        if re.search(rf"(?m)^(?:        )?id: {re.escape(step_id)}[ \t]*$", step):
            return step
    return ""


def limits(text: str, indent: int) -> list[int]:
    """The `timeout-minutes:` at this indent: a job's (4) or its steps' (8)."""
    return [int(n) for n in re.findall(rf"(?m)^{' ' * indent}timeout-minutes: ([0-9]+)[ \t]*$", text)]


def read_seconds(step: str) -> int:
    """The longest a step's bounded reads take together: each `timeout N`,
    once for each call of a function that holds one."""
    total = 0
    for name, seconds in re.findall(r"(\w+)\(\) \{ timeout ([0-9]+)", step):
        total += int(seconds) * len(re.findall(rf"\b{name} ", step))
    body = re.sub(r"\w+\(\) \{[^}]*\}", "", step)
    return total + sum(int(n) for n in re.findall(r"\btimeout ([0-9]+)", body))


# The jobs that carry a check's name, each run only where the plan leaves it
# one: a pull request's tier, or a queue's run that reuses a proof.
CARRIER_IF = {"e2e-harness-left": "${{ needs.tier.outputs.harness_left_any == 'true' }}",
              "e2e-cluster-left": "${{ needs.tier.outputs.clusters_left_any == 'true' }}"}
# ci-local's reuse branch: only a merge queue's run whose plan is every job,
# and only where the tier job and the checks stage succeeded.
REUSE_PASSES = ['[ "$EVENT" = merge_group ] && [ "$FULL" = true ]',
                '[.tier, .static] | all(.result == "success")']
# The tier job's steps no limit of theirs bounds -- its checkout, the SDK's
# ref, the token, helm, buildx and the plan, about ten seconds together on
# a run today -- in minutes: the job's limit holds its bounded steps' and
# these, so a lookup that runs out of time runs everything, never red.
TIER_SET_UP_MINUTES = 2
# The files that write and read the proof, the same blobs at the queue
# commit and its base, or no reuse: read by the proof step (else everything
# runs) and again by ci-local (else red), so a change to them never decides
# its own guard. Any read that fails is a difference.
BLOB_GUARD = ['for path in tools/ci_tier.py tools/release-candidate.sh; do',
              'at_base=$(git rev-parse -q --verify "$BASE:$path") && at_head=$(git rev-parse -q --verify "HEAD:$path")',
              '&& [ "$at_base" = "$at_head" ] \\']
BLOB_GUARD_FULL = '|| { echo "ci-tier reuse: $path is not the base\'s: everything runs" >&2; exit 0; }'
BLOB_GUARD_RED = '|| { echo "::error::$path is not the base\'s: a change to it never reuses a proof"; exit 1; }'
# The queue commit holds the tree of the commit its branch carried, which
# publish promotes, or the queue's run fails: a branch behind main.
TREE_CHECK = ["HEAD^2^{tree}", "merge_group", "exit 1", "behind main: the queue will refuse it"]
# The job that takes the proof of a run's tree off its candidates where a
# job of the table failed: last, on every run of this repository, whatever
# came before, and able to write the candidates.
WITHDRAW_JOB = "proof-withdraw"


def abbrev_check(stamp: str, publish: str) -> list[str]:
    """The release candidate's version (release-candidate.sh) and publish
    (publish.yaml) name the commit by the same COMMIT_ABBREV characters."""
    missed = []
    if f'git rev-parse --short={COMMIT_ABBREV} "$carried"' not in stamp:
        missed.append(f"release-candidate.sh's version does not name the commit by --short={COMMIT_ABBREV}")
    named = re.findall(r"sha=\$\(git rev-parse --short(=[0-9]+)? HEAD\)", publish)
    if not named or any(n != f"={COMMIT_ABBREV}" for n in named):
        missed.append(f"publish.yaml does not name every commit it compares and tags by --short={COMMIT_ABBREV}")
    return missed


def check(workflow: pathlib.Path, makefile: pathlib.Path) -> list[str]:
    root = makefile.resolve().parent
    return (check_text(workflow.read_text(encoding="utf-8"), makefile_stages(makefile))
            + abbrev_check((root / "tools/release-candidate.sh").read_text(encoding="utf-8"),
                           (root / ".github/workflows/publish.yaml").read_text(encoding="utf-8")))


def check_text(text: str, local_stages: list[str]) -> list[str]:
    missed = []
    queue = plan("merge_group", [])
    if queue["full"] != "true":
        missed.append("the merge queue's plan is not every job")
    if json.loads(queue["stages"])["include"] != STAGE_LEGS:
        missed.append("the merge queue's plan leaves a stage leg out")
    if json.loads(queue["harness"])["include"] != HARNESS_GROUPS:
        missed.append("the merge queue's plan leaves a harness group out")
    if json.loads(queue["clusters"])["include"] != CLUSTERS:
        missed.append("the merge queue's plan leaves a cluster run out")
    in_legs = {s for leg in STAGE_LEGS for s in leg["stage"].split()}
    for stage in local_stages:
        if stage != "harness" and stage not in in_legs and stage not in STAGES_ALWAYS:
            missed.append(f"ci-local's stage {stage} runs in neither tier")
    # The stage legs stay a static matrix (ci_mirror_check reads them): the
    # same legs as here, each run or left by the plan.
    legs = re.search(r"^  stages:\n(.*?)\n    steps:", text, re.S | re.M)
    named = re.findall(r"^\s+- stage: (.+?)\s*$", legs.group(1), re.M) if legs else []
    if named != [leg["stage"] for leg in STAGE_LEGS]:
        missed.append(f"ci.yaml's stage legs {named} are not this file's {[leg['stage'] for leg in STAGE_LEGS]}")
    for needle, what in (
        ("contains(fromJSON(needs.tier.outputs.stage_names), matrix.stage)", "each stage leg run or left by the plan"),
        ("matrix: ${{ fromJSON(needs.tier.outputs.harness) }}", "the harness groups' matrix from the plan"),
        ("matrix: ${{ fromJSON(needs.tier.outputs.clusters) }}", "the cluster runs' matrix from the plan"),
        ("tools/ci_tier.py plan", "the tier job running the plan"),
        ('--base-ref "$BASE_REF"', "the plan told the branch a pull request merges into"),
        ("needs.tier.outputs.harness_any != 'false'", "the harness job run unless the plan says none"),
        ("needs.tier.outputs.full != 'false'", "the arm64 run run unless the plan says the pull request's tier"),
        ("every job of the merge queue's run succeeded", "ci-local failing a queue run where a job did not succeed"),
    ):
        if needle not in text:
            missed.append(f"ci.yaml does not hold {what} ({needle})")
    jobs = jobs_of(text)
    for job, needle in READS_INPUTS:
        if needle not in jobs.get(job, "") or (job != "tier" and "tier" not in job_needs(jobs.get(job, ""))):
            missed.append(f"ci.yaml's {job} does not read the run's outside inputs from the tier job ({needle})")
    # The proof: every job of the full table, and no other, is one the job
    # that tags waits on and holds to success before it writes one.
    table_jobs = set(jobs) - set(CARRIERS) - {"release-candidate", WITHDRAW_JOB}
    if table_jobs != set(PROOF_JOBS):
        missed.append(f"ci.yaml's jobs {sorted(table_jobs ^ set(PROOF_JOBS))} are not both in the workflow and in "
                      "PROOF_JOBS: a proof must name every job of the full table")
    for job in sorted(set(PROOF_JOBS) - set(job_needs(jobs.get("release-candidate", "")))):
        missed.append(f"ci.yaml's release-candidate does not wait on {job}, so its proof cannot hold it to success")
    for needle in ("tools/ci_tier.py proof", "release-candidate.sh tag --proof", "NEEDS: ${{ toJSON(needs) }}",
                   "ATTEMPT: ${{ github.run_attempt }}"):
        if needle not in jobs.get("release-candidate", ""):
            missed.append(f"ci.yaml's release-candidate does not write the proof as the plan says ({needle})")
    for job in ("ci-local", "release-candidate"):
        for gate in GATING:
            if gate not in job_needs(jobs.get(job, "")):
                missed.append(f"ci.yaml's {job} does not wait on {gate}: a failed one would not keep the change off main")
    # The reuse of a proof: all or nothing, read again by ci-local.
    reused = plan("merge_group", [], proved_by="1")
    if (reused["reuse"] != "true" or json.loads(reused["harness_left"])["include"] != HARNESS_GROUPS
            or json.loads(reused["clusters_left"])["include"] != CLUSTERS):
        missed.append("a merge queue's plan that reuses a proof does not carry every harness group's and cluster run's check")
    if plan("merge_group", [])["reuse"] != "false" or plan("pull_request", [], proved_by="1")["reuse"] != "false":
        missed.append("a plan reuses a proof where no merge queue's run found one")
    for job in [j for j in PROOF_JOBS if j not in REUSE_RUNS] + ["release-candidate"]:
        if REUSE_GATE not in job_if(jobs.get(job, "")) or "tier" not in job_needs(jobs.get(job, "")):
            missed.append(f"ci.yaml's {job} is not skipped by the tier job's `reuse` ({REUSE_GATE}): "
                          "a reuse must run none of the table")
    for job, needle in (
        ("tier", "tools/ci_tier.py reuse"),
        ("tier", '${PROVED_BY:+--proved-by "$PROVED_BY"}'),
        ("tier", "reuse: ${{ steps.plan.outputs.reuse }}"),
        ("static", "RUN_STAGE: ${{ matrix.stage == 'checks' || needs.tier.outputs.reuse != 'true' }}"),
        ("ci-local", "tools/ci_tier.py reuse --verify"),
        ("ci-local", 'all(.result == "skipped")'),
        *((carrier, "PROVED_BY: ${{ needs.tier.outputs.proved_by }}") for carrier in CARRIERS),
    ):
        if needle not in jobs.get(job, ""):
            missed.append(f"ci.yaml's {job} does not hold the reuse of a proof as the plan says ({needle})")
    for needle in REUSE_PASSES:
        if needle not in jobs.get("ci-local", ""):
            missed.append(f"ci.yaml's ci-local passes a reuse without holding it to a queue's run whose tier job "
                          f"and checks stage succeeded ({needle})")
    for job in sorted(set(PROOF_JOBS) - {"ci-local"} - set(GATING) - set(job_needs(jobs.get("ci-local", "")))):
        missed.append(f"ci.yaml's ci-local does not wait on {job}, so neither the queue nor a reuse holds it")
    for carrier, gate in CARRIER_IF.items():
        if job_if(jobs.get(carrier, "")) != gate or job_needs(jobs.get(carrier, "")) != ["tier"]:
            missed.append(f"ci.yaml's {carrier} does not run only where the plan leaves it a check (if: {gate})")
    # The lookup: the files that write and read the proof the base's, read
    # before it (else everything runs) and again by ci-local (else red);
    # and a step that fails or runs out of time names no run, inside the
    # job's limit.
    tier = jobs.get("tier", "")
    proof, read = step_of(tier, "proof"), step_of(tier, "inputs")
    for needle in BLOB_GUARD + [BLOB_GUARD_FULL, "continue-on-error: true"]:
        if needle not in proof:
            missed.append(f"ci.yaml's tier job does not look for a proof as the plan says ({needle})")
    if BLOB_GUARD[0] in proof and "tools/ci_tier.py reuse" in proof and (
            proof.index(BLOB_GUARD[0]) > proof.index("tools/ci_tier.py reuse")):
        missed.append("ci.yaml's tier job looks for a proof before it holds the files that read it to the base's")
    for needle in BLOB_GUARD + [BLOB_GUARD_RED]:
        if needle not in jobs.get("ci-local", ""):
            missed.append(f"ci.yaml's ci-local passes a reuse without holding the files that read the proof to the "
                          f"base's ({needle})")
    # A queue commit whose tree is not its branch's fails the run.
    for needle in TREE_CHECK:
        if needle not in step_of(tier, "tree"):
            missed.append(f"ci.yaml's tier job does not fail a queue commit whose tree is not its branch's ({needle})")
    # The proof withdrawn where a job of the table failed: last, always, on
    # every job of the table, able to write the candidates.
    withdraw = jobs.get(WITHDRAW_JOB, "")
    for job in sorted(set(PROOF_JOBS) - set(job_needs(withdraw))):
        missed.append(f"ci.yaml's {WITHDRAW_JOB} does not wait on {job}, so its failure would not withdraw the proof")
    if not job_if(withdraw).startswith("${{ always()"):
        missed.append(f"ci.yaml's {WITHDRAW_JOB} does not run whatever came before it (if: always())")
    for needle in ("packages: write", "NEEDS: ${{ toJSON(needs) }}", "tools/ci_tier.py withdraw",
                   "tools/release-candidate.sh withdraw", "meridian-runtime meridian-analytics",
                   "re-queue only on a new head commit"):
        if needle not in withdraw:
            missed.append(f"ci.yaml's {WITHDRAW_JOB} does not withdraw the proof as the plan says ({needle})")
    if len(limits(proof, 8)) != 1 or len(limits(read, 8)) != 1:
        missed.append("ci.yaml's tier job does not bound its steps that read: the proof's and the inputs'")
    elif not (len(CANDIDATES) * READ_SECONDS < 60 * limits(proof, 8)[0]
              and read_seconds(read) < 60 * limits(read, 8)[0]):
        missed.append("ci.yaml's tier job's reads do not fit inside their steps' limits")
    if len(limits(tier, 4)) != 1 or sum(limits(tier, 8)) + TIER_SET_UP_MINUTES > limits(tier, 4)[0]:
        missed.append(f"ci.yaml's tier job's step limits {limits(tier, 8)} and {TIER_SET_UP_MINUTES} minutes' set-up "
                      f"do not fit inside its limit {limits(tier, 4)}: a slow lookup would turn the run red")
    static = jobs.get("static", "")
    if static.count("if: env.RUN_STAGE == 'true'") != len(re.findall(r"(?m)^      - (?:name|uses):", static)) - 1:
        missed.append("ci.yaml's static runs a step on a reuse other than the checks stage's")
    return missed


# ── The planted cases: what the queue must never take as a proof ──────────

T1, T2 = "1" * 40, "2" * 40                 # trees
HEAD_SHA, OTHER_SHA = "a" * 40, "b" * 40    # commits the branch carried
READ = {"cli": "c" * 40, "platform": "d" * 40, "sdk": "e" * 40, "chart": "0.1.512"}
NOW = datetime.datetime(2026, 11, 30, 12, 0, 0, tzinfo=datetime.timezone.utc)


def green(**result: str) -> dict:
    """Every job of the table succeeded, but those named."""
    return {job: {"result": result.get(job.replace("-", "_"), "success")} for job in PROOF_JOBS}


def written(**changed) -> tuple[dict[str, str] | None, str]:
    """The proof a full, green, first-attempt pull request's run from this
    repository writes, with the changes named."""
    run = dict(event="pull_request", attempt="1", same_repo=True, full="true", needs=green(), tree=T1,
               commit=HEAD_SHA, run="46430261544", repository="open-meridian/meridian-core", read=dict(READ),
               now=NOW - datetime.timedelta(hours=1))
    run.update(changed)
    return proof_record(**run)


def planted_writes() -> list[tuple[str, bool]]:
    """Each case, and whether it was refused as it must be: no proof."""
    return [
        ("2: a fast-tier pull request's run (its plan not every job) records no proof",
         written(full="false")[0] is None),
        ("3: a run with a failed job records no proof", written(needs=green(e2e_cluster_k3d="failure"))[0] is None),
        ("3: a run with a job cancelled by a newer push records no proof",
         written(needs=green(stages="cancelled"))[0] is None),
        ("3: a run with a job that timed out records no proof", written(needs=green(e2e_harness="failure"))[0] is None),
        ("3: a run with a job skipped (a fast tier's placeholder) records no proof",
         written(needs=green(e2e_cluster_arm64="skipped"))[0] is None),
        ("3: a run whose job's result is not given records no proof",
         written(needs={job: r for job, r in green().items() if job != "compile"})[0] is None),
        ("4: a run whose claims-check failed records no proof", written(needs=green(claims_check="failure"))[0] is None),
        ("4: a run whose footprint-judge failed records no proof",
         written(needs=green(footprint_judge="failure"))[0] is None),
        ("5: a run green on attempt 2 records no proof", written(attempt="2")[0] is None),
        ("6: a workflow_dispatch run records no proof", written(event="workflow_dispatch")[0] is None),
        ("7: a pull request's run from a fork records no proof", written(same_repo=False)[0] is None),
        ("a run that did not read its chart records no proof", written(read={**READ, "chart": ""})[0] is None),
    ]


BASE_SHA = "f" * 40                        # the queue's base, main
PROVED = "46430261544"                      # the run written() names


def candidate(version: str = f"0.1.900+{HEAD_SHA[:COMMIT_ABBREV]}", annotations: dict | None = None, **changed) -> dict:
    """A candidate as `release-candidate.sh read` says it: tagged by the
    run written() describes, with the changes named."""
    record, _ = written(**changed)
    return {"annotations": dict(record or {}) if annotations is None else annotations, "version": version}


def reused(store: dict | None = None, **changed) -> tuple[str, str]:
    """decide() for the merge queue's run of tree T1, carrying HEAD_SHA onto
    BASE_SHA, on READ, at NOW, over a store of candidates by (tree, image):
    by default both, tagged by a full green pull request's run an hour ago."""
    held = {(T1, image): candidate() for image in CANDIDATES} if store is None else store
    run = dict(event="merge_group", base=BASE_SHA, first_parent=BASE_SHA, changed=["crates/bor/src/lib.rs"],
               tree=T1, commit=HEAD_SHA, repository="open-meridian/meridian-core", current=dict(READ),
               reader=lambda tree, image: held.get((tree, image)), now=NOW)
    run.update(changed)
    return decide(**run)


def both(**changed) -> dict:
    return {(T1, image): candidate(**changed) for image in CANDIDATES}


def planted_reuses() -> list[tuple[str, str]]:
    """Each case, and the run it would reuse: none, or it is not refused."""
    hour = datetime.timedelta(hours=1)
    told = lambda at: reused(now=at)  # noqa: E731 -- the proof, read again
    return [
        ("1: main moved after the pull request's run: this tree has no candidate", reused(tree=T2)[0]),
        ("2-7: a candidate tagged again by a run that recorded no proof carries none",
         reused(both(annotations={}))[0]),
        ("2-7: a candidate whose proof lacks a field", reused({k: {**c, "annotations": {
            key: value for key, value in c["annotations"].items() if not key.endswith(".sdk")}}
            for k, c in both().items()})[0]),
        ("5: a proof that says attempt 2", reused(both(annotations={
            **candidate()["annotations"], PROOF_PREFIX + "attempt": "2"}))[0]),
        ("6: a proof that says workflow_dispatch", reused(both(annotations={
            **candidate()["annotations"], PROOF_PREFIX + "event": "workflow_dispatch"}))[0]),
        ("7: a proof of another repository's run (a fork's)", reused(both(repository="someone/meridian-core"))[0]),
        ("a proof of another format", reused(both(annotations={
            **candidate()["annotations"], PROOF_PREFIX + "format": "2"}))[0]),
        ("8: a proof for a different tree, under this tree's tag", reused(both(tree=T2))[0]),
        ("8: a proof naming another commit than the one the branch carried", reused(both(commit=OTHER_SHA))[0]),
        ("9: the CLI's main moved", reused(current={**READ, "cli": "9" * 40})[0]),
        ("9: the platform's main moved", reused(current={**READ, "platform": "9" * 40})[0]),
        ("9: the SDK's branch moved", reused(current={**READ, "sdk": "9" * 40})[0]),
        ("9: a chart was published since", reused(current={**READ, "chart": "0.1.513"})[0]),
        ("9: this run did not read its chart", reused(current={**READ, "chart": ""})[0]),
        ("9: this run read its chart as no version, and a forged proof says the same",
         reused(both(annotations={**candidate()["annotations"], PROOF_PREFIX + "chart": "latest"}),
                current={**READ, "chart": "latest"})[0]),
        ("10: the proof is older than a day", reused(both(now=NOW - 25 * hour))[0]),
        ("10: the proof is dated after this run", reused(both(now=NOW + hour))[0]),
        ("11: the analytics image's candidate is missing", reused({(T1, CANDIDATES[0]): candidate()})[0]),
        ("11: the runtime image's candidate is missing", reused({(T1, CANDIDATES[1]): candidate()})[0]),
        ("11: the version does not name the commit the branch carried",
         reused(both(version=f"0.1.900+{OTHER_SHA[:COMMIT_ABBREV]}"))[0]),
        ("11: the version names the commit by more characters than publish does",
         reused(both(version=f"0.1.900+{HEAD_SHA[:COMMIT_ABBREV + 1]}"))[0]),
        ("11: the version names the commit by fewer characters than publish does",
         reused(both(version=f"0.1.900+{HEAD_SHA[:COMMIT_ABBREV - 1]}"))[0]),
        ("11: the version names no commit", reused(both(version="0.1.900"))[0]),
        ("11: the two candidates carry different runs' proofs",
         reused({(T1, CANDIDATES[0]): candidate(), (T1, CANDIDATES[1]): candidate(run="46430261545")})[0]),
        ("12: the registry does not answer", reused({})[0]),
        ("12: release-candidate.sh fails", str(read_candidate(T1, "r", ("false",)))),
        ("12: release-candidate.sh says what is not JSON", str(read_candidate(T1, "r", ("sh", "-c", "echo no")))),
        ("12: release-candidate.sh says JSON that is not a candidate",
         str(read_candidate(T1, "r", ("sh", "-c", "echo '[1]'")))),
        ("12: release-candidate.sh runs out of time",
         str(read_candidate(T1, "r", ("sh", "-c", "sleep 5"), seconds=1))),
        ("12: release-candidate.sh is not there", str(read_candidate(T1, "r", ("/nonexistent/release-candidate.sh",)))),
        ("13: the queue's changes touch .github/", reused(changed=[".github/workflows/ci.yaml"])[0]),
        ("13: the queue's changes touch tools/ci_tier.py", reused(changed=["crates/x.rs", "tools/ci_tier.py"])[0]),
        ("13: the queue's changes touch tools/release-candidate.sh",
         reused(changed=["tools/release-candidate.sh"])[0]),
        ("13: the queue's changes could not be read", reused(changed=None)[0]),
        # A group of more than one pull request is carried by the tree key:
        # its tree is none of theirs, so no candidate is keyed by it. The
        # first-parent check is a second wall, kept so a later ruleset
        # change cannot open it.
        ("14: a group of more than one: its tree is no pull request's, so no candidate is keyed by it",
         reused(tree=T2)[0]),
        ("14: the queue commit's first parent is not its base", reused(first_parent=OTHER_SHA)[0]),
        ("1: a candidate whose proof a run that failed a job on its tree withdrew", reused(both(annotations={}))[0]),
        ("a pull request's run reuses nothing", reused(event="pull_request")[0]),
        ("15: ci-local reads the proof again and it does not hold",
         "x" if not verify(PROVED, NOW.strftime(WHEN), lambda at: reused(both(now=NOW - 25 * hour), now=at),
                           NOW + datetime.timedelta(minutes=3)) else ""),
        ("15: ci-local is told another run than the proof names",
         "x" if not verify("46430261545", NOW.strftime(WHEN), told, NOW) else ""),
        ("15: ci-local is told no run", "x" if not verify("", NOW.strftime(WHEN), told, NOW) else ""),
        ("15: ci-local is told a time it cannot read", "x" if not verify(PROVED, "now", told, NOW) else ""),
        ("15: ci-local is told a time long before now",
         "x" if not verify(PROVED, (NOW - 2 * hour).strftime(WHEN), told, NOW) else ""),
        ("15: ci-local is told a time after now", "x" if not verify(PROVED, (NOW + hour).strftime(WHEN), told, NOW)
         else ""),
    ]


def git_env() -> dict[str, str]:
    """A git of its own: none of the caller's GIT_ settings (a hook's), and
    a name to commit under."""
    return {**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}


def git_in(repo: str, *args: str) -> str:
    return subprocess.run(["git", "-C", repo, "-c", "commit.gpgsign=false", *args], capture_output=True, text=True,
                          check=True, env=git_env()).stdout.strip()


def queued(repo: str, base: str, path: str, text: str, onto: str = "") -> tuple[str, str]:
    """The merge queue's commit of a pull request that writes `text` to
    `path` on `base`, merged onto `onto` (`base` where none), checked out:
    the commit it carries, and that commit's tree."""
    git_in(repo, "checkout", "-q", "--detach", base)
    (pathlib.Path(repo) / path).parent.mkdir(parents=True, exist_ok=True)
    (pathlib.Path(repo) / path).write_text(text, encoding="utf-8")
    git_in(repo, "add", path)
    git_in(repo, "commit", "-q", "-m", "a change")
    head = git_in(repo, "rev-parse", "HEAD")
    git_in(repo, "checkout", "-q", "--detach", onto or base)
    git_in(repo, "merge", "-q", "--no-ff", "-m", "the queue's", head)
    return head, git_in(repo, "rev-parse", "HEAD^{tree}")


def stand_in(aside: str, head: str, tree: str, **proof: str) -> None:
    """The candidate the stand-in release-candidate.sh says at every read:
    tagged an hour ago by a full green run that proves `tree` carrying
    `head`, with the proof's fields named changed."""
    now = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=1)
    record, _ = proof_record("pull_request", "1", True, "true", green(), tree, head, PROVED, "o/meridian-core",
                             dict(READ), now)
    record.update({PROOF_PREFIX + key: value for key, value in proof.items()})
    (pathlib.Path(aside) / "candidate.json").write_text(
        json.dumps({"annotations": record, "version": f"0.1.900+{head[:COMMIT_ABBREV]}"}), encoding="utf-8")


def queue_repo(repo: str, aside: str) -> str:
    """A repository whose base holds this file and a stand-in
    release-candidate.sh that says aside/candidate.json: the base."""
    tools = pathlib.Path(repo) / "tools"
    tools.mkdir(parents=True)
    (tools / "ci_tier.py").write_text(pathlib.Path(__file__).read_text(encoding="utf-8"), encoding="utf-8")
    (tools / "release-candidate.sh").write_text(f"#!/bin/sh\ncat '{aside}/candidate.json'\n", encoding="utf-8")
    (tools / "release-candidate.sh").chmod(0o755)
    git_in(aside, "init", "-q", repo)
    git_in(repo, "add", "tools")
    git_in(repo, "commit", "-q", "-m", "the base")
    return git_in(repo, "rev-parse", "HEAD")


REUSE_ARGS = ["--registry", "ghcr.io/o", "--repository", "o/meridian-core",
              *(arg for name in INPUTS for arg in (f"--{name}", READ[name]))]


def reuse_said(script: str, repo: str, base: str) -> tuple[str, str]:
    """`<script> reuse`, the merge queue's, run in `repo`: what it says."""
    done = subprocess.run([sys.executable, script, "reuse", "--event", "merge_group", "--base", base, *REUSE_ARGS],
                          capture_output=True, text=True, cwd=repo, env=git_env())
    return done.stdout, done.stderr


def step_said(workflow: str, job: str, step_id: str, repo: str, aside: str, **env: str) -> tuple[int, str, str]:
    """A step of `workflow`, by its job and id, run in `repo` as the runner
    runs it: its exit status, what it adds to $GITHUB_OUTPUT, and its log."""
    step = step_of(jobs_of(workflow).get(job, ""), step_id)
    found = re.search(r"(?m)^        run: \|\n", step)
    lines = []
    for line in step[found.end():].splitlines() if found else []:
        if line.strip() and not line.startswith(" " * 10):
            break
        lines.append(line)
    output = pathlib.Path(aside) / "github_output"
    output.write_text("", encoding="utf-8")
    done = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c",
                           textwrap.dedent("\n".join(lines)) or "exit 9"], capture_output=True, text=True, cwd=repo,
                          env={**git_env(), "OWNER": "o", "REPOSITORY": "o/meridian-core", "RUNNER_TEMP": aside,
                               "GITHUB_OUTPUT": str(output), **{name.upper(): READ[name] for name in INPUTS}, **env})
    return done.returncode, output.read_text(encoding="utf-8"), done.stdout + done.stderr


def self_test() -> int:
    queue = plan("merge_group", None)
    assert queue["full"] == "true" and len(json.loads(queue["clusters"])["include"]) == len(CLUSTERS)
    assert queue["clusters_left_any"] == "false" and queue["harness_left_any"] == "false"
    # A docs-only pull request: the fast tier alone.
    docs = plan("pull_request", ["INSTALL.md"])
    assert docs["full"] == "false"
    assert [leg["stage"] for leg in json.loads(docs["stages"])["include"]] == ["tests dashboards", "stores"]
    assert [cluster_name(r) for r in json.loads(docs["clusters"])["include"]] == ["e2e-cluster-k3d (e2e-cluster)"]
    assert docs["harness_any"] == "false" and docs["clusters_left_any"] == "true"
    assert len(json.loads(docs["clusters_left"])["include"]) == len(CLUSTERS) - 1
    # The run's summary names what it leaves to the queue, each left cluster
    # run said not to have run though its check passes.
    said = left(docs)
    assert "e2e-cluster-k3d (e2e-cluster-oidc) -- shows as passed, not run" in said
    assert "e2e-cluster-k3d (e2e-cluster) " not in said and "e2e-cluster-k3d (e2e-cluster, arm64)" in said
    assert "None: every job runs" in left(queue)
    # Failover's paths select its runs; CI's own, everything; unreadable, everything.
    fo = plan("pull_request", ["e2e/failover/run.py"])
    names = {cluster_name(r) for r in json.loads(fo["clusters"])["include"]}
    assert set(FAILOVER) <= names and "e2e-cluster-k3d (e2e-cluster-oidc)" not in names
    # A store's migrations, in a crate of their own, select its harness suite.
    for path, suite in [("crates/bor-migrations/migrations/0099_x.sql", "orders"),
                        ("crates/lake-migrations/migrations/0099_x.sql", "lake"),
                        ("crates/street-migrations/migrations/0099_x.sql", "tickets")]:
        assert suite in select([path]).get("harness", []), path
    # The crates the dashboard is built from select what the dashboard does.
    for path in ["crates/dashboard-base/src/html.rs", "crates/dashboard-sign-in/src/session.rs",
                 "crates/dashboard-admin/src/plugins.rs", "crates/dashboard-pages/src/web.rs",
                 "crates/dashboard-mcp/src/mcp.rs", "crates/dashboard-bin/src/router.rs",
                 "crates/dashboard-migrations/migrations/0099_x.sql"]:
        assert "settings-page" in select([path]).get("stages", []), path
        assert "e2e-cluster-k3d (e2e-cluster-oidc)" in select([path]).get("clusters", []), path
    assert plan("pull_request", [".github/workflows/ci.yaml"])["full"] == "true"
    assert plan("pull_request", None)["full"] == "true"
    assert plan("workflow_dispatch", ["INSTALL.md"])["full"] == "true"
    # A pull request into a stage branch runs everything, whatever it touches
    # (ruling 205: the stage branch has no merge queue); one into main, its tier.
    assert plan("pull_request", ["INSTALL.md"], base_ref="c30d")["full"] == "true"
    assert plan("pull_request", ["INSTALL.md"], base_ref="main")["full"] == "false"
    # The head commit's `Ci-Tier: full` asks a pull request for everything;
    # nothing else it says does, and it asks nothing of the queue's plan.
    assert plan("pull_request", ["INSTALL.md"], asked="full")["full"] == "true"
    assert "Ci-Tier: full" in plan("pull_request", ["INSTALL.md"], asked="full")["why"]
    for other in ("", "fast", "Full", "full,fast"):
        assert plan("pull_request", ["INSTALL.md"], asked=other)["full"] == "false", other
    assert plan("merge_group", None, asked="fast")["full"] == "true"
    with tempfile.TemporaryDirectory() as repo:
        def commit(message: str) -> str:
            subprocess.run(["git", "-C", repo, "-c", "commit.gpgsign=false", "commit", "-q", "--allow-empty",
                            "-m", message], check=True,
                           env={**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t",
                                "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"})
            return subprocess.run(["git", "-C", repo, "rev-parse", "HEAD"], capture_output=True, text=True,
                                  check=True).stdout.strip()
        subprocess.run(["git", "init", "-q", repo], check=True)
        cwd = os.getcwd()
        try:
            os.chdir(repo)
            assert asked_tier(commit("a change\n\nCi-Tier: full\n")) == "full"
            assert asked_tier(commit("a change\n\nCi-Tier: full, later\n")) != "full"
            assert asked_tier(commit("a change, Ci-Tier: full in the subject")) == ""
            assert asked_tier(commit("a change\n\nCi-Tier: full\nCi-Tier: fast\n")) == "full,fast"
            assert asked_tier(commit("a change")) == ""
            assert asked_tier("not-a-commit") == ""
        finally:
            os.chdir(cwd)
    # Every cluster name a rule names is a cluster run.
    for _, adds in RULES:
        for name in adds.get("clusters", []):
            assert name in ALL_CLUSTERS, name
        for leg in adds.get("stages", []):
            assert any(leg == s["stage"] for s in STAGE_LEGS), leg
    # The outside inputs: each a full SHA (the chart, a version) or empty;
    # the SDK checked out at its commit where read, at its ref where not.
    sha = "0123456789abcdef0123456789abcdef01234567"
    read = inputs({"cli": sha, "platform": sha, "sdk": sha, "chart": "0.1.512"}, "v0.43.0")
    assert (read["sdk_ref"], read["chart"], read["unread"]) == (sha, "0.1.512", ""), read
    unread = inputs({"cli": "", "platform": "main", "sdk": sha[:12], "chart": "latest"}, "v0.43.0")
    assert [unread[name] for name in INPUTS] == ["", "", "", ""], unread
    assert (unread["sdk_ref"], unread["unread"]) == ("v0.43.0", "cli platform sdk chart"), unread
    # The proof: written by a full, green, first-attempt run, and by no other.
    record, _ = written()
    assert record is not None and record[PROOF_PREFIX + "tree"] == T1 and record[PROOF_PREFIX + "commit"] == HEAD_SHA
    assert {key[len(PROOF_PREFIX):] for key in record} == {"format", "tree", "commit", "run", "attempt", "event",
                                                           "repository", "time", *INPUTS}, record
    assert written(event="merge_group", same_repo=False)[0] is not None
    for case, refused in planted_writes():
        assert refused, f"planted case not refused: {case}"
    # The reuse: a full green run's proof of this tree and these inputs,
    # from a pull request's run or the queue's, both candidates naming the
    # commit carried, is reused, and holds when ci-local reads it again.
    assert reused() == (PROVED, f"run {PROVED} proved tree {T1} on these inputs at 2026-11-30T11:00:00Z"), reused()
    assert reused(both(event="merge_group"))[0] == PROVED
    assert reused(both(now=NOW - datetime.timedelta(hours=23, minutes=59)))[0] == PROVED
    assert reused(changed=[])[0] == PROVED
    assert verify(PROVED, NOW.strftime(WHEN), lambda at: reused(now=at), NOW + datetime.timedelta(minutes=4)) == ""
    for case, run in planted_reuses():
        assert run in ("", "None"), f"planted case not refused: {case}"
    # And it reaches no job: the plan of a queue's run that reuses carries
    # every required check by name, and no other run's plan reuses.
    plan_reused = plan("merge_group", [], proved_by=PROVED)
    assert (plan_reused["reuse"], plan_reused["proved_by"], plan_reused["full"]) == ("true", PROVED, "true")
    assert plan("merge_group", [], proved_by="")["reuse"] == "false"
    assert plan("merge_group", [], proved_by="run 1")["reuse"] == "false"
    assert plan("pull_request", [], proved_by=PROVED)["reuse"] == "false"
    assert plan("workflow_dispatch", [], proved_by=PROVED)["reuse"] == "false"
    # ci-local and the release candidate wait on the claims ledger's check
    # and the footprint's judge: a workflow where either does not is refused.
    here = pathlib.Path(__file__).resolve().parent.parent
    workflow = (here / ".github/workflows/ci.yaml").read_text(encoding="utf-8")
    stages = makefile_stages(here / "Makefile")
    assert check_text(workflow, stages) == [], check_text(workflow, stages)
    for job in ("ci-local", "release-candidate"):
        for gate in GATING:
            block = jobs_of(workflow)[job]
            planted = workflow.replace(block, re.sub(rf", {gate}(?=[,\]])", "", block, count=1))
            assert planted != workflow, (job, gate)
            assert any(f"{job} does not wait on {gate}" in m for m in check_text(planted, stages)), (job, gate)
    # A job added to the workflow and not to the proof's table, or one the
    # job that tags does not wait on, is refused.
    added = workflow.replace("\n  footprint-judge:\n", "\n  new-job:\n    runs-on: ubuntu-24.04\n\n  footprint-judge:\n")
    assert any("['new-job']" in m for m in check_text(added, stages)), check_text(added, stages)
    block = jobs_of(workflow)["release-candidate"]
    unwaited = workflow.replace(block, block.replace(", stages,", ",", 1))
    assert any("release-candidate does not wait on stages" in m for m in check_text(unwaited, stages))
    # A job of the table that a reuse does not skip, or a step of static's
    # that runs on one, is refused.
    for job in ("e2e-cluster-k3d", "release-candidate", "footprint-judge"):
        block = jobs_of(workflow)[job]
        ungated = workflow.replace(block, block.replace(f" && {REUSE_GATE}", "", 1).replace(f"{REUSE_GATE}\n      && ", "", 1))
        assert ungated != workflow, job
        assert any(f"{job} is not skipped" in m for m in check_text(ungated, stages)), (job, check_text(ungated, stages))
    block = jobs_of(workflow)["static"]
    ungated = workflow.replace(block, block.replace("        if: env.RUN_STAGE == 'true'\n", "", 1))
    assert any("static runs a step on a reuse" in m for m in check_text(ungated, stages))
    # ci-local's reuse branch: a line of it taken out, or the queue's run it
    # passes widened, is refused.
    for needle in REUSE_PASSES:
        planted = workflow.replace(needle, "true", 1)
        assert planted != workflow and any(needle in m for m in check_text(planted, stages)), needle
    # ci-local waits on every job of the table: one it does not is refused.
    block = jobs_of(workflow)["ci-local"]
    for job in ("e2e-cluster-arm64", "stages"):
        planted = workflow.replace(block, re.sub(rf", {job}(?=[,\]])", "", block, count=1))
        assert planted != workflow and any(f"ci-local does not wait on {job}" in m
                                           for m in check_text(planted, stages)), job
    # A job that carries a check's name, run where the plan leaves it none.
    for carrier, gate in CARRIER_IF.items():
        planted = workflow.replace(f"if: {gate}", "if: ${{ always() }}", 1)
        assert planted != workflow and any(f"{carrier} does not run only" in m for m in check_text(planted, stages))
    # The proof step: without the files' check, without continue-on-error,
    # without its limit, or with one that no longer fits the job's, refused.
    tier = jobs_of(workflow)["tier"]
    proof = step_of(tier, "proof")
    for needle, put in ((BLOB_GUARD[0], "for path in tools/release-candidate.sh; do"),
                        (BLOB_GUARD[1], "true"), (BLOB_GUARD_FULL, "|| true"),
                        ("continue-on-error: true\n        ", ""),
                        ("timeout-minutes: 1\n        ", ""), ("timeout-minutes: 1\n", "timeout-minutes: 3\n")):
        planted = workflow.replace(proof, proof.replace(needle, put, 1))
        assert planted != workflow and check_text(planted, stages), needle
    read = step_of(tier, "inputs")
    planted = workflow.replace(read, read.replace("timeout 40 helm", "timeout 100 helm", 1))
    assert planted != workflow and any("do not fit inside their steps' limits" in m
                                       for m in check_text(planted, stages))
    # ci-local's reading again: without the files' check, or with one that
    # passes a difference, refused.
    block = jobs_of(workflow)["ci-local"]
    for needle, put in ((BLOB_GUARD[1], "true"), (BLOB_GUARD_RED, "|| true")):
        planted = workflow.replace(block, block.replace(needle, put, 1))
        assert planted != workflow and any("holding the files that read the proof" in m
                                           for m in check_text(planted, stages)), needle
    # The tree check: one that passes a stale branch on the queue, refused.
    check_step = step_of(tier, "tree")
    planted = workflow.replace(check_step, check_step.replace("exit 1", "exit 0", 1))
    assert planted != workflow and any("tree is not its branch's" in m for m in check_text(planted, stages))
    # The withdrawal: not waiting on a job of the table, not always, or
    # unable to write the candidates, refused.
    block = jobs_of(workflow)[WITHDRAW_JOB]
    for old, new, said_ in ((", e2e-cluster-k3d,", ",", "does not wait on e2e-cluster-k3d"),
                            ("${{ always()", "${{ success()", "if: always()"),
                            ("packages: write", "packages: read", "packages: write")):
        planted = workflow.replace(block, block.replace(old, new, 1))
        assert planted != workflow and any(said_ in m for m in check_text(planted, stages)), old
    # The version and publish name the commit alike, by COMMIT_ABBREV characters.
    stamp = (here / "tools/release-candidate.sh").read_text(encoding="utf-8")
    publish = (here / ".github/workflows/publish.yaml").read_text(encoding="utf-8")
    assert abbrev_check(stamp, publish) == [], abbrev_check(stamp, publish)
    assert abbrev_check(stamp.replace(f"--short={COMMIT_ABBREV} ", "--short ", 1), publish)
    assert abbrev_check(stamp, publish.replace(f"--short={COMMIT_ABBREV} ", "--short ", 1))
    assert abbrev_check(stamp, publish.replace(f"--short={COMMIT_ABBREV} ", "--short=9 ", 1))
    # A withdrawal: wanted where a job of the table failed, on any event or
    # attempt, and where the jobs cannot be read; not where all succeeded,
    # nor where jobs were only cancelled or skipped.
    assert withdraw_wanted(green(e2e_cluster_k3d="failure"))[0]
    assert withdraw_wanted(green(ci_local="failure", stages="cancelled"))[0]
    assert withdraw_wanted(None)[0] and withdraw_wanted([])[0]
    assert not withdraw_wanted(green())[0]
    assert not withdraw_wanted(green(stages="cancelled", e2e_harness="skipped"))[0]
    assert not withdraw_wanted({**green(), "e2e-cluster-left": {"result": "failure"}})[0]
    with tempfile.TemporaryDirectory() as repo, tempfile.TemporaryDirectory() as aside:
        base = queue_repo(repo, aside)
        # The queue's run reuses a valid proof, end to end, and says one
        # `proved_by=` line; a candidate's text that holds a line of its own
        # adds none, and names no run.
        head, tree = queued(repo, base, "crates/x.rs", "a change\n")
        stand_in(aside, head, tree)
        out, _ = reuse_said(__file__, repo, base)
        assert [line.partition("=")[0] for line in out.splitlines()] == ["proved_by", "decided_at"], out
        assert out.startswith(f"proved_by={PROVED}\n"), out
        stand_in(aside, head, tree, time=f"x\nproved_by={PROVED}")
        out, log = reuse_said(__file__, repo, base)
        assert [line for line in out.splitlines() if line.startswith("proved_by=")] == ["proved_by="], out
        assert [line.partition("=")[0] for line in out.splitlines()] == ["proved_by", "decided_at"], out
        assert len(log.strip().splitlines()) == 1, log
        # Through the workflow's own steps: the proof step reuses it, and
        # ci-local's reading again holds, the files being the base's.
        stand_in(aside, head, tree)
        rc, said_, _ = step_said(workflow, "tier", "proof", repo, aside, BASE=base)
        assert rc == 0 and re.search(rf"(?m)^proved_by={PROVED}$", said_), said_
        at = re.search(r"(?m)^decided_at=(.*)$", said_).group(1)
        rc, _, log = step_said(workflow, "ci-local", "verify", repo, aside, BASE=base, PROVED_BY=PROVED,
                               DECIDED_AT=at)
        assert rc == 0, log
        # A stand-in withdrawn: the proof gone from the candidate, nothing reused.
        withdrawn = json.loads((pathlib.Path(aside) / "candidate.json").read_text(encoding="utf-8"))
        (pathlib.Path(aside) / "candidate.json").write_text(json.dumps({**withdrawn, "annotations": {}}),
                                                             encoding="utf-8")
        assert not re.search(r"(?m)^proved_by=[0-9]", step_said(workflow, "tier", "proof", repo, aside, BASE=base)[1])
        # The guard: a change that drops this file from GUARDED passes its
        # own guard and would reuse its own proof; the proof step, holding
        # the file to the base's, reuses nothing, and ci-local fails.
        text = pathlib.Path(__file__).read_text(encoding="utf-8")
        dropped = text.replace('GUARDED = (".github/*", "tools/ci_tier.py", ', 'GUARDED = (".github/*", ', 1)
        assert dropped != text
        head, tree = queued(repo, base, "tools/ci_tier.py", dropped)
        stand_in(aside, head, tree)
        assert reuse_said("tools/ci_tier.py", repo, base)[0].startswith(f"proved_by={PROVED}\n")
        rc, said_, _ = step_said(workflow, "tier", "proof", repo, aside, BASE=base)
        assert rc == 0 and not re.search(r"(?m)^proved_by=[0-9]", said_), said_
        rc, _, log = step_said(workflow, "ci-local", "verify", repo, aside, BASE=base, PROVED_BY=PROVED,
                               DECIDED_AT=at)
        assert rc != 0 and "is not the base's" in log, log
        # The tree: the queue commit of a branch up to date holds its tree;
        # one behind main, or a commit with no second parent, fails the
        # queue's run, and a pull request's run says so and passes.
        queued(repo, base, "crates/z.rs", "z\n")
        assert step_said(workflow, "tier", "tree", repo, aside, EVENT="merge_group")[0] == 0
        moved, _ = queued(repo, base, "crates/main.rs", "main moved\n")
        queued(repo, base, "crates/w.rs", "w\n", onto=moved)
        assert step_said(workflow, "tier", "tree", repo, aside, EVENT="merge_group")[0] != 0
        rc, _, log = step_said(workflow, "tier", "tree", repo, aside, EVENT="pull_request")
        assert rc == 0 and "behind main: the queue will refuse it" in log, log
        git_in(repo, "checkout", "-q", "--detach", base)
        assert step_said(workflow, "tier", "tree", repo, aside, EVENT="merge_group")[0] != 0
    print("ci_tier: self-test OK")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-test", action="store_true")
    sub = parser.add_subparsers(dest="command")
    p = sub.add_parser("plan")
    p.add_argument("--event", required=True)
    p.add_argument("--base", default="")
    p.add_argument("--head", default="HEAD")
    p.add_argument("--base-ref", default="", help="the branch a pull request merges into")
    lp = sub.add_parser("left")
    lp.add_argument("--event", required=True)
    lp.add_argument("--base", default="")
    lp.add_argument("--head", default="HEAD")
    lp.add_argument("--base-ref", default="")
    for parsed in (p, lp):
        parsed.add_argument("--proved-by", default="", help="the run whose proof a merge queue's run reuses")
    rp = sub.add_parser("reuse")
    rp.add_argument("--event", required=True)
    rp.add_argument("--base", default="")
    rp.add_argument("--registry", required=True, help="where the candidates are, as ghcr.io/<owner>")
    rp.add_argument("--repository", required=True)
    for name in INPUTS:
        rp.add_argument(f"--{name}", default="")
    rp.add_argument("--verify", action="store_true")
    rp.add_argument("--proved-by", default="")
    rp.add_argument("--decided-at", default="")
    wp = sub.add_parser("withdraw")
    wp.add_argument("--needs", required=True)
    ip = sub.add_parser("inputs")
    for name in INPUTS:
        ip.add_argument(f"--{name}", default="")
    ip.add_argument("--sdk-ref", required=True)
    pp = sub.add_parser("proof")
    for flag in ("--event", "--attempt", "--same-repo", "--full", "--needs", "--tree", "--run", "--repository"):
        pp.add_argument(flag, required=True)
    for name in INPUTS:
        pp.add_argument(f"--{name}", default="")
    sub.add_parser("table")
    sub.add_parser("suites")
    c = sub.add_parser("check")
    c.add_argument("--workflow", default=".github/workflows/ci.yaml")
    c.add_argument("--makefile", default="Makefile")
    asked = parser.parse_args()
    if asked.self_test:
        return self_test()
    if asked.command in ("plan", "left"):
        pull = asked.event == "pull_request" and asked.base
        paths = changed_files(asked.base, asked.head) if pull else None
        out = plan(asked.event, paths, asked.base_ref, asked_tier(asked.head) if pull else "", asked.proved_by)
        print(left(out) if asked.command == "left" else "\n".join(f"{key}={value}" for key, value in out.items()))
        return 0
    if asked.command == "inputs":
        out = inputs({name: getattr(asked, name) for name in INPUTS}, asked.sdk_ref)
        for key, value in out.items():
            print(f"{key}={value}")
        if out["unread"]:
            print(f"::warning title=Not read::this run's {out['unread']} could not be read; its jobs read them "
                  "as before, and it records no proof of its tree", file=sys.stderr)
        return 0
    if asked.command == "reuse":
        def decide_here(now: datetime.datetime) -> tuple[str, str]:
            return decide(asked.event, asked.base, git_out("rev-parse", "HEAD^1"),
                          changed_files(asked.base, "HEAD") if asked.base else None, git_out("rev-parse", "HEAD^{tree}"),
                          carried(), asked.repository, {name: getattr(asked, name) for name in INPUTS},
                          lambda tree, image: read_candidate(tree, f"{asked.registry}/{image}"), now)
        now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
        if asked.verify:
            why = verify(asked.proved_by, asked.decided_at, decide_here, now)
            if why:
                print(f"::error title=The proof does not hold::this run was told to reuse run {asked.proved_by}'s "
                      f"proof, and {json.dumps(why)}")
                return 1
            print(f"ci-tier reuse: run {asked.proved_by}'s proof of this tree holds, read again")
            return 0
        out, log = said(*decide_here(now), now)
        print(out)
        print(log, file=sys.stderr)
        return 0
    if asked.command == "withdraw":
        try:
            needs = json.loads(asked.needs)
        except ValueError:
            needs = None
        wanted, why = withdraw_wanted(needs)
        print(f"withdraw={'true' if wanted else 'false'}")
        print(f"ci-tier withdraw: {json.dumps(why)}", file=sys.stderr)
        return 0
    if asked.command == "proof":
        try:
            needs = json.loads(asked.needs)
        except ValueError:
            needs = {}
        if asked.tree != git_out("rev-parse", "HEAD^{tree}"):
            record, why = None, f"the tree checked out here is not {asked.tree}, the tree the images job built"
        else:
            record, why = proof_record(asked.event, asked.attempt, asked.same_repo == "true", asked.full, needs,
                                       asked.tree, carried(), asked.run, asked.repository,
                                       {name: getattr(asked, name) for name in INPUTS},
                                       datetime.datetime.now(datetime.timezone.utc))
        for key, value in (record or {}).items():
            print(f"{key}={value}")
        print(f"ci-tier proof: {why}" if record else f"ci-tier proof: none recorded: {why}", file=sys.stderr)
        return 0
    if asked.command == "suites":
        for group in HARNESS_GROUPS:
            for suite in group["suites"].split():
                print(suite)
        return 0
    if asked.command == "table":
        print(table())
        return 0
    if asked.command == "check":
        missed = check(pathlib.Path(asked.workflow), pathlib.Path(asked.makefile))
        if missed:
            print("ci-tier-check FAILED:", file=sys.stderr)
            for line in missed:
                print(f"  - {line}", file=sys.stderr)
            return 1
        print(f"ci-tier-check OK: the merge queue runs every stage, harness group and cluster run "
              f"({len(STAGE_LEGS)} legs, {len(HARNESS_GROUPS)} groups, {len(CLUSTERS)} runs); "
              "every ci-local stage runs in a tier")
        return 0
    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
