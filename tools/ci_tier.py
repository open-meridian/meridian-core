#!/usr/bin/env python3
"""CI's two tiers (the PO's ruling of 2026-11-08): the pull request runs a fast
tier, and the cluster jobs the paths it touches select; the merge queue runs
everything, every job that ran before the tiers, and is the only authority
for main.

This file holds what ci.yaml's tiered jobs run, as data -- the stage legs, the
harness groups, the cluster runs -- and decides, for a run, which of them run:

  ci_tier.py plan --event E [--base B --head H] [--base-ref R]
      key=value lines for $GITHUB_OUTPUT: each job's matrix, as JSON, and
      what the pull request leaves to the queue. Any event but pull_request,
      a pull request into a branch other than main (R, the branch it merges
      into: a stage branch has no merge queue, ruling 205 of 2026-11-19), a
      pull request whose changes cannot be read, and one whose head commit H
      carries the trailer `Ci-Tier: full`, run everything.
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
      on the claims ledger's check and the footprint's judge.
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

# ── What runs today, every job of it (the merge queue's tier) ──────────────

# ci-local's stage legs after the images and compile jobs (ci.yaml `stages`).
STAGE_LEGS = [
    {"stage": "settings-page", "artifacts": "images settings-binary", "images": "runtime settings-binary"},
    {"stage": "tests dashboards", "artifacts": "images test-images", "images": "runtime tests interop"},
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
    {"target": "e2e-cluster"},
    {"target": "e2e-cluster-external"},
    {"target": "e2e-cluster-ldap"},
    {"target": "e2e-cluster-oidc"},
    {"target": "e2e-cluster-upgrade"},
    {"target": "e2e-cluster-backup"},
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
    {"target": "e2e-cluster-failover", "profile": "ha", "agents": 3, "timeout": 50},
]


def cluster_name(run: dict) -> str:
    """The job's name, as ci.yaml names it: a required check's name."""
    extra = (f", {run['profile']}" if run.get("profile") else "") + (f", k3s {run['k3s']}" if run.get("k3s") else "")
    return f"e2e-cluster-k3d ({run['target']}{extra})"


# ── The pull request's tier ────────────────────────────────────────────────

# Every pull request: the checks and lint, the images and the compile, the
# unit and integration tests and the dashboards' suites, and one base install.
FAST = {
    "stages": ["tests dashboards"],
    "harness": [],
    "clusters": ["e2e-cluster-k3d (e2e-cluster)"],
}
FAILOVER = ["e2e-cluster-k3d (e2e-cluster-failover, tolerant)", "e2e-cluster-k3d (e2e-cluster-failover, ha)",
            "e2e-cluster-k3d (e2e-cluster-scaled)", "e2e-cluster-k3d (e2e-cluster-reconfigure)"]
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
    (["e2e/failover/*", "crates/changes/*", "crates/runtime/src/member*", "crates/*/src/postgres.rs",
      "crates/*/migrations/*", "deploy/claims-ledger.json", "tools/claims.py"],
     {"clusters": FAILOVER + ["e2e-cluster-k3d (e2e-cluster-upgrade)", "e2e-cluster-k3d (e2e-cluster-backup)"]}),
    (["e2e/backup/*", "crates/runtime/src/backup*", "crates/runtime/src/restore*"],
     {"clusters": ["e2e-cluster-k3d (e2e-cluster-backup)"]}),
    (["crates/first-run/*", "e2e/first-run/*"],
     {"stages": ["sdk first-run image"], "clusters": ALL_CLUSTERS[:6]}),
    # The dashboard: its settings pages, its ways in, the harness's suites.
    (["crates/dashboard/*", "e2e/settings-page/*", "e2e/dashboard/*", "e2e/plugin-page/*"],
     {"stages": ["settings-page"], "harness": ["lake", "orders", "tickets"],
      "clusters": ["e2e-cluster-k3d (e2e-cluster-oidc)", "e2e-cluster-k3d (e2e-cluster-ldap)",
                   "e2e-cluster-k3d (e2e-cluster-external)"]}),
    # The contract and what speaks it: the SDK stage and every harness suite.
    (["proto/*", "codegen/*", "Dockerfile.codegen", "crates/sidecar/*", "crates/domain/*", "crates/bus/*",
      "crates/access/*", "e2e/interop/*", "e2e/book/*", "deploy/harness/*", "deploy/nats/*", "deploy/contract/*",
      "crates/analytics-engine/reference_cases/*"],
     {"stages": ["sdk first-run image"], "harness": ["lake", "orders", "tickets"]}),
    # Each store and its suites.
    (["crates/lake/*", "crates/analytics/*", "crates/analytics-engine/*", "e2e/lake/*", "e2e/prepared/*",
      "e2e/activity/*"], {"harness": ["lake"]}),
    (["crates/bor/*", "e2e/orders/*", "e2e/access-per-role/*", "e2e/plugin-area/*"], {"harness": ["orders"]}),
    (["crates/config/*", "crates/conductor/*", "crates/instrument/*", "crates/street/*", "e2e/tickets/*",
      "e2e/one-id/*", "e2e/service-account/*", "e2e/archive/*"], {"harness": ["tickets"]}),
    (["crates/runtime/*", "crates/launcher/*"], {"stages": ["sdk first-run image"],
                                                 "clusters": ALL_CLUSTERS[:6] + FAILOVER}),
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


def plan(event: str, paths: list[str] | None, base_ref: str = "", asked: str = "") -> dict[str, str]:
    """The outputs a run's tier job writes: each tiered job's matrix and
    what is left to the queue, as JSON. A pull request into a branch other
    than main runs everything: no merge queue runs after it (ruling 205).
    So does one whose head commit asks for it (`Ci-Tier: full`)."""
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
    }
    return out


def left(out: dict[str, str]) -> str:
    """A plan's jobs left to the merge queue, by their checks' names: the
    stage legs, harness groups and cluster runs it does not run, and the
    queue-only jobs. The harness and cluster ones still report a passed
    check (e2e-harness-left, e2e-cluster-left: a required check must pass),
    so the run's summary says plainly that they did not run."""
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


def git_out(*args: str) -> str:
    done = subprocess.run(["git", *args], capture_output=True, text=True)
    return done.stdout.strip() if done.returncode == 0 else ""


def carried() -> str:
    """The commit the branch carried: the merge's second parent, as
    tools/release-candidate.sh names it, or the commit itself."""
    return git_out("rev-parse", "HEAD^2") or git_out("rev-parse", "HEAD")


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


def check(workflow: pathlib.Path, makefile: pathlib.Path) -> list[str]:
    return check_text(workflow.read_text(encoding="utf-8"), makefile_stages(makefile))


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
    table_jobs = set(jobs) - set(CARRIERS) - {"release-candidate"}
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


def self_test() -> int:
    queue = plan("merge_group", None)
    assert queue["full"] == "true" and len(json.loads(queue["clusters"])["include"]) == len(CLUSTERS)
    assert queue["clusters_left_any"] == "false" and queue["harness_left_any"] == "false"
    # A docs-only pull request: the fast tier alone.
    docs = plan("pull_request", ["INSTALL.md"])
    assert docs["full"] == "false"
    assert [leg["stage"] for leg in json.loads(docs["stages"])["include"]] == ["tests dashboards"]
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
        out = plan(asked.event, paths, asked.base_ref, asked_tier(asked.head) if pull else "")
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
