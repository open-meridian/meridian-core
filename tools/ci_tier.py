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
      key=value lines for $GITHUB_OUTPUT: each job's matrix, as JSON, the
      crates whose unit tests run, and what the pull request leaves to the
      queue. Any event but pull_request,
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
  ci_tier.py inputs --cli C --platform P --sdk S --sdk-ref R --chart V [--cli-ref L]
      the run's outside inputs, as the tier job read them, for
      $GITHUB_OUTPUT: each a full SHA (the chart, a version) or empty where
      it was not read, and `sdk_ref` and `cli_ref`, the SDK's and the CLI's
      commits where they were read and their refs R and L where not, which
      the jobs check out.
  ci_tier.py proof --event E --attempt A --same-repo B --full F --needs J
                   --tree T --run R --repository O --cli C ... --chart V
      the proof of this run's tree, as `key=value` lines for the release
      candidate's annotations (tools/release-candidate.sh tag --proof), or
      nothing where this run proves nothing: only a pull request's run from
      this repository or the merge queue's, on its first attempt, whose plan
      was everything and whose every job (J, the `needs` of the job that
      tags) succeeded, on outside inputs all read; or such a pull request's
      run on its second attempt, where every job of attempt 1 that did not
      pass matches a listed signature (P-5: second_attempt), read from the
      API with GH_TOKEN only to refuse.
  ci_tier.py reuse --event E --base B --registry G --repository O --cli C ... --chart V
                   [--verify --proved-by N --decided-at T]
      the merge queue's: the run whose proof of this tree this run reuses,
      as one `proved_by=` line, empty for none, and a `decided_at=` line;
      why, escaped to one line, goes to the log alone. Reused only
      where the queue commit merges one pull request onto B, its changes
      touch none of GUARDED, the outside inputs read are all read and the
      proof's, and both candidates in G carry the same proof, from a first
      attempt of a pull request's or the queue's run of O (or a pull
      request's second attempt after listed failures, where the changes
      touch no SIGNATURE_FILES), younger than a day, of this tree and the commit carried, with a version naming it.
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
  ci_tier.py trailer [--head HEAD]
      fails where the head commit holds a `Ci-Tier:` line that git does not
      read as its trailer asking for `full` (the gate, before a push).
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
      fails where its commit's tree is not its branch's; the cluster runs'
      two jobs run one job's steps, the first five made with the stages and
      the rest after them (FIRST); the last job,
      always, withdraws the proof of a tree a job of the table failed on;
      and the release candidate's version and publish name the commit by
      the same COMMIT_ABBREV characters; and every job declares the binaries
      it is for, each a binary of the workspace, and every crate a binary
      links maps to a job declaring one (tools/job_map.py); P-5's signatures
      read where their steps are, the ready line the Makefile prints and the
      proof looks for, and the rights to read attempt 1 on the proof's
      writer alone; and every step after "ip and docker answer" that a
      stalled runner still runs is listed and bounded, the rest skipped
      there, and the job's last step ends it.
  ci_tier.py --self-test
      tools/test_ci_tier.py's cases, and tools/job_map.py's.

A pull request's crates select the jobs declaring a binary they are linked
into (`binaries`, beside each job below; tools/job_map.py generates the rest
from the workspace graph), and its unit tests are the fast gate's for the
same paths, named in the plan's `unit_tests`; its other paths, the hand
rules (RULES).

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

ROOT = pathlib.Path(__file__).resolve().parent.parent

# ── What runs today, every job of it (the merge queue's tier) ──────────────

# Each job's `binaries`: the binaries it is for, by name. A pull request runs
# it where the crates it changes are linked into one (tools/job_map.py, from
# the workspace graph); the merge queue runs every job. A job that installs
# the whole runtime is for every binary; the k3s runs, for the chart alone.
EVERY_BINARY = ["meridian-analytics", "meridian-bor", "meridian-broker-config", "meridian-conductor",
                "meridian-dashboard", "meridian-first-run", "meridian-instrument", "meridian-lake",
                "meridian-launcher", "meridian-sidecar", "meridian-street"]
STORES_BINARIES = ["meridian-bor", "meridian-conductor", "meridian-dashboard", "meridian-instrument",
                   "meridian-lake", "meridian-street"]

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
    {"stage": "settings-page", "artifacts": "images settings-binary", "images": "runtime settings-binary",
     "binaries": ["meridian-dashboard"]},
    {"stage": "tests dashboards", "artifacts": "images test-images", "images": "runtime tests interop", "timeout": 20,
     "binaries": EVERY_BINARY},
    {"stage": "stores", "artifacts": "test-images", "images": "tests", "timeout": 30, "binaries": STORES_BINARIES},
    {"stage": "sdk first-run image", "artifacts": "images cluster-images",
     "images": "runtime interop version-check analytics", "binaries": EVERY_BINARY},
]
# The stages the static, images and compile jobs run, every run.
STAGES_ALWAYS = ["checks", "lint", "images", "compile"]
# The harness's suites, a few a group (ruling 556).
HARNESS_GROUPS = [
    {"group": "lake", "suites": "e2e-lake e2e-prepared e2e-activity",
     "binaries": ["meridian-analytics", "meridian-dashboard", "meridian-lake", "meridian-sidecar"]},
    {"group": "orders", "suites": "e2e-orders e2e-access-per-role e2e-plugin-area harness-check",
     "binaries": ["meridian-bor", "meridian-dashboard", "meridian-sidecar"]},
    {"group": "tickets", "suites": "e2e-tickets e2e-one-id e2e-service-account e2e-archive",
     "binaries": ["meridian-conductor", "meridian-dashboard", "meridian-instrument", "meridian-sidecar",
                  "meridian-street"]},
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
    {"target": "e2e-cluster", "enforced": True, "timeout": 35, "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-external", "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-ldap", "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-oidc", "binaries": EVERY_BINARY},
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
    {"target": "e2e-cluster-upgrade", "timeout": 30, "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-backup", "binaries": EVERY_BINARY},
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
    # runs. The rollback is held while the dashboard's schema is ahead of
    # the published release's: the CLI waits its whole limit for the
    # dashboard, 3 minutes (run.py, H2). At 10 the job took 18.7 to 19.0
    # minutes of this limit and PR run 48732811513 was cancelled by it,
    # within seconds of `e2e-cluster OK`.
    {"target": "e2e-cluster-host-paths", "timeout": 20, "binaries": EVERY_BINARY},
    {"target": "e2e-cluster", "k3s": "v1.33.13-k3s2", "binaries": []},
    {"target": "e2e-cluster", "k3s": "v1.34.12-k3s1", "binaries": []},
    {"target": "e2e-cluster", "k3s": "v1.35.9-k3s1", "binaries": []},
    {"target": "e2e-cluster", "k3s": "v1.37.1-k3s1", "binaries": []},
    # Each job's limit in minutes (ci.yaml's default, 20, where none is
    # given): half again its slowest green run over 25 runs on c30d
    # (2026-11-19), rounded up to five, so a runner that dies frees the queue
    # soon; a red that runs past it still prints its logs and the watchdog's
    # as the limit ends it (ci.yaml). Slowest green: the
    # base installs 12.9 (external), scaled 18.9, reconfigure 21.1, failover
    # tolerant 16.9, failover ha 31.6.
    {"target": "e2e-cluster-scaled", "agents": 3, "timeout": 30, "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-reconfigure", "agents": 3, "timeout": 35, "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-failover", "profile": "tolerant", "timeout": 30,
     "binaries": EVERY_BINARY},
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
                "memory-pressure,noisy-plugin,apiserver", "binaries": EVERY_BINARY},
    {"target": "e2e-cluster-failover", "profile": "ha", "part": 2, "agents": 3, "timeout": 40,
     "failure": "standing-coordinator,write-ahead-bound,rebalance", "binaries": EVERY_BINARY},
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
    {"target": "e2e-cluster-upgrade", "profile": "ha", "agents": 3, "timeout": 70,
     "binaries": EVERY_BINARY},
]


def cluster_name(run: dict) -> str:
    """The job's name, as ci.yaml names it: a required check's name."""
    extra = ((f", {run['profile']}" if run.get("profile") else "") + (f", part {run['part']}" if run.get("part") else "")
             + (f", k3s {run['k3s']}" if run.get("k3s") else ""))
    return f"e2e-cluster-k3d ({run['target']}{extra})"


# The runs made first (CI-1): the five longest, by their medians over 32 full
# runs of 2026-12-09 to 12-11 (reconfigure 20.2 minutes, ha part 1 19.7, ha
# part 2 18.7, failover tolerant 17.2, scaled 16.4; the next, the tolerant
# upgrade, 13.6). As the images job ends a full run wants 25 of GitHub's 20
# slots, and GitHub starts queued jobs only loosely in the order it made
# them, so these are made with the stages and the harness (ci.yaml's
# e2e-cluster-k3d) and every other run only once a job of seconds made with
# them has ended (e2e-cluster-order, e2e-cluster-k3d-short): those have the
# slack to wait. The same runs, under the same names.
FIRST = ["e2e-cluster-k3d (e2e-cluster-reconfigure)", "e2e-cluster-k3d (e2e-cluster-failover, ha, part 1)",
         "e2e-cluster-k3d (e2e-cluster-failover, ha, part 2)", "e2e-cluster-k3d (e2e-cluster-failover, tolerant)",
         "e2e-cluster-k3d (e2e-cluster-scaled)"]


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
# gate's map where it fits (the Makefile's PRE_PUSH_MAP), beside what the
# crates it changes select (`binaries` above). "full" is every job. A rule
# names no path under crates/ unless it only adds to what the graph selects.
RULES: list[tuple[list[str], dict]] = [
    # CI itself, the build and the dependencies: everything, on the pull request.
    ([".github/*", "tools/ci_tier.py", "tools/job_map.py", "tools/pre_push.py", "tools/ci-*", "tools/gate.py",
      "tools/free-runner-disk.sh", "Makefile", "Dockerfile", "Dockerfile.rust", "Cargo.toml", "Cargo.lock",
      "deny.toml"], {"full": True}),
    # The chart and the cluster harness: every cluster run.
    (["deploy/chart/*", "e2e/cluster/*", "deploy/database/*", "deploy/backup/*"], {"clusters": ALL_CLUSTERS}),
    # Failover, the stores' takeover and fencing.
    (["e2e/failover/*", "deploy/claims-ledger.json", "tools/claims.py"],
     {"clusters": FAILOVER + ["e2e-cluster-k3d (e2e-cluster-upgrade)", "e2e-cluster-k3d (e2e-cluster-backup)"]}),
    (["e2e/backup/*"],
     {"clusters": ["e2e-cluster-k3d (e2e-cluster-backup)"]}),
    # The images' third-party notices (S10): the image stage's check of the
    # runtime's and analytics', and the backup run, which builds the backup
    # and database images and so their notices.
    (["tools/notices/*", "tools/notices-check.sh"],
     {"stages": ["sdk first-run image"], "clusters": ["e2e-cluster-k3d (e2e-cluster-backup)"]}),
    (["e2e/first-run/*"], {"stages": ["sdk first-run image"], "clusters": ALL_CLUSTERS[:7]}),
    # The dashboard's settings pages, its ways in, the harness's suites.
    (["e2e/settings-page/*", "e2e/dashboard/*", "e2e/plugin-page/*"],
     {"stages": ["settings-page"], "harness": ["lake", "orders", "tickets"],
      "clusters": ["e2e-cluster-k3d (e2e-cluster-oidc)", "e2e-cluster-k3d (e2e-cluster-ldap)",
                   "e2e-cluster-k3d (e2e-cluster-external)"]}),
    # The contract and what speaks it: the SDK stage and every harness suite;
    # the analytics engine's reference cases add the suites its crate does not.
    (["proto/*", "codegen/*", "Dockerfile.codegen", "e2e/interop/*", "e2e/book/*", "deploy/harness/*",
      "deploy/nats/*", "deploy/contract/*", "crates/analytics-engine/reference_cases/*"],
     {"stages": ["sdk first-run image"], "harness": ["lake", "orders", "tickets"]}),
    # Each store's suites.
    (["e2e/lake/*", "e2e/prepared/*", "e2e/activity/*"], {"harness": ["lake"]}),
    (["e2e/orders/*", "e2e/access-per-role/*", "e2e/plugin-area/*"], {"harness": ["orders"]}),
    (["e2e/tickets/*", "e2e/one-id/*", "e2e/service-account/*", "e2e/archive/*"], {"harness": ["tickets"]}),
]


def declared() -> list[tuple[str, str, list[str] | None]]:
    """Each job of the table with the binaries it declares, as job_map reads them."""
    return ([("stages", leg["stage"], leg.get("binaries")) for leg in STAGE_LEGS]
            + [("harness", g["group"], g.get("binaries")) for g in HARNESS_GROUPS]
            + [("clusters", cluster_name(run), run.get("binaries")) for run in CLUSTERS])


def unit_tests(paths: list[str]) -> str:
    """The crates whose unit tests a pull request's stage leg runs, or `none`."""
    import job_map
    return " ".join(job_map.unit_tests(ROOT, paths)) or "none"


def bare(jobs: list[dict]) -> list[dict]:
    """Jobs as ci.yaml's matrices take them: without their declarations."""
    return [{k: v for k, v in job.items() if k != "binaries"} for job in jobs]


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
    import job_map  # the generator: read only where a pull request's paths are, never by reuse or proof
    names = job_map.reached(ROOT, paths)
    if names is None:
        return {"full": True, "why": why + ["a path under crates/ in no crate of the workspace: everything"]}
    for key, jobs in job_map.chosen(declared(), names).items():
        chosen[key] |= set(jobs)
    if names:
        why.append(f"the crates changed are linked into {', '.join(sorted(names))}: the jobs declaring them")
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


def trailer_check(message: str, asked: str) -> list[str]:
    """CI-2(a), before a push: a `Ci-Tier:` line in the head commit's
    message is one git reads as its trailer, asking for `full`, the one value
    the plan takes. A blank line inside the trailer block, or a line there
    git does not take as a trailer, leaves it unread: the pull request runs
    its fast tier and proves nothing the queue could reuse."""
    written = [line.strip() for line in message.splitlines() if re.match(rf"(?i)\s*{TIER_TRAILER}\s*:", line)]
    if written and asked != "full":
        return [f"the head commit says {written[0]!r}, and git reads its {TIER_TRAILER} trailer as "
                f"{asked or 'nothing'!r}: keep `{TIER_TRAILER}: full` in the message's last paragraph, with no "
                "blank line inside that trailer block"]
    return []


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
    first = [run for run in clusters if cluster_name(run) in FIRST]
    short = [run for run in clusters if run not in first]
    out = {
        "full": "true" if every else "false",
        "unit_tests": "all" if every else unit_tests(paths),
        "stages": json.dumps({"include": bare(stages)}),
        "stage_names": json.dumps([leg["stage"] for leg in stages]),
        "harness": json.dumps({"include": bare(harness)}),
        "harness_any": "true" if harness else "false",
        "harness_left": json.dumps({"include": bare(left_harness)}),
        "harness_left_any": "true" if left_harness else "false",
        "clusters": json.dumps({"include": bare(clusters)}),
        "clusters_first": json.dumps({"include": bare(first)}),
        "clusters_first_any": "true" if first else "false",
        "clusters_short": json.dumps({"include": bare(short)}),
        "clusters_short_any": "true" if short else "false",
        "clusters_left": json.dumps({"include": bare(left_clusters)}),
        "clusters_left_any": "true" if left_clusters else "false",
        "why": json.dumps(chosen["why"]),
        "reuse": "false",
        "proved_by": "",
    }
    if event == "merge_group" and proved_by.isdigit():
        out.update({
            "reuse": "true",
            "proved_by": proved_by,
            "harness_left": json.dumps({"include": bare(HARNESS_GROUPS)}),
            "harness_left_any": "true",
            "clusters_left": json.dumps({"include": bare(CLUSTERS)}),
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
# by every job from there: the CLI's commit at the release tools/ci-cli.txt
# pins, the platform's commit tools/ci-platform.txt pins, the SDK's at the
# ref tools/ci-sdk.sh chose, and the version of the chart published last,
# which the upgrade run starts from.
INPUTS = ("cli", "platform", "sdk", "chart")
SHA = re.compile(r"^[0-9a-f]{40}$")
CHART_VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.+-]+)?$")


def valid_input(name: str, value: str) -> bool:
    return bool((CHART_VERSION if name == "chart" else SHA).match(value or ""))


def inputs(read: dict[str, str], sdk_ref: str, cli_ref: str = "") -> dict[str, str]:
    """The tier job's outputs for what it read: each input as read, or
    empty where it was not read or is not what it should be; and the refs
    the jobs check the SDK and the CLI out at, each its commit where read
    and its pinned ref where not, never the repository's default branch."""
    out = {name: (read.get(name, "").strip() if valid_input(name, read.get(name, "").strip()) else "")
           for name in INPUTS}
    out["sdk_ref"] = out["sdk"] or sdk_ref
    out["cli_ref"] = out["cli"] or cli_ref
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
# PROOF_JOBS succeeded; or a pull request's second attempt after listed
# failures (P-5, below), dated attempt 1's start. A tag written again by any other run carries no
# proof, so it can only be lost, never made up.
PROOF_PREFIX = "dev.open-meridian.ci.proof."
PROOF_FORMAT = "1"
PROOF_EVENTS = ("pull_request", "merge_group")
# Every job of the full table, by its id in ci.yaml: `check` holds the
# workflow's jobs to this list, so a job added there is added here.
PROOF_JOBS = ["tier", "static", "images", "compile", "stages", "e2e-harness", "e2e-cluster-k3d", "e2e-cluster-order",
              "e2e-cluster-k3d-short", "e2e-cluster-arm64", "claims-check", "footprint-judge", "ci-local"]
# Jobs that report a check the run leaves to the queue; never in a full run.
CARRIERS = ["e2e-harness-left", "e2e-cluster-left"]
WHEN = "%Y-%m-%dT%H:%M:%SZ"


def proof_record(event: str, attempt: str, same_repo: bool, full: str, needs: dict, tree: str, commit: str,
                 run: str, repository: str, read: dict[str, str], now: datetime.datetime,
                 first: dict | None = None) -> tuple[dict[str, str] | None, str]:
    """The proof a run records on its candidate, or None and why not.
    `first` is attempt 1 as read_attempt_one() reads it, for attempt 2."""
    if event not in PROOF_EVENTS:
        return None, f"a {event} run proves nothing for the merge queue"
    if event == "pull_request" and not same_repo:
        return None, "a pull request's run from a fork proves nothing"
    if attempt == "2" and event != "pull_request":
        return None, f"attempt 2 of a {event} run proves nothing: only a pull request's second attempt can"
    if attempt not in ("1", "2"):
        return None, f"attempt {attempt} of a run proves nothing: only a first attempt does, or a second after listed failures"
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
    if attempt == "2":
        matched, why = second_attempt(first)
        if matched is None:
            return None, f"attempt 2 proves nothing here: {why}"
        record["time"], record["matched"] = first["started"], why
        return ({PROOF_PREFIX + key: value for key, value in record.items()},
                f"run {run}'s second attempt proves tree {tree}: attempt 1 failed only on {why}")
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


# ── A second attempt's proof (P-5, PO 2026-12-11) ──────────────────────────

# Attempt 2 of a pull request's run from this repository proves its tree as
# a first attempt does, and only where every job attempt 1 did not pass is
# one in which no product was installed and no test of ours ran, read from
# GitHub's own records of attempt 1's steps, never from text our code wrote:
#   S-1, a runner that died in the cluster's bring-up: an e2e-cluster-k3d
#     job (the arm64 run's too) whose step `make e2e-cluster-k3d` failed
#     within BRING_UP_SECONDS of starting, whose proof that the make said the
#     cluster was ready failed (the target that installs and tests starts
#     only after that line), and whose proof that ip and docker answer
#     failed (the runner stalled). How the job ended is not read.
#   S-2, GitHub's artifact service lost: a stage leg's, a harness group's
#     or a cluster run's job whose one failed step is the gate-images
#     action, every make of it skipped, with the download action's own
#     error as a failure annotation (DOWNLOAD_ERROR).
# Derived failures: ci-local, the aggregate, where a match failed; and the
# cluster jobs' judges, claims-check and footprint-judge, where a cluster
# job matched. Each judges every cluster job's artifacts, so attempt 1's
# judge failed by name on the dead job's missing ones (run 48916808030:
# claims-check's make ran, "in the ledger, and this run did not measure
# it"); attempt 2 runs it again over all of them, and its success there is
# read from `needs` as every job's is. The evidence's check run, `watchdog:
# <job>`, listed beside its job as neutral, is not a job of the run.
# Attempt 1 is read only to refuse: any read that fails, any job not ended,
# with no steps, or not of these kinds, and any failure that matches
# nothing, writes no proof. The proof is dated attempt 1's start, so its
# day counts from its oldest job, and it names each matched job and its
# signature. The reader refuses one where the pull request changes a file
# a signature rests on (SIGNATURE_FILES); .github/* and this file are
# GUARDED already.
READY_LINE = "e2e-cluster-k3d: the cluster is ready"
CLUSTER_MAKE = "make e2e-cluster-k3d"
READY_PROOF = "Proof: the cluster was made ready"
ANSWERS_PROOF = "Proof: ip and docker answer"
BRING_UP_SECONDS = 180
# The ready proof's red counts only where the proof said it, inside its own
# `timeout 10` (the step reads its 124 as a warning that passes); one that
# ran on to its step's limit said nothing (whole seconds, and its set-up).
READY_PROOF_SECONDS = 15
GATE_IMAGES = re.compile(r"Run \S*\.github/actions/gate-images")
DOWNLOAD_ERROR = "Unable to download artifact(s)"
CLUSTER_RUN = "e2e-cluster-k3d ("
S2_JOBS = ("ci-local (", "e2e-harness (", CLUSTER_RUN)
AGGREGATE = "ci-local"
JUDGES = ("claims-check", "footprint-judge")
EVIDENCE = "watchdog: "
SIGNATURES = ("S-1", "S-2")
# What the cluster's bring-up runs before it says the cluster is ready, the
# script whose proofs S-1 reads, and what the same runner runs before the
# make (review of ci-theme-1, finding 4): its disk, k3s's images, our
# images' load, the tools' fetch and the arm64 run's caches and its image
# build (the Makefile's and the Dockerfile's). `check` holds every script
# the recipe or those steps run to this list (ci_proof_steps.py).
SIGNATURE_FILES = ("Makefile", "tools/ci-watchdog.sh", "e2e/cluster/stuck-sandbox.sh", "e2e/cluster/nodes-steady.sh",
                   "e2e/cluster/image-load.sh", "e2e/cluster/node-state.sh", "tools/free-runner-disk.sh",
                   "tools/ci-k3s-images.sh", "tools/ci-images.sh", "tools/ci-tools.sh", "tools/ci-cargo-cache.sh",
                   "Dockerfile")


def seconds_of(step: dict) -> float | None:
    try:
        began, ended = (datetime.datetime.strptime(step[key], WHEN) for key in ("started_at", "completed_at"))
    except (KeyError, TypeError, ValueError):
        return None
    return (ended - began).total_seconds()


def signature(job: dict) -> str:
    """S-1 or S-2 where attempt 1's job matches one, else nothing."""
    name, steps = job.get("name") or "", job.get("steps") or []
    result = {step.get("name"): step.get("conclusion") for step in steps if isinstance(step, dict)}
    if name.startswith(CLUSTER_RUN) and job.get("conclusion") in ("failure", "cancelled"):
        make, ready = (next((step for step in steps if step.get("name") == named), None)
                       for named in (CLUSTER_MAKE, READY_PROOF))
        took, read = (seconds_of(step) if step else None for step in (make, ready))
        if (make and make.get("conclusion") == "failure" and took is not None and took <= BRING_UP_SECONDS
                and result.get(READY_PROOF) == "failure" and read is not None and read <= READY_PROOF_SECONDS
                and result.get(ANSWERS_PROOF) == "failure"):
            return "S-1"
    if name.startswith(S2_JOBS) and job.get("conclusion") == "failure":
        failed = [step.get("name") or "" for step in steps if step.get("conclusion") != "success"
                  and step.get("conclusion") != "skipped"]
        makes = [step for step in steps if (step.get("name") or "").startswith("make ")]
        said = [a.get("message") or "" for a in job.get("annotations") or [] if isinstance(a, dict)
                and a.get("annotation_level") == "failure"]
        if (len(failed) == 1 and GATE_IMAGES.fullmatch(failed[0]) and makes
                and all(step.get("conclusion") == "skipped" for step in makes)
                and any(message.startswith(DOWNLOAD_ERROR) for message in said)):
            return "S-2"
    return ""


def second_attempt(first: dict | None) -> tuple[list[tuple[str, str]] | None, str]:
    """Attempt 1's jobs that kept a first attempt from proving the tree,
    each with its signature, or None and why attempt 2 proves nothing."""
    if not isinstance(first, dict) or not isinstance(first.get("jobs"), list):
        return None, "attempt 1's jobs could not be read"
    try:
        datetime.datetime.strptime(first.get("started") or "", WHEN)
    except (TypeError, ValueError):
        return None, f"attempt 1's start {first.get('started')!r} could not be read"
    matched, derived = [], []
    for job in first["jobs"]:
        if not isinstance(job, dict) or job.get("status") != "completed":
            return None, f"attempt 1's job {job.get('name') if isinstance(job, dict) else job!r} had not ended"
        name, result = job.get("name") or "", job.get("conclusion")
        if result in ("success", "skipped") or (result == "neutral" and name.startswith(EVIDENCE)):
            continue
        if not job.get("steps"):
            return None, f"attempt 1's {name} ({result}) has no steps left to read"
        found = signature(job)
        if found:
            matched.append((name, found))
        elif name == AGGREGATE or name in JUDGES:
            derived.append(name)
        else:
            return None, f"attempt 1's {name} was {result}, and matches no listed signature"
    if not matched:
        return None, "attempt 1 failed no job a listed signature matches"
    if any(name in JUDGES for name in derived) and not any(name.startswith(CLUSTER_RUN) for name, _ in matched):
        return None, "a judge of the cluster jobs failed on attempt 1, and no cluster job matched a signature"
    return matched, "; ".join(f"{sig} {name}" for name, sig in matched)


def read_attempt_one(repository: str, run: str, fetch, per_page: int = 100) -> dict | None:
    """Attempt 1 of the run, as second_attempt() reads it: when it started,
    its jobs and their steps, and the annotations of a job whose gate-images
    step failed; None on any failure to read. `fetch(path)` is the API's
    JSON answer for a path under the API's root, or raises."""
    try:
        started = fetch(f"repos/{repository}/actions/runs/{run}/attempts/1")["run_started_at"]
        jobs: list = []
        for page in range(1, 11):
            got = fetch(f"repos/{repository}/actions/runs/{run}/attempts/1/jobs?per_page={per_page}&page={page}")
            jobs += got["jobs"]
            if len(jobs) >= got["total_count"] or not got["jobs"]:
                break
        if len(jobs) != got["total_count"]:
            return None
        for job in jobs:
            if any(GATE_IMAGES.fullmatch(step.get("name") or "") and step.get("conclusion") == "failure"
                   for step in job.get("steps") or []):
                job["annotations"] = fetch(f"repos/{repository}/check-runs/{job['id']}/annotations?per_page=100")
    except (KeyError, TypeError, ValueError, AttributeError, OSError):
        return None
    return {"started": started, "jobs": jobs}


def api_fetch(path: str):
    """GET the API's root + path with the run's token, bounded."""
    import urllib.request
    request = urllib.request.Request(f"{os.environ.get('GITHUB_API_URL', 'https://api.github.com')}/{path}",
                                     headers={"Authorization": f"Bearer {os.environ.get('GH_TOKEN', '')}",
                                              "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(request, timeout=READ_SECONDS) as answer:
        return json.loads(answer.read().decode("utf-8"))


def second_refused(proof: dict[str, str], changed: list[str] | None) -> str:
    """Why an attempt-2 proof is not reused, or nothing."""
    if proof["event"] != "pull_request":
        return f"it is attempt 2 of a {proof['event']} run: only a pull request's second attempt proves"
    items = [item for item in (proof.get("matched") or "").split("; ") if item]
    if not items:
        return "it is attempt 2's and names no job a listed signature matched"
    for item in items:
        sig, _, job = item.partition(" ")
        if sig not in SIGNATURES or not job:
            return f"it is attempt 2's and names {item!r}, no listed signature's job"
    touched = sorted(set(changed or ()) & set(SIGNATURE_FILES))
    if touched:
        return f"it is attempt 2's, and the change touches {touched[0]}, which a signature rests on"
    return ""

# ── The queue reuses a proof: all or nothing ───────────────────────────────

# The merge queue's run reuses an earlier run's proof of its tree, and runs
# none of the table again, only where every one of these holds; anything
# else, an error reading the candidate included, runs everything. The queue
# commit merges one pull request onto its base; its diff touches none of the
# files that write or read the proof; the outside inputs this run read are
# all read and the proof's; and both candidates, tested-<tree>, carry the
# same proof, from a first attempt of a pull request's or the queue's run in
# this repository (or a pull request's second attempt after listed failures,
# where the change touches no SIGNATURE_FILES), younger than PROOF_MAX_AGE, naming this tree and the
# commit the branch carried, and say a version naming that commit as
# publish does, by its first COMMIT_ABBREV characters, which publish
# promotes. ci-local reads the proof again before it passes.
PROOF_MAX_AGE = datetime.timedelta(hours=24)
VERIFY_WITHIN = datetime.timedelta(hours=1)
GUARDED = (".github/*", "tools/ci_tier.py", "tools/ci_proof_steps.py", "tools/release-candidate.sh", "tools/job_map.py",
           "tools/pre_push.py")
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
                 now: datetime.datetime, changed: list[str] | None = None) -> str:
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
    if proof["attempt"] == "2":
        why = second_refused(proof, changed)
        if why:
            return why
    elif proof["attempt"] != "1":
        return f"it is attempt {proof['attempt']}'s, neither a first attempt's nor a second's after listed failures"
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
        why = refuse_proof(proof, tree, commit, repository, current, now, changed)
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
    ("images", "ref: ${{ needs.tier.outputs.cli_ref }}"),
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


def stage_images(makefile: str) -> dict[str, set[str]]:
    """The images each stage leg's stages run, by their names in the
    Makefile's IMAGE_TARGETS (`make ci-images`): each image target a leg's
    stage targets reach, through prerequisites and the targets a recipe
    hands to $(MAKE). Read from the Makefile's text, with a prerequisite
    inside a condition counted, and no make run: a dry run still runs the
    recipe lines that name $(MAKE)."""
    makefile = makefile.replace("\\\n", " ")
    rules: dict[str, set[str]] = {}
    targets: list[str] = []
    for line in makefile.splitlines():
        rule = re.match(r"([A-Za-z0-9_.-]+(?:[ \t]+[A-Za-z0-9_.-]+)*)[ \t]*:(?!=)(.*)$", line)
        if rule:
            targets, named = rule.group(1).split(), rule.group(2)
        elif line.startswith("\t") and "$(MAKE)" in line:
            named = line.split("$(MAKE)", 1)[1]
        else:
            if line.strip() and not line.startswith(("\t", "#")):
                targets = []
            continue
        for target in targets:
            rules.setdefault(target, set()).update(re.findall(r"[A-Za-z0-9_.-]+", named))
    images = re.search(r"^IMAGE_TARGETS := (.*)$", makefile, re.M)
    images = set(images.group(1).split()) if images else set()

    def reached(target: str, seen: set[str]) -> set[str]:
        if target in rules and target not in seen:
            seen.add(target)
            for named in () if target in images else rules[target]:
                reached(named, seen)
        return seen
    return {leg["stage"]: {t.removesuffix("-image") for s in leg["stage"].split()
                           for t in reached(f"stage-{s}", set()) & images}
            for leg in STAGE_LEGS}


def legs_check(text: str, needed: dict[str, set[str]]) -> list[str]:
    """Each stage leg loads the images its stages run, and no other, from
    the artifacts the images and compile jobs saved them in; and ci.yaml's
    legs are this file's, each with its artifacts and its images. A stage
    given a target that runs an image its leg does not load passes the
    local gate, which has every image, and fails in CI alone (PR run
    48732811513: check-image-notices read the analytics image in a leg
    that loaded the runtime's, the SDK's and the version check's)."""
    missed = []
    saved = {name: artifact
             for artifact, names in re.findall(r'ci-images\.sh save "\$RUNNER_TEMP/([\w-]+)" ([\w -]+)', text)
             for name in names.split()}
    legs = re.search(r"^  stages:\n(.*?)\n    steps:", text, re.S | re.M)
    written = [dict(re.findall(r"^\s+(?:- )?(stage|artifacts|images): (.+?)\s*$", block, re.M))
               for block in re.split(r"(?m)^(?=\s+- stage: )", legs.group(1) if legs else "")[1:]]
    for leg in STAGE_LEGS:
        stage, images, artifacts = leg["stage"], set(leg["images"].split()), set(leg["artifacts"].split())
        if {k: leg[k] for k in ("stage", "artifacts", "images")} not in written:
            missed.append(f"ci.yaml's stage leg {stage} does not load this file's artifacts and images for it: "
                          f"{leg['artifacts']}; {leg['images']}")
        if images != needed.get(stage):
            missed.append(f"the stage leg {stage} loads {sorted(images)}, and its stages run "
                          f"{sorted(needed.get(stage, []))} (the Makefile's image targets they reach)")
        unsaved = sorted(images - set(saved))
        if unsaved:
            missed.append(f"the stage leg {stage} loads {unsaved}, which ci.yaml saves in no artifact")
        elif artifacts != {saved[name] for name in images}:
            missed.append(f"the stage leg {stage} downloads {sorted(artifacts)}, and its images are saved in "
                          f"{sorted({saved[name] for name in images})}")
    return missed


# The cluster runs' two jobs (CI-1, FIRST above): one job's steps, by a YAML
# anchor, under one name; the first made as the images job ends, with
# e2e-cluster-order, and the rest only once that has ended. Either runs where
# e2e-cluster-order failed or was skipped, to fail by name rather than be
# skipped: GitHub counts a skipped required check as passed.
CLUSTER_JOBS = ["e2e-cluster-k3d", "e2e-cluster-k3d-short"]
ORDER_JOB = "e2e-cluster-order"


def order_check(jobs: dict[str, str]) -> list[str]:
    missed = []
    first, short, order = (jobs.get(job, "") for job in (*CLUSTER_JOBS, ORDER_JOB))
    if not FIRST or not set(FIRST) <= set(ALL_CLUSTERS):
        missed.append(f"FIRST names {sorted(set(FIRST) - set(ALL_CLUSTERS))}, no cluster run's, or none")
    if job_needs(first) != ["tier", "images"] or job_needs(order) != ["tier", "images"]:
        missed.append(f"ci.yaml's {CLUSTER_JOBS[0]} and {ORDER_JOB} are not both made as the images job ends "
                      "(needs: [tier, images])")
    if job_needs(short) != ["tier", "images", ORDER_JOB]:
        missed.append(f"ci.yaml's {CLUSTER_JOBS[1]} is not made only once {ORDER_JOB} has ended "
                      f"(needs: [tier, images, {ORDER_JOB}])")
    for block, part, job in ((first, "first", CLUSTER_JOBS[0]), (short, "short", CLUSTER_JOBS[1])):
        for needle in (f"matrix: ${{{{ fromJSON(needs.tier.outputs.clusters_{part}) }}}}",
                       f"needs.tier.outputs.clusters_{part}_any != 'false'"):
            if needle not in block:
                missed.append(f"ci.yaml's {job} does not run the plan's {part} cluster runs ({needle})")
        if not job_if(block).startswith("${{ !cancelled()"):
            missed.append(f"ci.yaml's {job} does not run whatever came before it but a cancel (if: !cancelled())")
    if "\n    steps: &cluster-steps\n" not in first or "\n    steps: *cluster-steps\n" not in short:
        missed.append(f"ci.yaml's {CLUSTER_JOBS[1]} does not run {CLUSTER_JOBS[0]}'s steps "
                      "(steps: &cluster-steps, then steps: *cluster-steps)")
    def head(block: str) -> list[str]:
        return re.findall(r"(?m)^(?:    (?:name|runs-on|timeout-minutes):|      checks:).*$", block)
    if not head(first) or head(first) != head(short):
        missed.append(f"ci.yaml's {CLUSTER_JOBS[1]} differs from {CLUSTER_JOBS[0]} in its name, runner, limit or "
                      "permissions")
    for job in GATING:
        for cluster_job in CLUSTER_JOBS:
            if cluster_job not in job_needs(jobs.get(job, "")):
                missed.append(f"ci.yaml's {job} does not wait on {cluster_job}, so it could judge before its runs end")
    for job in (*CLUSTER_JOBS, ORDER_JOB):
        if f'.["{job}"]' not in jobs.get("ci-local", ""):
            missed.append(f"ci.yaml's ci-local does not hold {job} to success or skipped on a pull request")
    return missed


def check(workflow: pathlib.Path, makefile: pathlib.Path) -> list[str]:
    import job_map
    from ci_proof_steps import second_attempt_check
    root = makefile.resolve().parent
    return (check_text(workflow.read_text(encoding="utf-8"), makefile_stages(makefile)) + job_map.check(root, declared())
            + legs_check(workflow.read_text(encoding="utf-8"), stage_images(makefile.read_text(encoding="utf-8")))
            + abbrev_check((root / "tools/release-candidate.sh").read_text(encoding="utf-8"),
                           (root / ".github/workflows/publish.yaml").read_text(encoding="utf-8"))
            + second_attempt_check(workflow.read_text(encoding="utf-8"), makefile.read_text(encoding="utf-8"),
                                   (root / "tools/ci-watchdog.sh").read_text(encoding="utf-8")))


def check_text(text: str, local_stages: list[str]) -> list[str]:
    missed = []
    queue = plan("merge_group", [])
    if queue["full"] != "true":
        missed.append("the merge queue's plan is not every job")
    if json.loads(queue["stages"])["include"] != bare(STAGE_LEGS):
        missed.append("the merge queue's plan leaves a stage leg out")
    if json.loads(queue["harness"])["include"] != bare(HARNESS_GROUPS):
        missed.append("the merge queue's plan leaves a harness group out")
    if json.loads(queue["clusters"])["include"] != bare(CLUSTERS):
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
        ("tools/ci_tier.py plan", "the tier job running the plan"),
        ('UNIT_TESTS="$UNIT_TESTS"', "the stage legs told the plan's unit tests"),
        ("unit_tests: ${{ steps.plan.outputs.unit_tests }}", "the tier job giving the plan's unit tests"),
        ('--base-ref "$BASE_REF"', "the plan told the branch a pull request merges into"),
        ("needs.tier.outputs.harness_any != 'false'", "the harness job run unless the plan says none"),
        ("needs.tier.outputs.full != 'false'", "the arm64 run run unless the plan says the pull request's tier"),
        ("every job of the merge queue's run succeeded", "ci-local failing a queue run where a job did not succeed"),
    ):
        if needle not in text:
            missed.append(f"ci.yaml does not hold {what} ({needle})")
    jobs = jobs_of(text)
    missed += order_check(jobs)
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
    if (reused["reuse"] != "true" or json.loads(reused["harness_left"])["include"] != bare(HARNESS_GROUPS)
            or json.loads(reused["clusters_left"])["include"] != bare(CLUSTERS)):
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
    from ci_proof_steps import stalled_path_check  # P-5's steps, a module of their own (S2)
    missed += stalled_path_check(text)
    static = jobs.get("static", "")
    if static.count("if: env.RUN_STAGE == 'true'") != len(re.findall(r"(?m)^      - (?:name|uses):", static)) - 1:
        missed.append("ci.yaml's static runs a step on a reuse other than the checks stage's")
    return missed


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
    ip.add_argument("--cli-ref", default="")
    pp = sub.add_parser("proof")
    for flag in ("--event", "--attempt", "--same-repo", "--full", "--needs", "--tree", "--run", "--repository"):
        pp.add_argument(flag, required=True)
    for name in INPUTS:
        pp.add_argument(f"--{name}", default="")
    sub.add_parser("table")
    sub.add_parser("suites")
    sub.add_parser("trailer").add_argument("--head", default="HEAD")
    c = sub.add_parser("check")
    c.add_argument("--workflow", default=".github/workflows/ci.yaml")
    c.add_argument("--makefile", default="Makefile")
    asked = parser.parse_args()
    if asked.self_test:
        import test_ci_tier  # the self-test and its planted cases, a module of their own
        return test_ci_tier.self_test()
    if asked.command in ("plan", "left"):
        pull = asked.event == "pull_request" and asked.base
        paths = changed_files(asked.base, asked.head) if pull else None
        out = plan(asked.event, paths, asked.base_ref, asked_tier(asked.head) if pull else "", asked.proved_by)
        print(left(out) if asked.command == "left" else "\n".join(f"{key}={value}" for key, value in out.items()))
        return 0
    if asked.command == "trailer":
        missed = trailer_check(git_out("log", "-1", "--format=%B", asked.head), asked_tier(asked.head))
        for line in missed:
            print(f"ci-tier trailer FAILED: {line}", file=sys.stderr)
        return 1 if missed else 0
    if asked.command == "inputs":
        out = inputs({name: getattr(asked, name) for name in INPUTS}, asked.sdk_ref, asked.cli_ref)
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
            # Attempt 1, read only where a second attempt could prove.
            first = (read_attempt_one(asked.repository, asked.run, api_fetch)
                     if asked.attempt == "2" and asked.event == "pull_request" and asked.same_repo == "true" else None)
            record, why = proof_record(asked.event, asked.attempt, asked.same_repo == "true", asked.full, needs,
                                       asked.tree, carried(), asked.run, asked.repository,
                                       {name: getattr(asked, name) for name in INPUTS},
                                       datetime.datetime.now(datetime.timezone.utc), first)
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
