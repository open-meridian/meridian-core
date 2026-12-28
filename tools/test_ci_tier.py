"""tools/ci_tier.py's self-test: the tiers' plans, the job map's selection,
the check's reading of ci.yaml, and the planted cases a merge queue's run must
never take as a proof, run through the workflow's own steps where they can be.
Run by `python3 tools/ci_tier.py --self-test`.
"""
from __future__ import annotations

import datetime
import json
import os
import pathlib
import re
import subprocess
import tempfile
import textwrap

import job_map
from ci_tier import *  # noqa: F403 -- the self-test reads the module whole
from ci_proof_steps import *  # noqa: F403 -- P-5's classifier and its checks

CI_TIER = str(pathlib.Path(__file__).resolve().parent / "ci_tier.py")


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
        ("9: the CLI's pinned release moved", reused(current={**READ, "cli": "9" * 40})[0]),
        ("9: the platform's pinned commit moved", reused(current={**READ, "platform": "9" * 40})[0]),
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
    """A repository whose base holds this file, the modules it imports and a stand-in
    release-candidate.sh that says aside/candidate.json: the base."""
    tools = pathlib.Path(repo) / "tools"
    tools.mkdir(parents=True)
    for name in ("ci_tier.py", "job_map.py", "pre_push.py"):
        (tools / name).write_text((pathlib.Path(__file__).parent / name).read_text(encoding="utf-8"), encoding="utf-8")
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


# ── P-5: a second attempt's proof, from planted attempt-1 runs ─────────────

# Attempt 1 started two hours before the proof is read; its jobs as the jobs
# API lists them (GET .../runs/R/attempts/1/jobs), each planted in the shape
# of a real run: S-1's, run 48916808030's e2e-cluster-k3d (e2e-cluster-
# failover, ha, part 2), cancelled at its limit, with the new proof added;
# S-2's, run 48444719704's e2e-cluster-k3d (e2e-cluster-ldap).
STARTED = NOW - datetime.timedelta(hours=2)
HA2 = "e2e-cluster-k3d (e2e-cluster-failover, ha, part 2)"
LDAP = "e2e-cluster-k3d (e2e-cluster-ldap)"
ARM64 = "e2e-cluster-k3d (e2e-cluster, arm64)"
GATE = "Run ./workspace/meridian-core/.github/actions/gate-images"


def steps_of(*named: tuple) -> list[dict]:
    """Steps as the API gives them: (name, conclusion[, seconds]), one after
    another from attempt 1's start."""
    at, out = STARTED + datetime.timedelta(minutes=10), []
    for name, conclusion, *seconds in named:
        took = datetime.timedelta(seconds=seconds[0] if seconds else 1)
        done = at + took if conclusion != "skipped" else at
        out.append({"name": name, "status": "completed", "conclusion": conclusion,
                    "started_at": at.strftime(WHEN), "completed_at": done.strftime(WHEN)})
        at = done
    return out


def death(name: str = HA2, conclusion: str = "cancelled", make: str = "failure", make_seconds: int = 93,
          ready: str = "failure", answers: str = "failure", ready_seconds: int = 1, **step_results: str) -> dict:
    """A cluster job whose runner died in the bring-up, as run 48916808030's
    did: the make failed at 93 s, the cluster never ready, ip and docker
    gave no answer; then the job ran to its limit (or, since #228, ended at
    its last step). Any step named in step_results has that result."""
    named = [("Set up job", "success"), ("The images were built", "success"), ("Run actions/checkout@v4", "success"),
             (GATE, "success"), ("Start the watchdog", "success"), (CLUSTER_MAKE, make, make_seconds),
             ("Proof: making the cluster pulled nothing", "success"), ("Proof: no ready wait gave up", "failure"),
             (READY_PROOF, ready, ready_seconds), ("Proof: the kernel logged no stall", "success"),
             (ANSWERS_PROOF, answers),
             ("Say what the watchdog saw", "success"), ("Probe: names resolve", "success"),
             ("Remove a cluster the make left", "skipped"), ("The failed assertion", "success"),
             ("End a stalled runner's job", "success")]
    named = [(step, step_results.get(step, result), *rest) for step, result, *rest in named]
    return {"id": 150449114648, "name": name, "status": "completed", "conclusion": conclusion,
            "steps": steps_of(*named), "annotations": []}


def lost_download(name: str = LDAP, make: str = "make e2e-cluster-k3d", gate: str = "failure",
                  said: str = "Unable to download artifact(s): Failed to ListArtifacts: Unable to make request: "
                              "ECONNRESET", **step_results: str) -> dict:
    """A job whose gate-images step lost GitHub's artifact service, as run
    48444719704's ldap job did, 26 s in and before the make."""
    named = [("Set up job", "success"), ("The images were built", "success"), (GATE, gate, 26),
             ("Run ./workspace/meridian-core/.github/actions/ci-tools", "skipped"), (make, "skipped"),
             ("Say what the watchdog saw", "success"), ("Remove a cluster the make left", "success"),
             ("The failed assertion", "success")]
    named = [(step, step_results.get(step, result), *rest) for step, result, *rest in named]
    return {"id": 148809286940, "name": name, "status": "completed", "conclusion": "failure",
            "steps": steps_of(*named),
            "annotations": [{"annotation_level": "warning", "message": "Node.js 20 is deprecated."},
                            {"annotation_level": "failure", "message": "FAILED: the step gate-images (failure), "
                                                                       "before the make ran"},
                            {"annotation_level": "failure", "message": said}]}


def passed(name: str) -> dict:
    return {"id": 1, "name": name, "status": "completed", "conclusion": "success",
            "steps": steps_of(("Set up job", "success"), ("make it", "success"))}


def attempt_one(*failed: dict, derived: tuple = ("claims-check", "ci-local"), started: datetime.datetime = STARTED,
                **conclusions: str) -> dict:
    """Attempt 1 of a full run: every job green but those given, failed as
    given, and the derived ones failed after them; the evidence's check run
    (neutral) beside each dead cluster job, as the API lists it."""
    names = ["ci-tier", "ci-local (checks)", "ci-local (stores)", "e2e-harness (lake)", "e2e-cluster-k3d (e2e-cluster)",
             "e2e-cluster-k3d (e2e-cluster, arm64)", "e2e-cluster-order", "footprint-judge", "proof-withdraw"]
    jobs = [passed(name) for name in names if name not in {job["name"] for job in failed}]
    jobs += [{"id": 2, "name": "release-candidate", "status": "completed", "conclusion": "skipped", "steps": []},
             {"id": 3, "name": "e2e-cluster-k3d (${{ matrix.target }})", "status": "completed",
              "conclusion": "skipped", "steps": []}]
    jobs += list(failed)
    jobs += [{"id": 4, "name": f"watchdog: {job['name']}", "status": "completed", "conclusion": "neutral",
              "steps": []} for job in failed if job["steps"] and any(
              s["name"] == ANSWERS_PROOF for s in job["steps"])]
    jobs += [{"id": 5, "name": name, "status": "completed", "conclusion": "failure",
              "steps": steps_of(("Set up job", "success"), (f"make {name}", "failure"))} for name in derived]
    for job in jobs:
        job["conclusion"] = conclusions.get(job["name"], job["conclusion"])
    return {"started": started.strftime(WHEN), "jobs": jobs}


def second(first: dict | None, **changed) -> tuple[dict[str, str] | None, str]:
    """The proof attempt 2 writes: its own jobs all green in `needs`, over
    attempt 1 as given."""
    return written(**{"attempt": "2", "first": first, **changed})


def planted_second_attempts() -> list[tuple[str, bool]]:
    """Each attempt 1 that must make no proof on attempt 2, and whether it
    was refused."""
    test_failed = death(make_seconds=400, ready="success", answers="success", conclusion="failure")
    return [
        ("a test failure: the make said the cluster was ready, and failed", second(attempt_one(test_failed))[0] is None),
        ("a test of ours failed in another job beside a death",
         second(attempt_one(death(), {**passed("ci-local (stores)"), "conclusion": "failure", "steps": steps_of(
             ("Set up job", "success"), ("make ci-stage", "failure"))}))[0] is None),
        ("an install stall after ready: ip and docker gave no answer, the cluster had been made ready",
         second(attempt_one(death(ready="success")))[0] is None),
        ("a timed-out job that printed ready", second(attempt_one(death(ready="success", answers="success")))[0] is None),
        ("a missing ready line with a passing make", second(attempt_one(death(
            make="success", conclusion="failure", ready="skipped", answers="skipped", **{
                "The failed assertion": "failure"})))[0] is None),
        ("the make failed at 200 s", second(attempt_one(death(make_seconds=200)))[0] is None),
        ("ip and docker answered", second(attempt_one(death(answers="success")))[0] is None),
        ("the ready proof never ran (an older run's steps)", second(attempt_one({**death(), "steps": [
            s for s in death()["steps"] if s["name"] != READY_PROOF]}))[0] is None),
        ("the make was cancelled, not failed", second(attempt_one(death(make="cancelled")))[0] is None),
        ("the ready proof failed at its step's limit, not by its own word (review of ci-theme-1, 1)",
         second(attempt_one(death(ready_seconds=60)))[0] is None),
        ("a job with no steps left", second(attempt_one({**death(), "steps": []}))[0] is None),
        ("a job not yet ended", second(attempt_one({**death(), "status": "in_progress", "conclusion": None}))[0]
         is None),
        ("an unknown job failed (the images)", second(attempt_one(death(), {**passed("images"),
                                                                           "conclusion": "failure"}))[0] is None),
        ("a neutral job that is no evidence", second(attempt_one(death(), {**passed("something"),
                                                                          "conclusion": "neutral"}))[0] is None),
        ("attempt 3", second(attempt_one(death()), attempt="3")[0] is None),
        ("attempt 2 of a merge queue's run", second(attempt_one(death()), event="merge_group")[0] is None),
        ("attempt 1's jobs could not be read", second(None)[0] is None),
        ("attempt 1's start could not be read", second({**attempt_one(death()), "started": "soon"})[0] is None),
        ("attempt 1 failed nothing", second(attempt_one(derived=()))[0] is None),
        ("only the derived jobs failed", second(attempt_one())[0] is None),
        # Rule 3 (CTO, 2026-12-12): a judge is forgiven only where a matched
        # job is one it waits on; the arm64 run keeps nothing they read.
        ("claims-check failed beside the arm64 run's death alone", second(attempt_one(death(name=ARM64)))[0] is None),
        ("footprint-judge failed beside the arm64 run's death alone",
         second(attempt_one(death(name=ARM64), derived=("footprint-judge", "ci-local")))[0] is None),
        ("a judge failed beside a lost download in a stage leg, no cluster job matching",
         second(attempt_one(lost_download(name="ci-local (stores)", make="make ci-stage")))[0] is None),
        ("gate-images failed with our own load's error, not the download's",
         second(attempt_one(lost_download(said="ci-images: the archive is not an image"), derived=("ci-local",)))[0]
         is None),
        ("gate-images failed and the make ran", second(attempt_one(lost_download(**{
            "make e2e-cluster-k3d": "failure"}), derived=("ci-local",)))[0] is None),
        ("gate-images failed and another step failed too", second(attempt_one(lost_download(**{
            "The failed assertion": "failure"}), derived=("ci-local",)))[0] is None),
        ("a download error in a job of no listed kind", second(attempt_one(lost_download(name="images"),
                                                                           derived=("ci-local",)))[0] is None),
        ("attempt 2's own jobs not all green", second(attempt_one(death()), needs=green(e2e_cluster_k3d="failure"))[0]
         is None),
    ]


def candidate2(first: dict | None = None, **changed) -> dict:
    record, _ = second(attempt_one(death()) if first is None else first, **changed)
    return {"annotations": dict(record or {}), "version": f"0.1.900+{HEAD_SHA[:COMMIT_ABBREV]}"}


def second_attempt_test(workflow: str, makefile: str, watchdog: str) -> None:
    # Each signature accepted: attempt 2 writes a proof dated attempt 1's
    # start, naming each matched job and its signature.
    for first, matched in ((attempt_one(death()), f"S-1 {HA2}"),
                           (attempt_one(death(conclusion="failure")), f"S-1 {HA2}"),
                           (attempt_one(death(name=ARM64), derived=("ci-local",)), f"S-1 {ARM64}"),
                           (attempt_one(lost_download(), derived=("ci-local",)), f"S-2 {LDAP}"),
                           (attempt_one(lost_download(name="e2e-harness (orders)", make="make e2e-harness"),
                                        derived=("ci-local",)), "S-2 e2e-harness (orders)"),
                           (attempt_one(death(), lost_download()), f"S-1 {HA2}; S-2 {LDAP}")):
        record, why = second(first)
        assert record is not None, (matched, why)
        assert record[PROOF_PREFIX + "attempt"] == "2" and record[PROOF_PREFIX + "matched"] == matched, record
        assert record[PROOF_PREFIX + "time"] == STARTED.strftime(WHEN), record
    for case, refused in planted_second_attempts():
        assert refused, f"planted case not refused: {case}"
    # The reader: an attempt-2 proof is reused as a first attempt's is, and
    # refused where the pull request changes a file a signature reads, where
    # it names no matched job, or names one by no listed signature.
    assert reused({(T1, image): candidate2() for image in CANDIDATES})[0] == PROVED
    good = candidate2()["annotations"]
    for case, store, changed in (
            ("the pull request changes the Makefile", None, ["Makefile"]),
            ("the pull request changes tools/ci-watchdog.sh", None, ["crates/x.rs", "tools/ci-watchdog.sh"]),
            ("the pull request changes e2e/cluster/stuck-sandbox.sh", None, ["e2e/cluster/stuck-sandbox.sh"]),
            # What the same runner runs before the bring-up (review of
            # ci-theme-1, finding 4): its disk, k3s's images, our images'
            # load, and the arm64 run's image build.
            ("the pull request changes tools/free-runner-disk.sh", None, ["tools/free-runner-disk.sh"]),
            ("the pull request changes tools/ci-k3s-images.sh", None, ["tools/ci-k3s-images.sh"]),
            ("the pull request changes tools/ci-images.sh", None, ["tools/ci-images.sh"]),
            ("the pull request changes the Dockerfile the arm64 run builds", None, ["Dockerfile"]),
            ("it names no matched job", {k: v for k, v in good.items() if not k.endswith(".matched")}, None),
            ("it names a signature not listed", {**good, PROOF_PREFIX + "matched": f"S-3 {HA2}"}, None),
            ("it names a matched job by no name", {**good, PROOF_PREFIX + "matched": "S-1"}, None),
            ("it is a merge queue's attempt 2", {**good, PROOF_PREFIX + "event": "merge_group"}, None),
            ("it is attempt 3", {**good, PROOF_PREFIX + "attempt": "3"}, None),
            ("attempt 1 started more than a day ago", candidate2(attempt_one(
                death(), started=NOW - datetime.timedelta(hours=25)))["annotations"], None)):
        held = {(T1, image): {"annotations": store or good, "version": f"0.1.900+{HEAD_SHA[:COMMIT_ABBREV]}"}
                for image in CANDIDATES}
        run, why = reused(held, **({"changed": changed} if changed else {}))
        assert run == "", f"planted case not refused: {case} ({why})"
    # Attempt 1 read from the API: every page, the annotations of a job
    # whose gate-images step failed and of no other, and nothing on any
    # failure to read.
    pages = attempt_one(death(), lost_download())
    asked: list[str] = []

    def fetch(path: str):
        asked.append(path)
        if path.endswith("/attempts/1"):
            return {"run_started_at": pages["started"]}
        if "/check-runs/" in path:
            return [a for j in pages["jobs"] if f"/check-runs/{j['id']}/" in path for a in j["annotations"]]
        page = int(re.search(r"[?&]page=([0-9]+)", path).group(1))
        return {"total_count": len(pages["jobs"]), "jobs": pages["jobs"][(page - 1) * 10:page * 10]}
    read = read_attempt_one("open-meridian/meridian-core", "48916808030", fetch, per_page=10)
    assert read is not None and len(read["jobs"]) == len(pages["jobs"]) and read["started"] == pages["started"], read
    assert [p for p in asked if "/check-runs/" in p] == ["repos/open-meridian/meridian-core/check-runs/148809286940/"
                                                          "annotations?per_page=100"], asked
    assert second(read)[0] is not None

    def broken(path: str):
        raise OSError("ECONNRESET")
    assert read_attempt_one("o/r", "1", broken) is None
    assert read_attempt_one("o/r", "1", lambda path: {"total_count": 99, "jobs": []}
                            if "jobs" in path else {"run_started_at": "x"}) is None
    # The check: the signatures' steps where they are read, the ready line
    # the Makefile prints and the proof looks for, the files a signature
    # reads held by the reader, the read rights on the proof's writer alone,
    # and every step after the proof that a stalled runner still runs bounded
    # and listed, the rest skipped there. Each planted otherwise, refused.
    assert second_attempt_check(workflow, makefile, watchdog) == [], second_attempt_check(workflow, makefile, watchdog)
    assert stalled_path_check(workflow) == [], stalled_path_check(workflow)
    rc = jobs_of(workflow)["release-candidate"]
    for case, planted, said_ in (
            ("the ready proof dropped from the cluster steps",
             workflow.replace(f'name: "{READY_PROOF}"', 'name: "Proof: something else"', 1), READY_PROOF),
            ("the ready proof red on any exit, its timeout's 124 among them (review of ci-theme-1, 1)",
             re.sub(r'(?s)(name: "Proof: the cluster was made ready".*?run: ).*?\n\n',
                    r'\1timeout 10 tools/ci-watchdog.sh proof ready "$RUNNER_TEMP/make.log"\n\n', workflow, count=1),
             READY_PROOF),
            ("the proof's writer without actions: read", workflow.replace(rc, rc.replace("      actions: read\n", "", 1)),
             "actions: read"),
            ("the proof's writer without checks: read", workflow.replace(rc, rc.replace("      checks: read\n", "", 1)),
             "checks: read"),
            ("another job given actions: read", workflow.replace(
                "    permissions:\n      contents: read\n      checks: write\n",
                "    permissions:\n      contents: read\n      actions: read\n      checks: write\n", 1),
             "actions: read")):
        assert planted != workflow, case
        missed = second_attempt_check(planted, makefile, watchdog)
        assert any(said_ in m for m in missed), (case, missed)
    # What every skip and the end step read: the proof's `id: answers`, the
    # make's `id: make`, and the watchdog's stalled= output (review of
    # ci-theme-1, finding 2). Each renamed, refused.
    for case, planted, planted_dog, said_ in (
            ("the stall proof's id renamed", workflow.replace("        id: answers\n", "        id: answered\n", 1),
             watchdog, "id: answers"),
            ("the arm64 run's stall proof's id renamed", "        id: answered\n".join(
                workflow.rsplit("        id: answers\n", 1)), watchdog, "id: answers"),
            ("the make's id renamed", workflow.replace("        id: make\n", "        id: made\n", 1), watchdog,
             "id: make"),
            ("the watchdog no longer writes stalled=", workflow,
             watchdog.replace('echo "stalled=$stalled"', 'echo "stall=$stalled"'), "stalled=")):
        assert planted != workflow or planted_dog != watchdog, case
        missed = stalled_path_check(planted) + second_attempt_check(planted, makefile, planted_dog)
        assert any(said_ in m for m in missed), (case, missed)
    # Rule 3's other half: every job that keeps what the judges read is in
    # both judges' `needs`, so a judge either ran again on attempt 2 over
    # every cluster job's artifacts or passed on attempt 1 with none missing.
    arm_upload = ("      - name: Keep the arm64 run's claims\n        uses: actions/upload-artifact@v4\n"
                  "        with:\n          name: {name}\n          path: x.jsonl\n\n"
                  "      - name: End a stalled runner's job\n")
    arm = jobs_of(workflow)["e2e-cluster-arm64"]
    for case, name in (("an arm64 upload of claims, outside the judges' needs", "arm64-claims"),
                       ("an arm64 upload of a footprint peak, outside the judges' needs", "footprint-peak-arm64")):
        planted = workflow.replace(arm, arm.replace("      - name: End a stalled runner's job\n",
                                                    arm_upload.format(name=name), 1))
        assert planted != workflow, case
        missed = second_attempt_check(planted, makefile, watchdog)
        assert any(name in m and "e2e-cluster-arm64" in m for m in missed), (case, missed)
    # Every script the bring-up runs before the ready line, and every script
    # a cluster job's steps run before the make, is one SIGNATURE_FILES holds
    # (review of ci-theme-1, finding 4). A new one, refused.
    ready_echo = f'\t&& echo "{READY_LINE}'
    for case, planted, planted_make, said_ in (
            ("a new script in the bring-up's recipe before the ready line", workflow,
             makefile.replace(ready_echo, "\t&& e2e/cluster/new-wait.sh \\\n" + ready_echo, 1), "e2e/cluster/new-wait.sh"),
            ("a new script in a variable the recipe expands before the ready line", workflow,
             makefile.replace("K3D_READY = ready() { \\\n", "K3D_READY = ready() { \\\n\t  e2e/cluster/pre-ready.sh; \\\n", 1),
             "e2e/cluster/pre-ready.sh"),
            ("a new script a cluster job's step runs before the make",
             workflow.replace("        run: tools/free-runner-disk.sh\n",
                              "        run: tools/free-runner-disk.sh && tools/fill-the-disk.sh\n"), makefile,
             "tools/fill-the-disk.sh")):
        assert planted != workflow or planted_make != makefile, case
        missed = second_attempt_check(planted, planted_make, watchdog)
        assert any(said_ in m for m in missed), (case, missed)
    for case, planted_make, planted_dog in (
            ("the Makefile no longer prints the ready line",
             makefile.replace(f'echo "{READY_LINE}', 'echo "e2e-cluster-k3d: made', 1), watchdog),
            ("the proof no longer looks for it", makefile, watchdog.replace(READY_LINE, "e2e-cluster-k3d: made"))):
        assert planted_make != makefile or planted_dog != watchdog, case
        assert any(READY_LINE in m for m in second_attempt_check(workflow, planted_make, planted_dog)), case
    names = 'name: "Probe: names resolve"\n'
    subnet = "name: \"Probe: the runner's network is clear of the cluster's subnet\"\n"
    verdict = "name: The failed assertion\n"
    for case, planted, said_ in (
            ("a step without a bound on the stalled path",
             re.sub(rf"({re.escape(verdict)}.*?\n)        timeout-minutes: 1\n", r"\1", workflow, count=1, flags=re.S),
             "The failed assertion"),
            ("a step on the stalled path whose bound is long",
             re.sub(rf"({re.escape(verdict)}.*?\n        timeout-minutes: )1\n", r"\g<1>30\n", workflow, count=1,
                    flags=re.S), "The failed assertion"),
            ("the subnet probe, which runs ip, not skipped on a stalled runner",
             re.sub(rf"({re.escape(subnet)}        if: .*?) && steps\.answers\.outputs\.stalled != 'true'\n",
                    r"\1\n", workflow, count=1), "subnet"),
            # The network probes too: the evidence step sends the same facts,
            # written to a file (review of ci-theme-1, finding 3).
            ("the names probe, which asks the network, not skipped on a stalled runner",
             re.sub(rf"({re.escape(names)}        if: .*?) && steps\.answers\.outputs\.stalled != 'true'\n",
                    r"\1\n", workflow, count=1), "Probe: names resolve"),
            ("a step on the stalled path that asks ip itself",
             workflow.replace('cd workspace/meridian-core && timeout 10 tools/ci-watchdog.sh verdict "$RUNNER_TEMP/make.log"',
                              'cd workspace/meridian-core && ip -br addr && timeout 10 tools/ci-watchdog.sh verdict '
                              '"$RUNNER_TEMP/make.log"', 1), "The failed assertion"),
            ("a new step after the proof, run on a stalled runner",
             workflow.replace("      - name: The failed assertion\n",
                              "      - name: Something new\n        if: always()\n        run: true\n\n"
                              "      - name: The failed assertion\n", 1), "Something new"),
            ("the end step not last", workflow.replace(
                'run: timeout 10 tools/ci-watchdog.sh end "$RUNNER_TEMP/make.log"\n',
                'run: timeout 10 tools/ci-watchdog.sh end "$RUNNER_TEMP/make.log"\n\n'
                "      - name: After the end\n        if: success()\n        run: true\n", 1), "End a stalled runner's job")):
        assert planted != workflow, case
        missed = stalled_path_check(planted)
        assert any(said_ in m for m in missed), (case, missed)


def self_test() -> int:
    assert job_map.self_test() == 0
    queue = plan("merge_group", None)
    assert queue["full"] == "true" and len(json.loads(queue["clusters"])["include"]) == len(CLUSTERS)
    assert queue["clusters_left_any"] == "false" and queue["harness_left_any"] == "false"
    # CI-1: the plan's runs in two, the longest made first (five, one of them
    # in two parts), every other after; a pull request without one of them
    # makes no first job.
    assert len(FIRST) == 6 and queue["clusters_first_any"] == queue["clusters_short_any"] == "true"
    first, short = (json.loads(queue[f"clusters_{part}"])["include"] for part in ("first", "short"))
    assert [cluster_name(r) for r in first] == [name for name in ALL_CLUSTERS if name in FIRST], first
    assert sorted(map(json.dumps, first + short)) == sorted(map(json.dumps, bare(CLUSTERS)))
    # A docs-only pull request: the fast tier alone.
    docs = plan("pull_request", ["INSTALL.md"])
    assert docs["full"] == "false"
    assert [leg["stage"] for leg in json.loads(docs["stages"])["include"]] == ["tests", "broker dashboards", "stores-1", "stores-2", "stores-3"]
    assert [cluster_name(r) for r in json.loads(docs["clusters"])["include"]] == ["e2e-cluster-k3d (e2e-cluster)"]
    assert docs["harness_any"] == "false" and docs["clusters_left_any"] == "true"
    assert docs["clusters_first_any"] == "false" and docs["clusters_short"] == docs["clusters"]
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
    assert {cluster_name(r) for r in json.loads(fo["clusters_first"])["include"]} == set(FIRST)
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
    # The crates changed select the jobs declaring a binary they are linked
    # into, from the workspace graph; a crate under every binary, every job
    # that declares one, and no k3s run; a path in no crate, everything.
    clock = select(["crates/clock/src/lib.rs"])
    assert "e2e-cluster-k3d (e2e-cluster-failover, ha, part 1)" in clock["clusters"], clock
    assert not any("k3s" in name for name in clock["clusters"]) and clock["harness"] == ["lake", "orders", "tickets"]
    assert select(["crates/bor/src/lib.rs"])["harness"] == ["orders"]
    assert select(["crates/launcher/src/lib.rs"])["full"]
    # The pull request's unit tests: the crates changed and those depending
    # on them, with a library whose tests are built; the queue's, all of them.
    assert plan("pull_request", ["crates/bor/src/lib.rs"])["unit_tests"] == "meridian-bor meridian-conductor-bin"
    assert plan("pull_request", ["INSTALL.md"])["unit_tests"] == "none" and queue["unit_tests"] == "all"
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
    read = inputs({"cli": sha, "platform": sha, "sdk": sha, "chart": "0.1.512"}, "v0.43.0", "v0.1.68")
    assert (read["sdk_ref"], read["cli_ref"], read["chart"], read["unread"]) == (sha, sha, "0.1.512", ""), read
    unread = inputs({"cli": "", "platform": "main", "sdk": sha[:12], "chart": "latest"}, "v0.43.0", "v0.1.68")
    assert [unread[name] for name in INPUTS] == ["", "", "", ""], unread
    assert (unread["sdk_ref"], unread["unread"]) == ("v0.43.0", "cli platform sdk chart"), unread
    # The CLI unread is checked out at its pinned release, never its main.
    assert unread["cli_ref"] == "v0.1.68", unread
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
    # Each part of the reconfigure run keeps its claims and its history under
    # its own name: one name's second upload is refused, and said by no job.
    for kept in ("claims", "history"):
        assert f"format('reconfigure-{kept}-{{0}}', matrix.part)" in workflow, kept
    # CI-1: the short cluster runs made only once e2e-cluster-order has
    # ended, on the first job's steps, under its name; run where that job
    # failed; and waited on by the judges. Each planted otherwise, refused.
    short = jobs_of(workflow)["e2e-cluster-k3d-short"]
    for old, new, said_ in ((", e2e-cluster-order]", "]", "is not made only once e2e-cluster-order"),
                            ("steps: *cluster-steps", "steps: []", "does not run e2e-cluster-k3d's steps"),
                            ("${{ !cancelled() && ", "${{ success() && ", "does not run whatever came before"),
                            ("clusters_short) }}", "clusters) }}", "does not run the plan's short cluster runs"),
                            ("timeout-minutes: ${{ matrix.timeout || 20 }}", "timeout-minutes: 90",
                             "differs from e2e-cluster-k3d")):
        planted = workflow.replace(short, short.replace(old, new, 1))
        assert planted != workflow and any(said_ in m for m in check_text(planted, stages)), (old, check_text(planted, stages))
    block = jobs_of(workflow)["e2e-cluster-k3d"]
    planted = workflow.replace(block, block.replace("needs: [tier, images]", "needs: [tier, images, e2e-cluster-order]", 1))
    assert planted != workflow and any("are not both made as the images job ends" in m for m in check_text(planted, stages))
    for job in ("footprint-judge", "claims-check", "ci-local"):
        block = jobs_of(workflow)[job]
        planted = workflow.replace(block, re.sub(r", e2e-cluster-k3d-short(?=[,\]])", "", block, count=1))
        assert planted != workflow and any(f"{job} does not wait on e2e-cluster-k3d-short" in m
                                           for m in check_text(planted, stages)), job
    block = jobs_of(workflow)["ci-local"]
    planted = workflow.replace(block, block.replace(', .["e2e-cluster-k3d-short"]', "", 1))
    assert planted != workflow and any("does not hold e2e-cluster-k3d-short to success" in m
                                       for m in check_text(planted, stages))
    # Each stage leg loads the images its stages run (PR run 48732811513):
    # a stage given an image its leg does not load, a leg that loads one
    # its stages do not run, an artifact that does not hold a leg's image,
    # and a leg of ci.yaml's that loads other than the plan's, each refused.
    makefile = (here / "Makefile").read_text(encoding="utf-8")
    needed = stage_images(makefile)
    assert legs_check(workflow, needed) == [], legs_check(workflow, needed)
    assert "analytics" in needed["sdk first-run image"] and "analytics" not in needed["stores-1"], needed
    planted = makefile.replace("\nstage-stores-1:", "\nstage-stores-1: harness-image", 1)
    assert planted != makefile and any("the stage leg stores-1 loads ['tests'], and its stages run ['harness', 'tests']" in m
                                       for m in legs_check(workflow, stage_images(planted)))
    by_make = makefile.replace("\nstage-stores-1:", "\nstage-stores-1:\n\t@$(MAKE) --no-print-directory harness-image\nstage-stores-1:", 1)
    assert "harness" in stage_images(by_make)["stores-1"], stage_images(by_make)
    assert any("the stage leg stores-1 loads ['tests'], and its stages run []" in m
               for m in legs_check(workflow, needed | {"stores-1": set()}))
    planted = workflow.replace("            artifacts: images cluster-images\n", "            artifacts: images\n", 1)
    assert planted != workflow and any("ci.yaml's stage leg sdk first-run image does not load" in m
                                       for m in legs_check(planted, needed))
    planted = workflow.replace('"$RUNNER_TEMP/cluster-images" analytics', '"$RUNNER_TEMP/images" analytics', 1)
    assert planted != workflow and any("sdk first-run image downloads ['cluster-images', 'images'], and its images "
                                       "are saved in ['images']" in m for m in legs_check(planted, needed))
    planted = workflow.replace('tools/ci-images.sh save "$RUNNER_TEMP/cluster-images" analytics\n', "", 1)
    assert planted != workflow and any("loads ['analytics'], which ci.yaml saves in no artifact" in m
                                       for m in legs_check(planted, needed))
    # Each heavy search of the ownership model in exactly one leg: one added
    # to the model and to no leg, one in both, a name no search has, and a
    # leg no stage runs, or that another leg's stage runs, each refused.
    searches = sim_searches(here)
    assert len(searches) > 1 and sim_check(makefile, searches, stages) == [], sim_check(makefile, searches, stages)
    assert any("ownership::tests::added is in no leg" in m
               for m in sim_check(makefile, [*searches, "ownership::tests::added"], stages))
    first = re.search(r"^SIM_LEG_1 := \\\n\t(\S+)", makefile, re.M).group(1)
    planted = makefile.replace("SIM_LEG_2 := ", f"SIM_LEG_2 := {first} ", 1)
    assert any(f"{first} is in SIM_LEG_1 and SIM_LEG_2" in m for m in sim_check(planted, searches, stages))
    assert any(f"SIM_LEG_1 names {first}, which is no heavy search" in m
               for m in sim_check(makefile, [s for s in searches if s != first], stages))
    assert any("SIM_LEG_2 is not run" in m for m in sim_check(makefile, searches, [s for s in stages if s != "sim-2"]))
    planted = makefile.replace("test-sim-ownership SIM_LEG=2", "test-sim-ownership SIM_LEG=1", 1)
    assert planted != makefile and any("SIM_LEG_2 is not run" in m for m in sim_check(planted, searches, stages))
    assert {"sim-1", "sim-2"} <= set(select(["crates/sim/src/ownership/tests.rs"])["stages"])
    # The stores' suites by leg, a share of every suite each: a leg ci-local
    # or CI does not run, one run twice, one passing another's number or
    # another count, and one that runs named suites alone, each refused.
    legs = [leg["stage"] for leg in STAGE_LEGS]
    assert store_check(makefile, stages, legs) == [], store_check(makefile, stages, legs)
    for last in ("stores-3", "stores-1"):
        rest = [s for s in stages if s != last]
        assert store_check(makefile, rest, legs), last
        assert any("of CI's legs are" in m for m in store_check(makefile, stages, [s for s in legs if s != last])), last
        assert store_check(makefile, rest, [s for s in legs if s != last]), last
    assert any("of CI's legs are" in m for m in store_check(makefile, stages, [*legs, "stores-2"]))
    assert store_check(makefile, [s for s in stages if "stores" not in s], [s for s in legs if "stores" not in s])
    for call in ("STORE_LEG=1/3", "STORE_LEG=2/4", "STORE_LEG=2", 'STORE_LEG=2/3 STORE_LEG_SUITES="meridian-bor"', ""):
        planted = makefile.replace("test-store STORE_LEG=2/3", f"test-store {call}".rstrip(), 1)
        assert planted != makefile and any("stage-stores-2 does not make test-store STORE_LEG=2/3" in m
                                           for m in store_check(planted, stages, legs)), call
    twice = "\t@$(MAKE) --no-print-directory test-store STORE_LEG=2/3\n"
    assert store_check(makefile.replace(twice, twice * 2, 1), stages, legs)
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
    planted = workflow.replace(read, read.replace("timeout 45 tools/", "timeout 100 tools/", 1))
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
        out, _ = reuse_said(CI_TIER, repo, base)
        assert [line.partition("=")[0] for line in out.splitlines()] == ["proved_by", "decided_at"], out
        assert out.startswith(f"proved_by={PROVED}\n"), out
        stand_in(aside, head, tree, time=f"x\nproved_by={PROVED}")
        out, log = reuse_said(CI_TIER, repo, base)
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
        text = pathlib.Path(CI_TIER).read_text(encoding="utf-8")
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
    # CI-2(a): a `Ci-Tier:` line git does not read as the trailer asking for
    # `full` -- a blank line inside the trailer block hid four (2026-12-10),
    # or a value the plan does not take -- fails the gate; none, or a good
    # one, passes. Read from real commits, as the gate reads the head's.
    with tempfile.TemporaryDirectory() as repo:
        git_in(repo, "init", "-q")
        for message, ok in (("a change\n\nWhy.\n", True),
                            ("a change\n\nWhy.\n\nCi-Tier: full\nCo-Authored-By: t <t@t>\n", True),
                            ("a change\n\nCi-Tier: full\n\nCo-Authored-By: t <t@t>\n", False),
                            ("a change\n\nWhy.\nCi-Tier: full\n\nCo-Authored-By: t <t@t>\n", False),
                            ("a change\n\nCi-Tier: fast\n", False),
                            ("a change\n\nci-tier: full\n", True)):
            git_in(repo, "commit", "-q", "--allow-empty", "-m", message)
            said = subprocess.run(["python3", CI_TIER, "trailer"], capture_output=True, text=True, cwd=repo,
                                  env=git_env())
            assert (said.returncode == 0) == ok and (ok or "ci-tier trailer FAILED" in said.stderr), (message, said)
    # P-5 (PO 2026-12-11): a second attempt's proof, and the stalled path.
    second_attempt_test(workflow, (here / "Makefile").read_text(encoding="utf-8"),
                        (here / "tools/ci-watchdog.sh").read_text(encoding="utf-8"))
    print("ci_tier: self-test OK")
    return 0
