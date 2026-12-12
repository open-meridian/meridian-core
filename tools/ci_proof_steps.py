"""P-5 (PO 2026-12-11): a second attempt's proof, and its steps in ci.yaml
checked (tools/ci_tier.py check). Attempt 1 read and classified (S-1,
S-2, rule 3's derived failures; the reuse's refusal, which the tier job's
blob guard covers, stays in ci_tier.py); then the checks: the cluster jobs run the make and the two proofs S-1 reads, in
that order; the Makefile says the ready line before it installs and tests,
and the watchdog's `proof ready` looks for it; every script the bring-up
and the steps before it run is among SIGNATURE_FILES; only the proof's
writer may read attempt 1; every job that keeps what the judges read is
in both judges' `needs`; and a runner the proof found stalled runs only a
listed, bounded set of steps after it, then the step that ends its job
(the gap in #228). Kept apart from tools/ci_tier.py for its size (S2), and
GUARDED as it is.

Standard library only, as the gate's other tools.
"""
from __future__ import annotations

import datetime
import fnmatch
import json
import os
import pathlib
import re

from ci_tier import (ALL_CLUSTERS, GUARDED, READ_SECONDS, ROOT, SIGNATURE_FILES, SIGNATURES, WHEN, job_needs, jobs_of,
                     limits)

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
# Derived failures, rule 3 (CTO, reports/2026-12-12-cto-p5-rule3.md):
#   Every attempt-1 job that is neither success nor skipped is one of these,
#   or attempt 2 writes no proof:
#   - an S-1 or S-2 match;
#   - `ci-local`, the aggregate, where at least one job matched;
#   - `claims-check` or `footprint-judge`, where at least one matched job is
#     a job the judges wait on: an `e2e-cluster-k3d` or
#     `e2e-cluster-k3d-short` job (JUDGED). The arm64 run doesn't count,
#     since it keeps nothing the judges read;
#   - the evidence's check run, `watchdog: <job>`, listed as neutral.
#   How a derived job failed isn't read. What stands in for it: on attempt
#   2, `claims-check`, `footprint-judge` and `ci-local` must each be
#   `success` in `needs`, as every job of the table must.
#   `check` holds what makes that enough: every job that keeps an artifact
#   the judges read (`*-claims*`, `footprint-peak*`) is in both judges'
#   `needs` (judged_uploads_check). So a judge either ran again on attempt 2
#   over every cluster job's artifacts, or passed on attempt 1 with none of
#   them missing.
# Each judges every cluster job's artifacts, so attempt 1's judge failed by
# name on the dead job's missing ones (run 48916808030: claims-check's make
# ran, "in the ledger, and this run did not measure it"); attempt 2 runs it
# again over all of them, or it passed on attempt 1 with no judged artifact
# missing.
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
# The runs the judges wait on, e2e-cluster-k3d's and -short's (the plan's
# CLUSTERS), by name: not the arm64 run, though its name starts as theirs.
JUDGED = frozenset(ALL_CLUSTERS)
EVIDENCE = "watchdog: "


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
    if any(name in JUDGES for name in derived) and not any(name in JUDGED for name, _ in matched):
        return None, "a judge of the cluster jobs failed on attempt 1, and no job it waits on matched a signature"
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


# ── The steps P-5 reads, checked ───────────────────────────────────────────

# The jobs whose steps hold S-1's proofs: e2e-cluster-k3d's, which
# e2e-cluster-k3d-short runs by the anchor (order_check), and the arm64 run.
S1_JOBS = ["e2e-cluster-k3d", "e2e-cluster-arm64"]
# The one job that reads attempt 1 (P-5), and the rights it reads with.
PROOF_WRITER = "release-candidate"
READ_RIGHTS = ("actions: read", "checks: read")
# The ready proof's step is red on the proof's own 1 alone (review of
# ci-theme-1, finding 1).
READY_RED_ONLY = '[ "$rc" != 1 ]'
# What a runner the proof found stalled still runs after it, each bounded
# at STALLED_STEP_MINUTES; every other step after the proof is skipped there
# (`steps.answers.outputs.stalled != 'true'`, or success(), false once the
# proof failed). A bound alone is no guarantee: run 48916808030's subnet
# probe, which reads `ip`, hung past its one minute to the job's 40, since
# a step whose stuck child holds its output outlives its bound. So every
# step that asks ip, docker, the cluster or the network is skipped there,
# the network probes too (review of ci-theme-1, finding 3): the evidence,
# which asks through the watchdog's `bounded`, detached and written to a
# file, has sent what they would say in its check run. These read files,
# and none runs one of ASKS itself: the job reaches its end step in minutes.
STALLED_PATH = ("Say what the watchdog saw", "The failed assertion", "End a stalled runner's job")
ASKS = re.compile(r"(?m)(?:^|[;&|(]\s*|\b(?:timeout [0-9]+|then|do|&&|\|\|)\s+)"
                  r"(?:ip|docker|kubectl|k3d|curl|wget|getent|nslookup|dig|ping|helm|gh)\b")
STALLED_STEP_MINUTES = 2
STALLED_ID, MAKE_ID = "answers", "make"
STALLED_SKIP = "steps.answers.outputs.stalled != 'true'"
END_STEP = "End a stalled runner's job"
END_IF = "always() && steps.answers.outputs.stalled == 'true'"


def steps_in(block: str) -> list[tuple[str, str]]:
    """A job's steps, in order, each as its name (or its `uses:`) and text."""
    body = block.split("\n    steps:", 1)[-1]
    out = []
    for step in re.split(r"(?m)^      - ", body)[1:]:
        named = re.search(r'(?m)^(?:        )?name: "?(.*?)"?[ \t]*$', step)
        used = re.search(r"(?m)^(?:        )?uses: (\S+)", step)
        out.append((named.group(1) if named else (used.group(1) if used else ""), step))
    return out


def run_of(text: str) -> str:
    """What a step's (or an action's steps') `run:` keys run, without the
    comments between them: a block's lines, or the one line."""
    out, lines = [], text.splitlines()
    for at, line in enumerate(lines):
        key = re.match(r"^( *)(?:- )?run: (.*)$", line)
        if not key:
            continue
        if key.group(2).strip() not in ("|", ">"):
            out.append(key.group(2))
            continue
        for more in lines[at + 1:]:
            if more.strip() and len(more) - len(more.lstrip()) <= len(key.group(1)):
                break
            out.append(more.strip())
    return "\n".join(line for line in out if line and not line.startswith("#"))


def step_if(step: str) -> str:
    found = re.search(r"(?m)^(?:        )?if: (.*?)[ \t]*$", step)
    return found.group(1) if found else ""


def step_id(step: str) -> str:
    found = re.search(r"(?m)^(?:        )?id: (\S+)[ \t]*$", step)
    return found.group(1) if found else ""


def stalled_path_check(text: str) -> list[str]:
    """Every step after "ip and docker answer" that a stalled runner still
    runs is one of STALLED_PATH, bounded at STALLED_STEP_MINUTES; the rest
    are skipped there; and the last step ends the job (gap in #228). The
    ids every skip and the end step read are the proof's and the make's."""
    missed = []
    jobs = jobs_of(text)
    for job in S1_JOBS:
        steps = steps_in(jobs.get(job, ""))
        names = [name for name, _ in steps]
        if ANSWERS_PROOF not in names:
            missed.append(f"ci.yaml's {job} has no step \"{ANSWERS_PROOF}\"")
            continue
        for name, wanted in ((ANSWERS_PROOF, STALLED_ID), (CLUSTER_MAKE, MAKE_ID)):
            if step_id(dict(steps).get(name, "")) != wanted:
                missed.append(f"ci.yaml's {job} step \"{name}\" is not id: {wanted}, which every skip on a stalled "
                              "runner and its end step read")
        after = steps[names.index(ANSWERS_PROOF) + 1:]
        if not after or after[-1][0] != END_STEP or step_if(after[-1][1]) != END_IF:
            missed.append(f"ci.yaml's {job} does not end with \"{END_STEP}\" (if: {END_IF}), so a stalled runner's "
                          "job waits out its limit")
        for name, step in after:
            when = step_if(step)
            if not when or when.startswith("success()") or STALLED_SKIP in when:
                continue
            bound = limits(step, 8) or limits(step, 0)
            if name not in STALLED_PATH:
                missed.append(f"ci.yaml's {job} runs \"{name}\" on a runner the proof found stalled: skip it there "
                              f"({STALLED_SKIP}) or add it to STALLED_PATH, bounded")
            elif not bound or bound[0] > STALLED_STEP_MINUTES:
                missed.append(f"ci.yaml's {job} runs \"{name}\" on a runner the proof found stalled with no bound of "
                              f"{STALLED_STEP_MINUTES} minutes or less (timeout-minutes)")
            elif ASKS.search(run_of(step)):
                missed.append(f"ci.yaml's {job} runs \"{name}\" on a runner the proof found stalled, and it asks "
                              f"\"{ASKS.search(run_of(step)).group(0).strip()}\" itself: ask through the watchdog, "
                              "detached, or skip it there")
    return missed


SCRIPT = re.compile(r"\b(?:tools|e2e)/[\w./-]+\.(?:sh|py)\b")
LOCAL_ACTION = re.compile(r"(?m)^(?:        )?uses: \./workspace/meridian-core/(\.github/actions/[\w-]+)")


def read_file(path: str) -> str | None:
    file = ROOT / path
    return file.read_text(encoding="utf-8") if file.is_file() else None


def bring_up_scripts(makefile: str, read=read_file) -> set[str]:
    """The scripts e2e-cluster-k3d's recipe runs before it says the cluster
    is ready: named in its lines, in the variables those expand, and run by
    those scripts beside themselves ("$(dirname "$0")/...")."""
    start = makefile.find("\ne2e-cluster-k3d:")
    text = makefile[start:makefile.find(f'echo "{READY_LINE}', start)] if start >= 0 else ""
    defined = {m.group(1): m.group(2) for m in re.finditer(r"(?m)^([A-Z0-9_]+)[ \t]*[:?]?=((?:.*\\\n)*.*)$", makefile)}
    todo, expanded = re.findall(r"\$\(([A-Z0-9_]+)\)", text), set()
    while todo:
        name = todo.pop()
        if name in expanded or name not in defined:
            continue
        expanded.add(name)
        text += "\n" + defined[name]
        todo += re.findall(r"\$\(([A-Z0-9_]+)\)", defined[name])
    scripts = set(SCRIPT.findall(text))
    todo = sorted(scripts)
    while todo:
        path = todo.pop()
        for beside in re.findall(r'\$\(dirname "\$0"\)/([\w.-]+)', read(path) or ""):
            full = str(pathlib.PurePosixPath(path).parent / beside)
            if full not in scripts:
                scripts.add(full)
                todo.append(full)
    return scripts


def before_make_scripts(steps: list[tuple[str, str]], read=read_file) -> set[str]:
    """The scripts a cluster job's steps run before its make, its local
    actions' among them."""
    names = [name for name, _ in steps]
    scripts: set[str] = set()
    for _, step in steps[:names.index(CLUSTER_MAKE)] if CLUSTER_MAKE in names else steps:
        scripts |= set(SCRIPT.findall(run_of(step)))
        for action in LOCAL_ACTION.findall(step):
            scripts |= set(SCRIPT.findall(run_of(read(f"{action}/action.yml") or "")))
    return scripts


def unlisted(paths: set[str]) -> list[str]:
    return sorted(path for path in paths if path not in SIGNATURE_FILES
                  and not any(fnmatch.fnmatch(path, glob) for glob in GUARDED))


# What the judges download (ci.yaml's claims-check and footprint-judge):
# an upload whose name holds one of these keeps what a judge reads.
JUDGED_ARTIFACTS = ("-claims", "footprint-peak")


def judged_uploads_check(text: str) -> list[str]:
    """Rule 3's other half: every job that keeps an artifact the judges
    read is in both judges' `needs`, so a judge either ran again on
    attempt 2 over every one, or passed on attempt 1 with none missing."""
    missed = []
    jobs = jobs_of(text)
    waited = set(job_needs(jobs.get(JUDGES[0], ""))).intersection(*(job_needs(jobs.get(j, "")) for j in JUDGES[1:]))
    for job, block in jobs.items():
        for name, step in steps_in(block):
            kept = re.search(r"(?m)^          name: (.*?)[ \t]*$", step)
            if ("uses: actions/upload-artifact" in step and kept and job not in waited
                    and any(part in kept.group(1) for part in JUDGED_ARTIFACTS)):
                missed.append(f"ci.yaml's {job} keeps {kept.group(1)} (\"{name}\"), which a judge reads, and is not "
                              f"in both {' and '.join(JUDGES)}'s needs: a judge could pass on attempt 1 without it")
    return missed


def second_attempt_check(text: str, makefile: str, watchdog: str, read=read_file) -> list[str]:
    """What P-5's signatures read is where they read it: the cluster jobs'
    make and its two proofs, in that order; the ready line the Makefile
    prints before the target that installs and tests, and that the proof
    looks for; every file those proofs run, among SIGNATURE_FILES; and the
    rights to read attempt 1 on the proof's writer alone."""
    missed = []
    jobs = jobs_of(text)
    for job in S1_JOBS:
        steps = steps_in(jobs.get(job, ""))
        names = [name for name, _ in steps]
        if not all(name in names for name in (CLUSTER_MAKE, READY_PROOF, ANSWERS_PROOF)) or not (
                names.index(CLUSTER_MAKE) < names.index(READY_PROOF) < names.index(ANSWERS_PROOF)):
            missed.append(f"ci.yaml's {job} does not run \"{CLUSTER_MAKE}\", then \"{READY_PROOF}\", then "
                          f"\"{ANSWERS_PROOF}\", which S-1 reads")
            continue
        for name in (READY_PROOF, ANSWERS_PROOF):
            run = dict(steps)[name]
            for path in re.findall(r"\b(?:tools|e2e)/[\w./-]+", run):
                if path not in SIGNATURE_FILES:
                    missed.append(f"ci.yaml's {job} step \"{name}\" runs {path}, which SIGNATURE_FILES does not hold")
        ready = run_of(dict(steps)[READY_PROOF])
        bound = re.search(r"\btimeout ([0-9]+) tools/ci-watchdog\.sh proof ready ", ready)
        if not bound or int(bound.group(1)) >= READY_PROOF_SECONDS:
            missed.append(f"ci.yaml's {job} step \"{READY_PROOF}\" does not run the watchdog's `proof ready` within "
                          f"{READY_PROOF_SECONDS} s, which S-1 reads")
        if not ready.endswith(READY_RED_ONLY):
            missed.append(f"ci.yaml's {job} step \"{READY_PROOF}\" is red on an exit other than the proof's 1 "
                          f"(end it with {READY_RED_ONLY}): a timeout would read as never made ready")
        for path in unlisted(before_make_scripts(steps, read)):
            missed.append(f"ci.yaml's {job} runs {path} before \"{CLUSTER_MAKE}\", on the runner S-1 reads, and "
                          "SIGNATURE_FILES does not hold it")
    for path in unlisted(bring_up_scripts(makefile, read)):
        missed.append(f"the Makefile's e2e-cluster-k3d runs {path} before it says the cluster is ready, and "
                      "SIGNATURE_FILES does not hold it")
    printed = makefile.find(f'echo "{READY_LINE}')
    installed = makefile.find("$(MAKE) --no-print-directory $(E2E_CLUSTER_TARGET)")
    if printed < 0 or installed < 0 or printed > installed:
        missed.append(f"the Makefile's e2e-cluster-k3d does not say \"{READY_LINE}\" before it installs and tests")
    answers = re.search(r"(?ms)^      answers\)\n(.*?)^        ;;", watchdog)
    if not answers or 'echo "stalled=$stalled" >>"$GITHUB_OUTPUT"' not in answers.group(1):
        missed.append("tools/ci-watchdog.sh's `proof answers` does not write stalled= to the step's outputs, which "
                      "every skip on a stalled runner and its end step read")
    if f"'^{READY_LINE}'" not in watchdog:
        missed.append(f"tools/ci-watchdog.sh's `proof ready` does not look for \"{READY_LINE}\" at a line's start")
    for job, block in jobs.items():
        for right in READ_RIGHTS:
            held = f"\n      {right}\n" in block
            if held != (job == PROOF_WRITER):
                missed.append(f"ci.yaml's {job} {'holds' if held else 'lacks'} {right}: the proof's writer, "
                              f"{PROOF_WRITER}, alone reads attempt 1")
    if "GH_TOKEN: ${{ github.token }}" not in jobs.get(PROOF_WRITER, ""):
        missed.append(f"ci.yaml's {PROOF_WRITER} does not give the proof step the run's token to read attempt 1")
    return missed + judged_uploads_check(text)
