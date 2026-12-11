#!/usr/bin/env python3
"""What a change rebuilds, and what it costs (make report-build; S8).

    report_build.py build   --label L [--touch CRATE] [--runs N]
    report_build.py gate    --label L --touch CRATE [--runs N] [--base REV] [--tree DIR]
    report_build.py store   --label L [--runs N] [--whole]
    report_build.py protos  --label L [--since WHEN]
    report_build.py summary [--label L]
    report_build.py compare (--label L | --figures FILE) --baseline FILE [--add-missing]
    report_build.py nightly --label L --figures FILE [--limit-minutes M] [--touch "CRATE ..."] [--runs N]
    report_build.py record  --figures FILE --baseline FILE --ledger FILE --results WHERE
    report_build.py --self-test

build   The gate's debug build of the workspace (Dockerfile.rust's
        report-build: the gate's profile, flags and cargo caches), once per
        run, after a change of one line to CRATE's src/lib.rs, a comment with
        a new value each run, so each run is a real change. Without --touch,
        a run changes nothing (a warm-up, or a cold build after a prune).
        Records, per run: the binaries linked again and the crates rebuilt
        (cargo's JSON, `fresh: false`), cargo's own time, the time in which
        some link ran (ld.lld timed by a wrapper) and the rest, which is
        compiling, cargo's unit timings, and the peak disk; and the sizes:
        each binary's text, each workspace library's rlib, and each
        member's shipped source lines (crate size).
gate    The fast gate (make pre-push) for a branch whose one change is that
        line, against --base: its time and its stages' figures.
store   make test-store once (--whole), and then each store's Postgres suite
        on its own, each timed, against compose's test Postgres, a fresh one
        for each suite.
protos  For each proto file, what a change to it alone would rebuild if the
        domain crate were split by proto file: the proto files importing it,
        each with its import chain, the crates whose code names one of their
        types, and those crates' dependents, weighted by the label's
        `build --touch domain` runs' unit times. Comments and string literals
        are stripped, in the protos and in the Rust, before anything is
        matched. Written to protos.json beside the runs.
summary The medians, as a Markdown table.
compare The label's figures (each touch's rebuild seconds and binaries
        linked again, the peak disk, each binary's text bytes, each
        library's rlib bytes and each member's source lines; medians over
        its runs), or those a nightly's figures file holds, against the
        baselines FILE holds: a figure past its baseline is a warning, and
        the exit is non-zero for one only once FILE marks the baselines
        stable (`"stable": true`). --add-missing writes a figure FILE has no
        baseline for into it, never changing one it has.
nightly The scheduled run on GitHub's runner
        (.github/workflows/report-build-nightly.yaml): the warm-up and each
        touched crate's runs, as `make report-build`, its table (table.md)
        under the label, and its figures, the medians, written to --figures
        alone, which the workflow seals before anything leaves the runner.
        No baseline and no ledger: those are where the sealed file is
        opened. It prints no figure, on stdout or stderr: that it wrote
        them, and the commit, or by name the step it could not measure. It
        starts only with 20 GB free, and stops and fails at --limit-minutes:
        no run begins that the longest so far would carry past it, and a
        build still going there is stopped.
record  Where the sealed file is opened: a nightly's figures, decrypted,
        compared with the baselines as compare does, and appended to the
        ledger with the figures past their baseline and WHERE they came
        from (a run, an artifact); a night already in the ledger is refused.

Every figure stays private (the claims ledger), never in CI's output: the
runs, the tables and protos.json are written under .gate/report-build/, a
nightly's figures only to a file outside this checkout, and a baselines file
or a ledger inside this checkout is refused.
Run it with nothing else building on the machine: a timing beside another
build is that build's too.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / ".gate" / "report-build"
EXPORT = "report-build-export"
PROBE = "report-build-probe"
PROBE_IMAGE = "python:3.12-alpine"
COMPOSE_TEST = ["docker", "compose", "-f", "docker-compose.yaml", "-f", "e2e/postgres-for-tests.yaml"]
STORE_SUITES = [
    ("instrument", ["-p", "meridian-instrument", "--test", "postgres"]),
    ("street", ["-p", "meridian-street", "--test", "postgres"]),
    ("bor", ["-p", "meridian-bor", "--test", "postgres"]),
    ("lake", ["-p", "meridian-lake", "--test", "postgres"]),
    ("config", ["-p", "meridian-config", "--test", "postgres"]),
    ("dashboard", ["-p", "meridian-dashboard-bin", "--test", "postgres"]),
    ("member", ["-p", "meridian-member", "--test", "postgres", "-p", "meridian-conductor-bin", "--test", "postgres",
                "--", "grants::", "waiting::", "preflight::", "probe::", "serving::", "scratch::",
                "database_rights::"]),
]
# The nightly's start: free disk, as a gate's (20 GB to start).
NIGHTLY_FREE_GB = 20
NIGHTLY_TOUCH = "bus domain bor lake street instrument config member sidecar dashboard-base dashboard-pages"
PROTOS = Path("proto/meridian/v1")
DOMAIN = "meridian-domain"
GENERATED_DOMAIN = "v1.rs"


def sh(*cmd: str, **kw) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), capture_output=True, text=True, **kw)


class Disk:
    """Free space on Docker's filesystem, sampled every few seconds."""

    def __init__(self) -> None:
        sh("docker", "rm", "-f", PROBE)
        sh("docker", "run", "-d", "--rm", "--name", PROBE, "--network", "none", PROBE_IMAGE, "sleep", "86400")
        self.start = self.free()
        self.low = self.start
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._watch, daemon=True)
        self._t.start()

    def free(self) -> int:
        out = sh("docker", "exec", PROBE, "df", "-Pk", "/").stdout.splitlines()
        return int(out[-1].split()[3]) if len(out) > 1 else -1

    def _watch(self) -> None:
        while not self._stop.wait(3):
            kb = self.free()
            if kb > 0:
                self.low = min(self.low, kb)

    def close(self) -> dict:
        self._stop.set()
        self._t.join()
        end = self.free()
        sh("docker", "rm", "-f", PROBE)
        gb = 1024 * 1024
        return {"free_start_gb": round(self.start / gb, 2), "free_low_gb": round(self.low / gb, 2),
                "free_end_gb": round(end / gb, 2), "peak_gb": round((self.start - self.low) / gb, 2)}


def touch(crate: str, nonce: str, root: Path = ROOT) -> tuple[Path, str]:
    path = root / "crates" / crate / "src" / "lib.rs"
    before = path.read_text()
    path.write_text(before + f"// report-build {nonce}\n")
    return path, before


def union(intervals: list[tuple[float, float]]) -> float:
    """The length of the time the intervals cover, overlaps counted once."""
    total, end = 0.0, None
    for a, b in sorted(intervals):
        if end is None or a > end:
            total += b - a
            end = b
        elif b > end:
            total += b - end
            end = b
    return total


def parse_build(d: Path) -> dict:
    began, ended = float((d / "began").read_text()), float((d / "ended").read_text())
    rebuilt, relinked = [], []
    for line in (d / "build.json").read_text().splitlines():
        try:
            m = json.loads(line)
        except ValueError:
            continue
        if m.get("reason") != "compiler-artifact" or m.get("fresh"):
            continue
        t = m["target"]
        if "bin" in t["kind"]:
            relinked.append(t["name"])
        elif "path+file:///w/" in m["package_id"] and "custom-build" not in t["kind"]:
            rebuilt.append(t["name"])
    links = []
    for line in (d / "links.log").read_text().splitlines():
        a, b, status, out = (line.split(" ", 3) + [""])[:4]
        name = re.sub(r"-[0-9a-f]{16}$", "", Path(out).name)
        links.append({"out": name, "start": float(a) - began, "seconds": float(b) - float(a), "status": int(status)})
    units = []
    html = (d / "timing.html").read_text()
    m = re.search(r"const UNIT_DATA = (\[.*?\]);", html, re.S)
    for u in json.loads(m.group(1)) if m else []:
        units.append({"name": u["name"], "target": u["target"].strip(), "mode": u["mode"],
                      "start": u["start"], "seconds": u["duration"], "rmeta": u.get("rmeta_time")})
    link_wall = union([(x["start"], x["start"] + x["seconds"]) for x in links])
    wall = ended - began
    text, rlib = {}, {}
    for line in (d / "sizes").read_text().splitlines() if (d / "sizes").exists() else []:
        kind, n, path = (line.split(" ", 2) + ["", ""])[:3]
        if kind == "text" and n.isdigit():
            text[Path(path).name] = int(n)
        elif kind == "rlib" and n.isdigit():
            rlib[re.sub(r"^lib|\.rlib$", "", Path(path).name)] = int(n)
    return {"status": int((d / "status").read_text()), "cargo_seconds": round(wall, 1),
            "link_wall_seconds": round(link_wall, 1), "compile_wall_seconds": round(wall - link_wall, 1),
            "link_sum_seconds": round(sum(x["seconds"] for x in links), 1),
            "rebuilt": sorted(set(rebuilt)), "relinked": sorted(relinked), "links": links, "units": units,
            "nproc": (d / "nproc").read_text().strip(), "text_bytes": text, "rlib_bytes": rlib}


def crate_lines(root: Path = ROOT) -> dict[str, int]:
    """Each workspace member's shipped source lines, by package name: its
    src/ without its tests (crate size, beside its rlib)."""
    top = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    out = {}
    for member in top["workspace"]["members"]:
        d = root / member
        name = tomllib.loads((d / "Cargo.toml").read_text(encoding="utf-8"))["package"]["name"]
        out[name] = sum(p.read_text(errors="ignore").count("\n") for p in sources(d))
    return out


class OutOfTime(Exception):
    """A nightly's limit reached, or about to be: it stops and fails by name
    rather than run on past it."""


# The nightly's limit, as a time.time(), and its longest build so far; None
# outside the nightly.
DEADLINE: float | None = None
LONGEST = [0.0]


def docker_build(*cmd: str) -> subprocess.CompletedProcess:
    """A docker build, stopped where the nightly's limit comes first; and
    none begun that the longest build so far would carry past it."""
    if DEADLINE is None:
        return sh(*cmd, cwd=ROOT)
    left = DEADLINE - time.time()
    if left < LONGEST[0]:
        raise OutOfTime(f"{round(left)}s left, and the longest build so far took {round(LONGEST[0])}s")
    t0 = time.time()
    try:
        done = sh(*cmd, cwd=ROOT, timeout=max(1.0, left))
    except subprocess.TimeoutExpired:
        raise OutOfTime("a build was still going at the limit, and was stopped") from None
    LONGEST[0] = max(LONGEST[0], time.time() - t0)
    return done


def settle() -> None:
    """One build of the tree as it is, not recorded: a run restores the line it
    changed, and the restored source is new to the cache again (fresh-sources
    keeps one record per path), so the next run would build it too."""
    with tempfile.TemporaryDirectory(prefix="report-build-settle-") as dest:
        docker_build("docker", "build", "-f", "Dockerfile.rust", "--target", EXPORT,
                     "--build-arg", f"REPORT_BUILD_NONCE=settle-{time.time_ns()}", "--output",
                     f"type=local,dest={dest}", ".")
    sh("docker", "builder", "prune", "-f", "--filter", "type!=exec.cachemount")


def build(args: argparse.Namespace) -> int:
    if args.touch:
        settle()
    for i in range(1, args.runs + 1):
        nonce = f"{args.label}-{args.touch or 'none'}-{i}-{time.time_ns()}"
        d = OUT / args.label / f"{args.touch or 'none'}-{i}"
        d.mkdir(parents=True, exist_ok=True)
        path, before = touch(args.touch, nonce) if args.touch else (None, None)
        disk = Disk()
        t0 = time.time()
        try:
            done = docker_build("docker", "build", "-f", "Dockerfile.rust", "--target", EXPORT,
                                "--build-arg", f"REPORT_BUILD_NONCE={nonce}", "--progress=plain",
                                "--output", f"type=local,dest={d}", ".")
        finally:
            if path:
                path.write_text(before)
            figures = disk.close()
        docker_seconds = time.time() - t0
        (d / "docker.log").write_text(done.stdout + done.stderr)
        if done.returncode != 0:
            print(f"report-build: run {i} FAILED; see {d}/docker.log", file=sys.stderr)
            return 1
        r = parse_build(d)
        r.update(figures, docker_seconds=round(docker_seconds, 1), touch=args.touch, run=i, label=args.label,
                 source_lines=crate_lines())
        (d / "summary.json").write_text(json.dumps(r, indent=1))
        print(f"{args.label} {args.touch or 'none'} run {i}: cargo {r['cargo_seconds']}s "
              f"(compile {r['compile_wall_seconds']}s, link {r['link_wall_seconds']}s; "
              f"links summed {r['link_sum_seconds']}s), docker {r['docker_seconds']}s, "
              f"{len(r['relinked'])} binaries linked, rebuilt {','.join(r['rebuilt'])}, peak {r['peak_gb']} GB, "
              f"free {r['free_low_gb']}-{r['free_end_gb']} GB, {len(r['text_bytes'])} binaries' and "
              f"{len(r['rlib_bytes'])} libraries' sizes, status {r['status']}")
        # The run's own layers go (its sources and report); the cargo caches stay.
        sh("docker", "builder", "prune", "-f", "--filter", "type!=exec.cachemount")
        if r["status"] != 0:
            return 1
    if args.touch:
        settle()
    return 0


def gate(args: argparse.Namespace) -> int:
    # In a worktree of its own at the base, so the branch's one commit is the
    # one line, and this checkout's own changes are neither committed nor lost.
    base = sh("git", "-C", str(ROOT), "rev-parse", args.base).stdout.strip()
    tree = Path(args.tree).resolve()
    if not tree.exists():
        sh("git", "-C", str(ROOT), "worktree", "add", "--detach", str(tree), base, check=True)
    for i in range(1, args.runs + 1):
        d = OUT / args.label / f"gate-{args.touch}-{i}"
        d.mkdir(parents=True, exist_ok=True)
        sh("git", "-C", str(tree), "reset", "-q", "--hard", base, check=True)
        touch(args.touch, f"{args.label}-gate-{i}-{time.time_ns()}", tree)
        sh("git", "-C", str(tree), "commit", "-qam", f"report-build: one line in {args.touch} (run {i})", check=True)
        disk = Disk()
        t0 = time.time()
        done = sh("make", "pre-push", f"PRE_PUSH_BASE={base}", cwd=tree)
        seconds = time.time() - t0
        figures = disk.close()
        log = done.stdout + done.stderr
        (d / "gate.log").write_text(log)
        rust_log = tree / ".pre-push-rust.log"
        if rust_log.exists():
            (d / "rust.log").write_text(rust_log.read_text())
        green = re.search(r"pre-push: GREEN in (\S+)", log)
        r = {"touch": args.touch, "run": i, "status": done.returncode, "seconds": round(seconds, 1), **figures,
             "green": green.group(1) if green else None, "label": args.label,
             "gate_lines": [x for x in log.splitlines() if re.search(r"GB|took|ran|skipped|stage", x)][-40:]}
        (d / "summary.json").write_text(json.dumps(r, indent=1))
        print(f"{args.label} gate {args.touch} run {i}: {r['seconds']}s (says {r['green']}), status {r['status']}, "
              f"peak {r['peak_gb']} GB")
        sh("docker", "image", "prune", "-f")
        if done.returncode != 0:
            return 1
    sh("git", "-C", str(tree), "reset", "-q", "--hard", base)
    return 0


def compose_in_flight() -> str:
    """What of the test compose project is running besides its database: the
    project is named for the checkout's directory, so another checkout's run
    can share it, and its database is not to be taken down under that run."""
    config = sh(*COMPOSE_TEST, "config", "--format", "json", cwd=ROOT)
    project = json.loads(config.stdout)["name"]
    listed = sh("docker", "ps", "--filter", f"label=com.docker.compose.project={project}", "--format",
                '{{.Label "com.docker.compose.service"}}'
                '{{if eq (.Label "com.docker.compose.oneoff") "True"}} (a run){{end}}').stdout
    return ", ".join(sorted({x for x in listed.split("\n") if x and x != "postgres"}))


def store(args: argparse.Namespace) -> int:
    d = OUT / args.label
    d.mkdir(parents=True, exist_ok=True)
    results = []
    if args.whole:
        t0 = time.time()
        done = sh("make", "test-store", cwd=ROOT)
        results.append({"suite": "make test-store", "run": 1, "status": done.returncode,
                        "seconds": round(time.time() - t0, 1)})
        (d / "test-store.log").write_text(done.stdout + done.stderr)
        print(results[-1])
    for i in range(1, args.runs + 1):
        for name, sel in STORE_SUITES:
            # A fresh test database for each suite, as CI's run has: the
            # suites leave rows in the shared database's own tables, and a
            # suite run after them is slower for it.
            busy = compose_in_flight()
            if busy:
                print(f"report-build store: the test compose project has a run in flight ({busy}); "
                      "run it when that has ended", file=sys.stderr)
                return 1
            sh(*COMPOSE_TEST, "down", cwd=ROOT)
            sh(*COMPOSE_TEST, "up", "-d", "--wait", "postgres", cwd=ROOT)
            t0 = time.time()
            done = sh(*COMPOSE_TEST, "run", "--rm", "-T", "tests", "run-tests", *sel, cwd=ROOT)
            r = {"suite": name, "run": i, "status": done.returncode, "seconds": round(time.time() - t0, 1)}
            (d / f"suite-{name}-{i}.log").write_text(done.stdout + done.stderr)
            results.append(r)
            print(r)
    (d / "store.json").write_text(json.dumps(results, indent=1))
    return 0


# ── protos: what a proto file's change would rebuild, by proto file ──────────

def strip_proto(text: str) -> str:
    """The proto with its comments gone and each string literal emptied."""
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            out.append(" ")
            i = n if j < 0 else j + 2
        elif c in "\"'":
            j = i + 1
            while j < n and text[j] != c:
                j += 2 if text[j] == "\\" else 1
            out.append(c + c)
            i = j + 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def proto_imports(text: str) -> list[str]:
    """The proto files of this package a proto imports, read with its
    comments stripped (an import is a string, so before strings are)."""
    without_comments = re.sub(r"/\*.*?\*/", " ", text, flags=re.S)
    without_comments = re.sub(r"//[^\n]*", "", without_comments)
    return re.findall(r'^\s*import\s+(?:public\s+|weak\s+)?"meridian/v1/(\w+)\.proto"\s*;', without_comments, re.M)


def strip_rust(text: str) -> str:
    """The Rust with its comments gone and each string, byte string, raw
    string and char literal emptied; lifetimes are kept."""
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
        elif text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < n and depth:
                if text.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif text.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            out.append(" ")
        elif (m := re.compile(r'b?r(#*)"').match(text, i)) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            close = '"' + m.group(1)
            j = text.find(close, m.end())
            out.append('""')
            i = n if j < 0 else j + len(close)
        elif c == '"' or (c == "b" and text.startswith('b"', i) and not (i and (text[i - 1].isalnum() or text[i - 1] == "_"))):
            j = i + (2 if c == "b" else 1)
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append('""')
            i = j + 1
        elif c == "'":
            # A char literal ('x', '\n', '\u{..}', '"'), or a lifetime ('a), kept.
            m = re.compile(r"'(?:\\(?:u\{[0-9a-fA-F]+\}|x[0-9a-fA-F]{2}|.)|[^\\'\n])'").match(text, i)
            if m:
                out.append("' '")
                i = m.end()
            else:
                out.append(c)
                i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def proto_types(stripped: str) -> tuple[set[str], set[str]]:
    """A stripped proto's top-level messages and enums, and the Rust module
    names prost gives the top-level messages (for their nested types and
    oneofs)."""
    depth, tops = 0, []
    for tok in re.finditer(r"\b(message|enum|service)\s+(\w+)|[{}]", stripped):
        if tok.group(0) == "{":
            depth += 1
        elif tok.group(0) == "}":
            depth -= 1
        elif depth == 0 and tok.group(1) != "service":
            tops.append(tok.group(2))
    return set(tops), {snake(n) for n in tops}


def import_chains(imports: dict[str, list[str]], start: str) -> dict[str, list[str]]:
    """Each proto file a change to `start` reaches, with the chain of imports
    by which it does: [g, ..., start], each importing the next."""
    chains, todo = {start: [start]}, [start]
    while todo:
        x = todo.pop(0)
        for g in sorted(imports):
            if x in imports[g] and g not in chains:
                chains[g] = [g] + chains[x]
                todo.append(g)
    return chains


def crates(root: Path) -> dict[str, dict]:
    """Each member's package name -> its directory and its normal edges to
    other members (dev edges build no binary)."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import check_layers
    graph = check_layers.workspace(root)
    top = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    out = {}
    for member in top["workspace"]["members"]:
        name = tomllib.loads((root / member / "Cargo.toml").read_text(encoding="utf-8"))["package"]["name"]
        out[name] = {"dir": root / member, "deps": set(graph[name]["deps"])}
    return out


def sources(d: Path, skip: tuple[str, ...] = ()) -> list[Path]:
    """A crate's non-test sources."""
    return [p for p in sorted((d / "src").rglob("*.rs"))
            if "tests" not in p.relative_to(d).parts and p.name != "tests.rs" and p.name not in skip]


def files_used(paths: list[Path], name_file: dict[str, str], mod_file: dict[str, str]) -> set[str]:
    """The proto files whose types the code names, comments and strings
    stripped first."""
    used = set()
    for p in paths:
        s = strip_rust(p.read_text(errors="ignore"))
        if "v1" not in s:
            continue
        for tok in set(re.findall(r"\b[A-Z][A-Za-z0-9]+\b", s)):
            if tok in name_file:
                used.add(name_file[tok])
        for m in set(re.findall(r"\bv1::([a-z][a-z0-9_]*)::", s)):
            if m in mod_file:
                used.add(mod_file[m])
    return used


def dependents_of(graph: dict[str, dict], start: set[str]) -> set[str]:
    out, todo = set(start), list(start)
    while todo:
        x = todo.pop()
        for c, info in graph.items():
            if x in info["deps"] and c not in out:
                out.add(c)
                todo.append(c)
    return out


def proto_table(root: Path, weight: dict[str, float], changes: dict[str, int]) -> dict:
    files = sorted(p.stem for p in (root / PROTOS).glob("*.proto"))
    texts = {f: (root / PROTOS / f"{f}.proto").read_text(encoding="utf-8") for f in files}
    imports = {f: [m for m in proto_imports(texts[f]) if m in files] for f in files}
    stripped = {f: strip_proto(texts[f]) for f in files}
    lines = {f: len(stripped[f].splitlines()) for f in files}
    name_file, mod_file = {}, {}
    for f in files:
        names, modules = proto_types(stripped[f])
        name_file.update({n: f for n in names})
        mod_file.update({m: f for m in modules})
    graph = crates(root)
    use = {}
    for c, info in graph.items():
        if c == DOMAIN:
            use["domain-hand-written"] = files_used(sources(info["dir"], (GENERATED_DOMAIN,)), name_file, mod_file)
        else:
            use[c] = files_used(sources(info["dir"]), name_file, mod_file)
    # The domain crate's weight split between its generated bindings and the
    # rest, by lines: a split by proto file rebuilds only the touched files'
    # share of the generated part.
    domain_dir = graph[DOMAIN]["dir"] if DOMAIN in graph else root / "crates" / "domain"
    domain_lines = {p.name: len(p.read_text(errors="ignore").splitlines()) for p in sources(domain_dir)}
    generated_share = domain_lines.get(GENERATED_DOMAIN, 0) / max(1, sum(domain_lines.values()))
    dom = weight.get(DOMAIN, 0.0)
    total = sum(weight.values()) or 1.0
    all_lines = sum(lines.values()) or 1
    domain_users = {c for c in graph if DOMAIN in graph[c]["deps"]}
    rows = []
    for f in sorted(files, key=lambda x: (-changes.get(x, 0), x)):
        chains = import_chains(imports, f)
        reached = set(chains)
        direct = {c for c, u in use.items() if c != "domain-hand-written" and u & reached}
        hand_written = bool(use.get("domain-hand-written", set()) & reached)

        def share(cs: set[str], hw: bool) -> float:
            s = sum(weight.get(c, 0.0) for c in cs) + dom * generated_share * sum(lines[g] for g in reached) / all_lines
            return round(100 * (s + (dom * (1 - generated_share) if hw else 0.0)) / total, 1)

        one = dependents_of(graph, direct | (domain_users if hand_written else set()))
        split = dependents_of(graph, direct)
        rows.append({"file": f, "changes": changes.get(f, 0), "chains": {g: chains[g] for g in sorted(chains)},
                     "hand_written_hit": hand_written, "direct": sorted(direct),
                     "share_one_crate": share(one, hand_written), "share_split": share(split, False),
                     "spared_one_crate": sorted(c for c in graph if c not in one and c != DOMAIN),
                     "spared_split": sorted(c for c in graph if c not in split and c != DOMAIN)})
    return {"rows": rows, "use": {k: sorted(v) for k, v in use.items()}, "imports": imports,
            "generated_share": round(generated_share, 3)}


def protos(args: argparse.Namespace) -> int:
    d = OUT / args.label
    runs = [json.loads(p.read_text()) for p in sorted(d.glob("domain-*/summary.json"))]
    if not runs:
        print(f"report-build protos: no `build --label {args.label} --touch domain` runs under {d}", file=sys.stderr)
        return 1
    per_run: dict[str, list[float]] = {}
    for r in runs:
        per: dict[str, float] = {}
        for u in r["units"]:
            per[u["name"]] = per.get(u["name"], 0.0) + u["seconds"]
        for k, v in per.items():
            per_run.setdefault(k, []).append(v)
    weight = {k: statistics.median(v) for k, v in per_run.items()}
    log = sh("git", "-C", str(ROOT), "log", f"--since={args.since}", "--format=", "--name-only", "--",
             str(PROTOS)).stdout.split()
    changes = {Path(x).stem: log.count(x) for x in set(log)}
    table = proto_table(ROOT, weight, changes)
    (d / "protos.json").write_text(json.dumps(table, indent=1))
    print(f"| file | changes since {args.since} | proto files rebuilt | domain's hand-written part rebuilt "
          "| % rebuilt (hand-written part one crate) | crates spared | % rebuilt (hand-written part split) "
          "| crates spared |")
    print("|---|---|---|---|---|---|---|---|")
    short = lambda xs: ", ".join(x.replace("meridian-", "") for x in xs) or "none"
    for r in table["rows"]:
        print(f"| {r['file']} | {r['changes']} | {len(r['chains'])} | {'yes' if r['hand_written_hit'] else 'no'} "
              f"| {r['share_one_crate']} | {short(r['spared_one_crate'])} | {r['share_split']} "
              f"| {short(r['spared_split'])} |")
    print()
    print("Import chains (each file imports the next):")
    for r in table["rows"]:
        others = [" -> ".join(c) for g, c in r["chains"].items() if g != r["file"]]
        print(f"  {r['file']}: " + ("; ".join(others) if others else "imported by no other file"))
    print(f"\nwritten: {d / 'protos.json'}")
    return 0


def summary(args: argparse.Namespace) -> int:
    rows: dict[tuple[str, str], list[dict]] = {}
    for f in sorted(OUT.glob(f"{args.label or '*'}/*/summary.json")):
        r = json.loads(f.read_text())
        kind = "gate" if "gate_lines" in r else "build"
        rows.setdefault((r.get("label", f.parent.parent.name) + ":" + kind, r["touch"] or "none"), []).append(r)
    print("| run | touch | n | cargo s | compile s | link s | links summed s | binaries linked | peak GB |")
    print("|---|---|---|---|---|---|---|---|---|")
    for (label, t), rs in sorted(rows.items()):
        med = lambda k: statistics.median(x[k] for x in rs) if all(k in x for x in rs) else "-"
        n_bins = len(rs[0].get("relinked", [])) if "relinked" in rs[0] else "-"
        print(f"| {label} | {t} | {len(rs)} | {med('cargo_seconds') if 'cargo_seconds' in rs[0] else med('seconds')} "
              f"| {med('compile_wall_seconds')} | {med('link_wall_seconds')} | {med('link_sum_seconds')} "
              f"| {n_bins} | {max(x['peak_gb'] for x in rs)} |")
    return 0


# ── compare: the figures against their baselines; the nightly ────────────────

def figures_of(runs: list[dict]) -> dict[str, float]:
    """A label's figures, each a median over its build runs (a binary's or a
    library's size, and the lines, over every run that has it): each touch's
    rebuild seconds and binaries linked again, the peak disk (the highest),
    and the sizes."""
    out: dict[str, float] = {}
    builds = [r for r in runs if "cargo_seconds" in r]
    by_touch: dict[str, list[dict]] = {}
    for r in builds:
        if r.get("touch"):
            by_touch.setdefault(r["touch"], []).append(r)
    for touch, rs in by_touch.items():
        out[f"rebuild_seconds/{touch}"] = statistics.median(x["cargo_seconds"] for x in rs)
        out[f"relinked_binaries/{touch}"] = max(len(x.get("relinked", [])) for x in rs)
    if builds:
        out["peak_disk_gb"] = max(x.get("peak_gb", 0.0) for x in builds)
    for key in ("text_bytes", "rlib_bytes", "source_lines"):
        held: dict[str, list[float]] = {}
        for r in builds:
            for name, n in r.get(key, {}).items():
                held.setdefault(name, []).append(n)
        out.update({f"{key}/{name}": statistics.median(ns) for name, ns in held.items()})
    return out


def label_figures(label: str) -> dict[str, float]:
    return figures_of([json.loads(p.read_text()) for p in sorted((OUT / label).glob("*/summary.json"))])


def compare(now: dict[str, float], baseline: dict) -> tuple[list[str], int]:
    """Each figure past its baseline, said as a warning; the exit non-zero
    for one only where the baselines are marked stable; and the figures
    with no baseline, counted."""
    held = baseline.get("figures", {})
    past = [f"warning: report-build compare: {name} is {value}, past its baseline {held[name]}"
            for name, value in sorted(now.items()) if name in held and value > held[name]]
    new = sorted(name for name in now if name not in held)
    said = past + ([f"report-build compare: {len(new)} figures have no baseline yet"] if new else [])
    if not past:
        said.append(f"report-build compare: {len(now) - len(new)} figures within their baselines")
    return said, 1 if past and baseline.get("stable") is True else 0


def outside_checkout(path: str, what: str) -> Path:
    p = Path(path).resolve()
    if p.is_relative_to(ROOT):
        raise SystemExit(f"report-build: the {what} {p} is inside this checkout; its figures stay private")
    return p


def read_baseline(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {"stable": False, "figures": {}}


def write_json(path: Path, data: dict) -> None:
    """Written whole beside, then moved over: a reader never sees half."""
    part = path.with_name(path.name + ".part")
    part.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    os.replace(part, path)


def night_figures(path: Path) -> dict:
    """A nightly's figures file: the night, its figures under `figures`."""
    night = json.loads(path.read_text())
    if not isinstance(night.get("figures"), dict):
        raise SystemExit(f"report-build: {path} holds no nightly's figures")
    return night


def compare_cmd(args: argparse.Namespace) -> int:
    path = outside_checkout(args.baseline, "baselines file")
    if args.figures:
        now = night_figures(Path(args.figures))["figures"]
    else:
        now = label_figures(args.label)
    baseline = read_baseline(path)
    if not now:
        print(f"report-build compare: no figures in {args.figures or OUT / args.label}", file=sys.stderr)
        return 1
    said, code = compare(now, baseline)
    print("\n".join(said))
    if args.add_missing:
        added = {k: v for k, v in now.items() if k not in baseline.get("figures", {})}
        if added:
            baseline.setdefault("figures", {}).update(added)
            baseline.setdefault("stable", False)
            write_json(path, baseline)
            print(f"report-build compare: {len(added)} baselines added to {path}")
    return code


def commit_of() -> str:
    return sh("git", "-C", str(ROOT), "rev-parse", "HEAD").stdout.strip()


# The conditions a nightly ran under, from GitHub's runner's environment.
RUNNER_ENV = ("RUNNER_ENVIRONMENT", "RUNNER_OS", "RUNNER_ARCH", "ImageOS", "ImageVersion")


def nightly(args: argparse.Namespace) -> int:
    """The runner's nightly: what it builds and every line those builds say
    are kept from stdout and stderr, so its log holds no figure; it says
    only that it wrote the figures and the commit, or by name the step it
    could not measure. The figures are read under the same by-name failure
    as the builds: an exception there can carry a value too."""
    global DEADLINE
    began = time.time()
    path = outside_checkout(args.figures, "figures file")
    commit = commit_of()
    touches = args.touch.split()
    step = "the free disk's reading"
    said = io.StringIO()
    code = 1
    try:
        with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            if Disk().close()["free_start_gb"] < NIGHTLY_FREE_GB:
                step = "the free disk's reading: under what a nightly starts with, or not read"
            else:
                DEADLINE = began + 60 * args.limit_minutes
                step = "the warm-up build"
                code = build(argparse.Namespace(label=args.label, touch=None, runs=1))
                for crate in touches:
                    if code:
                        break
                    step = f"the builds with a line changed in {crate}"
                    code = build(argparse.Namespace(label=args.label, touch=crate, runs=args.runs))
                if not code:
                    step = "the figures' reading"
                    d = OUT / args.label
                    with contextlib.redirect_stdout(io.StringIO()) as table:
                        summary(argparse.Namespace(label=args.label))
                    (d / "table.md").write_text(table.getvalue())
                    runs = [json.loads(p.read_text()) for p in sorted(d.glob("*/summary.json"))]
                    now = figures_of(runs)
                    if not now:
                        step = "the figures' reading: its runs gave none"
                        code = 1
                    else:
                        write_json(path, {
                            "class": "report-build-nightly", "label": args.label,
                            "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(began)), "core": commit,
                            "seconds": round(time.time() - began), "runs": args.runs, "touch": touches,
                            "conditions": {"nproc": runs[0].get("nproc"),
                                           **{k: os.environ[k] for k in RUNNER_ENV if k in os.environ}},
                            "figures": now})
    except OutOfTime:
        step = f"{step}, stopped at the limit (--limit-minutes)"
        code = 1
    except Exception as e:  # by name only: a traceback can carry a figure
        step = f"{step}, which raised {type(e).__name__}"
        code = 1
    finally:
        DEADLINE = None
    if code:
        print(f"report-build nightly: FAILED at {step}; nothing recorded (core {commit})", file=sys.stderr)
        return 1
    print(f"report-build nightly: figures written, to be sealed (core {commit})")
    return 0


def record(args: argparse.Namespace) -> int:
    """A nightly's figures, opened where its sealed file is: compared with
    the baselines, and appended to the ledger, as one entry per night."""
    night = night_figures(Path(args.figures))
    baseline = read_baseline(outside_checkout(args.baseline, "baselines file"))
    ledger = outside_checkout(args.ledger, "ledger")
    held = json.loads(ledger.read_text())
    if any(e.get("class") == "report-build-nightly" and e.get("results") == args.results for e in held["entries"]):
        print(f"report-build record: {args.results} is in {ledger} already; nothing appended", file=sys.stderr)
        return 1
    said, code = compare(night["figures"], baseline)
    held["entries"].append({
        **{k: night.get(k) for k in ("class", "label", "at", "core", "seconds", "runs", "touch", "conditions")},
        "figures": night["figures"],
        "past_baseline": [line.split(" ")[3] for line in said if line.startswith("warning:")],
        "stable": baseline.get("stable") is True, "results": args.results})
    write_json(ledger, held)
    print("\n".join(said))
    print(f"report-build record: {night.get('label')} (core {night.get('core')}) appended to {ledger}")
    return code


# ── self-test ────────────────────────────────────────────────────────────────

def _write(root: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        p = root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")


def self_test() -> int:
    failures = []

    def expect(what: str, ok: bool) -> None:
        if not ok:
            failures.append(what)

    expect("union counts an overlap once", union([(0, 2), (1, 3), (5, 6)]) == 4)
    expect("union of nothing is nothing", union([]) == 0)

    rust = ('let a = "Book // not a comment"; // Ledger\n'
            '/* Fill /* nested Order */ Trade */ let b = r#"Quote "x" "#; let c = b"Price";\n'
            "let d = '\"'; let e: &'static str = x; Real\n")
    s = strip_rust(rust)
    expect("Rust: a type named in a comment is stripped", not re.search(r"\b(Ledger|Fill|Order|Trade)\b", s))
    expect("Rust: a type named in a string, raw string or byte string is stripped",
           not re.search(r"\b(Book|Quote|Price)\b", s))
    expect("Rust: a char literal of a double quote does not open a string", "Real" in s)
    expect("Rust: a lifetime is kept", "'static" in s)

    proto = ('syntax = "proto3";\nimport "meridian/v1/a.proto";\n// import "meridian/v1/c.proto";\n'
             '/* import "meridian/v1/d.proto"; */\nmessage Kept { string s = 1 [(x) = "message Ghost {"]; }\n'
             "// message Commented {}\nenum Kind { K = 0; }\nservice S {}\n")
    expect("proto: a commented import is not an import", proto_imports(proto) == ["a"])
    names, modules = proto_types(strip_proto(proto))
    expect("proto: types named in comments or strings are not types, a service is not one",
           names == {"Kept", "Kind"} and modules == {"kept", "kind"})

    chains = import_chains({"a": [], "b": ["a"], "c": ["b"], "d": []}, "a")
    expect("import chains follow the importers", chains == {"a": ["a"], "b": ["b", "a"], "c": ["c", "b", "a"]})

    with tempfile.TemporaryDirectory() as t:
        root = Path(t)
        _write(root, {
            "Cargo.toml": '[workspace]\nmembers = ["crates/domain", "crates/one", "crates/two", "crates/bin"]\n',
            "crates/domain/Cargo.toml": '[package]\nname = "meridian-domain"\n',
            "crates/domain/src/v1.rs": "pub struct Base;\npub struct Top;\n",
            "crates/domain/src/lib.rs": "pub mod v1;\n",
            "crates/one/Cargo.toml": '[package]\nname = "meridian-one"\n[dependencies]\n'
                                     'meridian-domain = { path = "../domain" }\n',
            "crates/one/src/lib.rs": "use meridian_domain::v1::Base; // Top\nfn f() -> Base { Base }\n",
            "crates/two/Cargo.toml": '[package]\nname = "meridian-two"\n[dependencies]\n'
                                     'meridian-domain = { path = "../domain" }\n',
            "crates/two/src/lib.rs": 'use meridian_domain::v1; const S: &str = "Base"; fn g(_: v1::Top) {}\n',
            "crates/bin/Cargo.toml": '[package]\nname = "meridian-bin"\n[dependencies]\n'
                                     'meridian-one = { path = "../one" }\n',
            "crates/bin/src/main.rs": "fn main() {}\n",
            "proto/meridian/v1/base.proto": 'syntax = "proto3";\nmessage Base {}\n',
            "proto/meridian/v1/top.proto": 'syntax = "proto3";\nimport "meridian/v1/base.proto";\nmessage Top {}\n',
        })
        with contextlib.redirect_stderr(io.StringIO()):
            table = proto_table(root, {"meridian-domain": 4.0, "meridian-one": 2.0, "meridian-two": 2.0,
                                       "meridian-bin": 2.0}, {"base": 3})
        rows = {r["file"]: r for r in table["rows"]}
        expect("protos: a crate naming a type only in a comment or a string is not its user",
               table["use"].get("meridian-one") == ["base"] and table["use"].get("meridian-two") == ["top"])
        expect("protos: a change to an imported file reaches its importer, by its chain",
               rows["base"]["chains"] == {"base": ["base"], "top": ["top", "base"]})
        expect("protos: a crate's dependents are rebuilt, the crates nothing reaches spared",
               rows["base"]["spared_split"] == [] and rows["top"]["spared_split"] == ["meridian-bin", "meridian-one"])
        expect("protos: rows are in order of changes", table["rows"][0]["file"] == "base")

        d = root / "run"
        _write(d, {
            "began": "100.0", "ended": "110.0", "status": "0", "nproc": "4",
            "build.json": "\n".join(json.dumps(m) for m in [
                {"reason": "compiler-artifact", "fresh": False, "package_id": "path+file:///w/crates/one#0.1.0",
                 "target": {"name": "meridian_one", "kind": ["lib"]}},
                {"reason": "compiler-artifact", "fresh": True, "package_id": "path+file:///w/crates/two#0.1.0",
                 "target": {"name": "meridian_two", "kind": ["lib"]}},
                {"reason": "compiler-artifact", "fresh": False, "package_id": "path+file:///w/crates/bin#0.1.0",
                 "target": {"name": "bin", "kind": ["bin"]}},
                {"reason": "build-finished"}]) + "\nnot json\n",
            "links.log": "102.0 104.0 0 /w/target/debug/deps/bin-0123456789abcdef\n103.0 105.0 0 /w/target/debug/x\n",
            "timing.html": 'const UNIT_DATA = [{"name": "meridian-one", "target": " lib", "mode": "build", '
                           '"start": 0.1, "duration": 3.0, "rmeta_time": 1.0}];\n',
            "sizes": "text 4096 /w/target/debug/bin\nrlib 2048 /w/target/debug/libmeridian_one.rlib\n"
                     "text x /w/target/debug/broken\n",
        })
        r = parse_build(d)
        expect("parse_build: the crates rebuilt and the binaries linked again, fresh ones left out",
               r["rebuilt"] == ["meridian_one"] and r["relinked"] == ["bin"])
        expect("parse_build: linking's time counts overlapping links once, the rest is compiling",
               r["link_wall_seconds"] == 3.0 and r["compile_wall_seconds"] == 7.0 and r["link_sum_seconds"] == 4.0)
        expect("parse_build: a link's output is named without its hash", r["links"][0]["out"] == "bin")
        expect("parse_build: cargo's unit timings are read", r["units"][0]["seconds"] == 3.0)
        expect("parse_build: each binary's text and each library's rlib are read, a line not a size left out",
               r["text_bytes"] == {"bin": 4096} and r["rlib_bytes"] == {"meridian_one": 2048})
        expect("crate size: each member's shipped source lines, its tests left out",
               crate_lines(root)["meridian-one"] == 2 and crate_lines(root)["meridian-bin"] == 1)

    runs = [{"touch": "bor", "cargo_seconds": s, "relinked": ["meridian-bor"], "peak_gb": p,
             "text_bytes": {"meridian-bor": 100}, "rlib_bytes": {"meridian_bor": 50},
             "source_lines": {"meridian-bor": 10}} for s, p in ((8.0, 0.1), (9.0, 0.3), (30.0, 0.2))]
    now = figures_of(runs + [{"touch": None, "cargo_seconds": 1.0, "peak_gb": 0.0}])
    expect("figures: a touch's rebuild is its runs' median, the peak disk the highest, each size read",
           now == {"rebuild_seconds/bor": 9.0, "relinked_binaries/bor": 1, "peak_disk_gb": 0.3,
                   "text_bytes/meridian-bor": 100, "rlib_bytes/meridian_bor": 50, "source_lines/meridian-bor": 10})
    # The two planted cases: a figure past its baseline warns, and fails
    # only once the baselines are stable.
    planted = {"rebuild_seconds/bor": 99.0, "text_bytes/meridian-bor": 100}
    held = {"rebuild_seconds/bor": 25.0, "text_bytes/meridian-bor": 100}
    said, code = compare(planted, {"stable": False, "figures": held})
    warned = [line for line in said if line.startswith("warning:") and "rebuild_seconds/bor" in line]
    expect("compare, planted: a figure past its baseline is said as a warning, the exit 0 while not stable",
           len(warned) == 1 and code == 0 and not any("text_bytes" in line for line in said if "warning" in line))
    expect("compare, planted: with the baselines stable, a figure past its baseline exits non-zero",
           compare(planted, {"stable": True, "figures": held})[1] != 0)
    expect("compare: figures within their baselines pass, stable or not",
           compare({"rebuild_seconds/bor": 25.0}, {"stable": True, "figures": held})[1] == 0)
    expect("compare: a figure with no baseline is counted, never failed",
           compare({"relinked_binaries/bor": 1}, {"stable": True, "figures": held}) ==
           (["report-build compare: 1 figures have no baseline yet",
             "report-build compare: 0 figures within their baselines"], 0))

    # The nightly touches what `make report-build` touches, each a crate.
    held = re.search(r"(?m)^REPORT_BUILD_TOUCH \?= (.*)$", (ROOT / "Makefile").read_text())
    expect("nightly: it touches the Makefile's REPORT_BUILD_TOUCH, each a crate of the workspace",
           held is not None and held.group(1).split() == NIGHTLY_TOUCH.split()
           and all((ROOT / "crates" / c / "src" / "lib.rs").exists() for c in NIGHTLY_TOUCH.split()))

    # The nightly's limit: no build begins that the longest so far would
    # carry past it.
    global DEADLINE
    DEADLINE, LONGEST[0] = time.time() + 5, 60.0
    try:
        docker_build("false")
        expect("nightly: a build the longest so far would carry past the limit is not begun", False)
    except OutOfTime:
        pass
    finally:
        DEADLINE, LONGEST[0] = None, 0.0

    runner_mode(expect)

    if failures:
        print("report-build self-test FAILED:\n  " + "\n  ".join(failures), file=sys.stderr)
        return 1
    print("report-build self-test OK: comments and string literals are stripped before a proto's imports and types "
          "and the Rust's uses are matched, import chains follow the importers, a build's rebuilt crates, "
          "relinked binaries, link time and sizes are read, and the nightly begins no build past its limit; "
          "compare's two planted cases: a figure past its baseline warned, and with the baselines stable "
          "exited non-zero; the runner's nightly writes its figures to its file alone and none to stdout or "
          "stderr, measured, failed, stopped or raising while its figures are read, and record appends a night once")
    return 0


def runner_mode(expect) -> None:
    """The runner's nightly, its builds and the free disk stood in for: its
    figures in its file alone, and nothing it says, measured or not, holds a
    digit but the commit's."""
    global OUT, Disk, build, summary, figures_of
    kept = OUT, Disk, build, summary, figures_of
    commit = commit_of()

    class FakeDisk:
        def close(self) -> dict:
            print("free 61.25 GB")
            return {"free_start_gb": 61.25}

    def fake_build(ns: argparse.Namespace, fail: str = "", stop: str = "") -> int:
        if ns.touch and ns.touch == stop:
            raise OutOfTime("317s left, and the longest build so far took 402s")
        d = OUT / ns.label / f"{ns.touch or 'none'}-1"
        d.mkdir(parents=True, exist_ok=True)
        (d / "summary.json").write_text(json.dumps({
            "touch": ns.touch, "run": 1, "cargo_seconds": 41.7, "relinked": ["meridian-bor"], "peak_gb": 3.75,
            "nproc": "4", "text_bytes": {"meridian-bor": 52819}, "rlib_bytes": {"meridian_bor": 7703},
            "source_lines": {"meridian-bor": 9137}}))
        print(f"{ns.label} {ns.touch} run 1: cargo 41.7s, peak 3.75 GB")
        print(f"report-build: run 1 FAILED; see {d}/docker.log", file=sys.stderr)
        return 1 if ns.touch == fail else 0

    def raises(*_a, **_k):
        raise ValueError("rebuild_seconds/bor is 41.7, peak 3.75 GB")

    def run(fail: str = "", stop: str = "", raising: str = "") -> tuple[int, str, Path]:
        global build, summary, figures_of
        build = lambda ns: fake_build(ns, fail, stop)  # noqa: E731
        summary, figures_of = (raises if raising == "summary" else kept[3],
                               raises if raising == "figures_of" else kept[4])
        out = Path(t) / f"figures-{fail or stop or raising or 'ok'}.json"
        with contextlib.redirect_stdout(io.StringIO()) as o, contextlib.redirect_stderr(io.StringIO()) as e:
            code = nightly(argparse.Namespace(label="nightly-2026-12-11", figures=str(out), limit_minutes=60,
                                              touch="bor lake", runs=3))
        said = o.getvalue() + e.getvalue()
        return code, said.replace(commit, "<commit>") if commit else said, out

    try:
        with tempfile.TemporaryDirectory() as t:
            OUT, Disk = Path(t) / "out", FakeDisk
            code, said, out = run()
            night = json.loads(out.read_text()) if out.exists() else {}
            expect("runner: a measured night writes its figures to its file, outside this checkout",
                   code == 0 and night.get("figures", {}).get("rebuild_seconds/bor") == 41.7
                   and night.get("core") == commit and night.get("touch") == ["bor", "lake"])
            expect(f"runner: a measured night says no figure, only that it wrote them and the commit: {said!r}",
                   not re.search(r"\d", said) and "figures written" in said and "<commit>" in said)
            code, said, out = run(fail="lake")
            expect(f"runner: a failed build says which, by name, no figure, and writes nothing: {said!r}",
                   code == 1 and not out.exists() and not re.search(r"\d", said) and "changed in lake" in said)
            code, said, out = run(stop="lake")
            expect(f"runner: a night stopped at its limit says so, no figure, and writes nothing: {said!r}",
                   code == 1 and not out.exists() and not re.search(r"\d", said) and "limit" in said)
            for raising in ("summary", "figures_of"):
                code, said, out = run(raising=raising)
                expect(f"runner: a value raised in {raising} is said by its name alone, no digit, "
                       f"and nothing written: {said!r}",
                       code == 1 and not out.exists() and not re.search(r"\d", said)
                       and "figures' reading, which raised ValueError" in said)

            # record: the night compared and appended once.
            figures, ledger, baseline = Path(t) / "night.json", Path(t) / "ledger.json", Path(t) / "baseline.json"
            write_json(figures, night)
            write_json(ledger, {"about": "test", "entries": []})
            write_json(baseline, {"stable": False, "figures": {"rebuild_seconds/bor": 20.0}})
            ns = argparse.Namespace(figures=str(figures), baseline=str(baseline), ledger=str(ledger), results="run 1")
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                first, second = record(ns), record(ns)
            entries = json.loads(ledger.read_text())["entries"]
            expect("record: a night appended once, its figures past their baseline named, the second refused",
                   first == 0 and second == 1 and len(entries) == 1
                   and entries[0]["past_baseline"] == ["rebuild_seconds/bor"]
                   and entries[0]["class"] == "report-build-nightly" and entries[0]["results"] == "run 1")
    finally:
        OUT, Disk, build, summary, figures_of = kept


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--label", required=True)
    b.add_argument("--touch")
    b.add_argument("--runs", type=int, default=3)
    g = sub.add_parser("gate")
    g.add_argument("--label", required=True)
    g.add_argument("--touch", required=True)
    g.add_argument("--runs", type=int, default=3)
    g.add_argument("--base", default="origin/main")
    g.add_argument("--tree", default=str(ROOT.parent / "report-build-tree"))
    s = sub.add_parser("store")
    s.add_argument("--label", required=True)
    s.add_argument("--runs", type=int, default=3)
    s.add_argument("--whole", action="store_true")
    o = sub.add_parser("protos")
    o.add_argument("--label", required=True)
    o.add_argument("--since", default="3 months ago")
    m = sub.add_parser("summary")
    m.add_argument("--label")
    c = sub.add_parser("compare")
    which = c.add_mutually_exclusive_group(required=True)
    which.add_argument("--label")
    which.add_argument("--figures")
    c.add_argument("--baseline", required=True)
    c.add_argument("--add-missing", action="store_true")
    n = sub.add_parser("nightly")
    n.add_argument("--label", required=True)
    n.add_argument("--figures", required=True)
    n.add_argument("--limit-minutes", type=float, default=60)
    n.add_argument("--touch", default=NIGHTLY_TOUCH)
    n.add_argument("--runs", type=int, default=3)
    r = sub.add_parser("record")
    r.add_argument("--figures", required=True)
    r.add_argument("--baseline", required=True)
    r.add_argument("--ledger", required=True)
    r.add_argument("--results", required=True)
    args = p.parse_args()
    # Paths given relative to where it was started, before it moves to ROOT.
    for name in ("figures", "baseline", "ledger"):
        if getattr(args, name, None):
            setattr(args, name, str(Path(getattr(args, name)).resolve()))
    os.chdir(ROOT)
    return {"build": build, "gate": gate, "store": store, "protos": protos, "summary": summary,
            "compare": compare_cmd, "nightly": nightly, "record": record}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
