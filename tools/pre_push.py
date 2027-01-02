#!/usr/bin/env python3
"""What the fast pre-push gate runs, chosen from what the branch changed.

The pre-push hook runs `make pre-push` (accepted 2026-11-07: CI and the merge
queue are the authority for main; local is fast and targeted). Some of its
stages run on every push; the rest only when a path the branch changed is
mapped to them by PRE_PUSH_MAP, kept in the Makefile beside the stages:

    <glob>=<stage>[,<stage>...]

A glob is matched against each changed path whole (fnmatch, where * crosses
directories). Two stage names choose the Rust stage's tests as well:

    crate      the crate the path is in (crates/<dir>/...), or else every
               crate whose sources name the path (deploy/topics.tsv, which
               the sidecar and the dashboard compile in)
    workspace  every crate (Cargo.lock, Dockerfile.rust)

and the Rust stage then runs the unit tests of those crates and of every
crate that depends on them, directly or not, from the workspace's own
Cargo.toml files. Any other name is a stage of its own (pre-push-<name>).

A stage named by --suites "<stage>=<test target>" runs that integration test
target of each of those crates that has one (tests/<target>.rs, or
tests/<target>/main.rs): `store=postgres` runs the Postgres suites of the
crates a change reaches. A store's suite is one whose crate depends on no
other crate with one (bor, config, instrument, lake and street today). A
change whose tested crates include two or more stores runs none of them,
whether it touched the stores or crates they depend on, such as their
migrations: the stage is skipped, and names the suites it leaves to CI,
which runs them all (decisions log 2026-12-08, selection A; 2026-12-10, o1).

A stage named by --ci "<stage>=<crate>:<job>,<job>" runs that crate's long
searches, which CI runs in those jobs. It runs where the map names it, and
where a change to a crate reaches its own; where only a path of every crate
(`workspace`) does, it is skipped and left to those jobs, which such a change's
pull request runs: every path of the map that leaves it so is one
tools/ci_tier.py runs them for, or the self-test fails (ruling of 2027-01-01).

What changed is `git diff --name-only <base>...HEAD`, the base origin/main by
default (PRE_PUSH_BASE). With no base to compare to, every stage is chosen,
and the run says so.

    pre_push.py plan --map "<glob>=<stage> ..." --always "<stage> ..."
                     [--base REF] [--order "<stage> ..."]
                     [--suites "<stage>=<test target> ..."]
                     [--ci "<stage>=<crate>:<job>,<job> ..."] --out FILE
    pre_push.py --self-test

Prints which stages were chosen and why, and writes FILE as make arguments:
PRE_PUSH_STAGES="..." PRE_PUSH_TESTS="<nextest filterset>", and for each
--suites stage PRE_PUSH_SUITES_<stage>="<package> ...".
"""

from __future__ import annotations

import argparse
import fnmatch
import os
import pathlib
import re
import subprocess
import sys
import tempfile

try:
    import tomllib
except ModuleNotFoundError:  # Python before 3.11
    tomllib = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
RUST = "rust"
CRATE, WORKSPACE = "crate", "workspace"


def git(*args: str) -> subprocess.CompletedProcess:
    # A pre-push hook runs with GIT_DIR set; this reads this repository only,
    # but says so rather than trust what the hook inherited.
    env = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE")}
    return subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True, env=env)


def changed_paths(base: str) -> list[str] | None:
    """The paths the branch changed against base, or None when base is not
    there to compare with."""
    if git("rev-parse", "--verify", "--quiet", f"{base}^{{commit}}").returncode != 0:
        return None
    done = git("diff", "--name-only", f"{base}...HEAD")
    if done.returncode != 0:
        return None
    return [p for p in done.stdout.splitlines() if p]


def parse_toml(path: pathlib.Path) -> dict:
    text = path.read_text(encoding="utf-8")
    if tomllib is not None:
        return tomllib.loads(text)
    # Enough of TOML for a Cargo.toml's [package] name and its dependency
    # tables' keys, where tomllib is not there.
    data: dict = {}
    table = None
    for line in text.splitlines():
        line = line.split("#", 1)[0].strip()
        m = re.match(r"^\[([^\]]+)\]$", line)
        if m:
            table = data.setdefault(m.group(1), {})
            continue
        m = re.match(r"^([A-Za-z0-9_.-]+)\s*=\s*(.*)$", line)
        if m and table is not None:
            key, value = m.group(1), m.group(2)
            table[key.split(".")[0]] = value.strip('"')
    if "package" in data:
        return {"package": data["package"], **{k: v for k, v in data.items() if k != "package"}}
    return data


def workspace(root: pathlib.Path, tables: tuple[str, ...] = ("dependencies", "dev-dependencies", "build-dependencies"),
              ) -> tuple[dict[str, str], dict[str, set[str]]]:
    """The workspace's crates, by directory under crates/ -> package name, and
    each package's workspace dependencies in tables (normal, dev and build;
    tools/job_map.py reads the linked ones alone)."""
    members = parse_toml(root / "Cargo.toml").get("workspace", {}).get("members", [])
    if isinstance(members, str):  # the fallback parser's flat value
        members = re.findall(r'"([^"]+)"', members) or [m.strip() for m in members.strip("[]").split(",")]
    by_dir: dict[str, str] = {}
    manifests: dict[str, dict] = {}
    for member in members:
        manifest = parse_toml(root / member / "Cargo.toml")
        name = manifest["package"]["name"]
        by_dir[pathlib.PurePosixPath(member).name] = name
        manifests[name] = manifest
    names = set(manifests)
    deps: dict[str, set[str]] = {}
    for name, manifest in manifests.items():
        found = set()
        for table in tables:
            found |= {d for d in manifest.get(table, {}) if d in names}
        deps[name] = found - {name}
    return by_dir, deps


def dependents(deps: dict[str, set[str]], chosen: set[str]) -> set[str]:
    """chosen, and every crate depending on one of them, directly or not."""
    out = set(chosen)
    grew = True
    while grew:
        grew = False
        for name, needs in deps.items():
            if name not in out and needs & out:
                out.add(name)
                grew = True
    return out


def naming(root: pathlib.Path, by_dir: dict[str, str], path: str) -> set[str]:
    """The crates whose Rust sources name path (include_str!, a test's read)."""
    found = set()
    for directory, name in by_dir.items():
        for src in (root / "crates" / directory).rglob("*.rs"):
            try:
                if path in src.read_text(encoding="utf-8", errors="ignore"):
                    found.add(name)
                    break
            except OSError:
                continue
    return found


def test_targets(root: pathlib.Path, by_dir: dict[str, str]) -> dict[str, set[str]]:
    """Each package's integration test targets: tests/<name>.rs and
    tests/<name>/main.rs, as cargo finds them."""
    found: dict[str, set[str]] = {}
    for directory, name in by_dir.items():
        tests = root / "crates" / directory / "tests"
        found[name] = {f.stem for f in tests.glob("*.rs")} | {m.parent.name for m in tests.glob("*/main.rs")}
    return found


def stores(deps: dict[str, set[str]], having: set[str]) -> set[str]:
    """The stores among the crates having a suite: those that depend, directly
    or not, on no other crate having one (bor, config, instrument, lake and
    street today, as tools/check_test_targets.py holds them to be). Every
    other crate with a suite reaches a store's through the graph."""
    return {c for c in having if not any(c in dependents(deps, {h}) for h in having - {c})}


def parse_suites(text: str) -> list[tuple[str, str]]:
    suites = []
    for pair in text.split():
        stage, sep, target = pair.partition("=")
        if not sep or not stage or not target:
            sys.exit(f"pre-push: --suites entry '{pair}' is not <stage>=<test target>")
        suites.append((stage, target))
    return suites


def parse_ci(text: str) -> list[tuple[str, str, list[str]]]:
    found = []
    for entry in text.split():
        m = re.fullmatch(r"([^=]+)=([^:]+):([^,]+(?:,[^,]+)*)", entry)
        if not m:
            sys.exit(f"pre-push: --ci entry '{entry}' is not <stage>=<crate>:<job>[,<job>]")
        found.append((m.group(1), m.group(2), m.group(3).split(",")))
    return found


def parse_map(text: str) -> list[tuple[str, list[str]]]:
    rules = []
    for pair in text.split():
        glob, sep, stages = pair.partition("=")
        if not sep or not glob or not stages:
            sys.exit(f"pre-push: PRE_PUSH_MAP entry '{pair}' is not <glob>=<stage>[,<stage>]")
        rules.append((glob, [s for s in stages.split(",") if s]))
    return rules


def plan(root: pathlib.Path, rules: list[tuple[str, list[str]]], always: list[str],
         order: list[str], paths: list[str] | None, suites: list[tuple[str, str]] = (),
         ci: list[tuple[str, str, list[str]]] = (),
         ) -> tuple[list[str], list[str], list[str], dict[str, list[str]]]:
    """(stages in order, crates whose tests run, lines saying why, and each
    suites stage's packages)."""
    # A Cargo workspace's crates only where the map names them: the same
    # tool serves the repositories with no Rust, or one crate.
    uses_crates = any(s in (CRATE, WORKSPACE) for _, ss in rules for s in ss)
    by_dir, deps = workspace(root) if uses_crates else ({}, {})
    every_stage = list(dict.fromkeys(always + [s for _, ss in rules for s in ss
                                               if s not in (CRATE, WORKSPACE)]
                                     + ([RUST] if uses_crates else [])
                                     + ([s for s, _ in suites] if uses_crates else [])
                                     + ([s for s, _, _ in ci] if uses_crates else [])))
    why: dict[str, list[str]] = {s: ["every push"] for s in always}
    crates: set[str] = set()
    changed: set[str] = set()  # the crates a path changed, without `workspace`'s
    of_every: list[str] = []   # the paths that are every crate's
    because: dict[str, str] = {}
    lines = []
    if paths is None:
        for stage in every_stage:
            why.setdefault(stage, []).append("no base to compare with")
        crates = set(deps)
        for name in crates:
            because[name] = "no base"
    else:
        for path in paths:
            for glob, stages in rules:
                if not fnmatch.fnmatchcase(path, glob):
                    continue
                for stage in stages:
                    if stage == WORKSPACE:
                        why.setdefault(RUST, []).append(f"{path} (every crate)")
                        for name in deps:
                            because.setdefault(name, path)
                        crates |= set(deps)
                        of_every.append(path)
                    elif stage == CRATE:
                        parts = path.split("/")
                        if parts[0] == "crates" and len(parts) > 2 and parts[1] in by_dir:
                            named = {by_dir[parts[1]]}
                        else:
                            named = naming(root, by_dir, path)
                        if named:
                            why.setdefault(RUST, []).append(f"{path} ({', '.join(sorted(named))})")
                            for name in named:
                                because.setdefault(name, path)
                            crates |= named
                            changed |= named
                    else:
                        why.setdefault(stage, []).append(path)
    tested = dependents(deps, crates)
    chosen: dict[str, list[str]] = {}
    left: dict[str, str] = {}
    if uses_crates:
        targets = test_targets(root, by_dir)
        for stage, target in suites:
            having = sorted(c for c, ts in targets.items() if target in ts)
            reached = sorted(c for c in tested if c in having)
            reaching = sorted(c for c in reached if c in stores(deps, set(having)))
            if len(reaching) >= 2:
                why.pop(stage, None)
                left[stage] = (f"{len(reaching)} stores' {target} suites are reached ({' '.join(reaching)}), "
                               f"so none runs here: left to CI, which runs them all: {' '.join(reached)}")
            elif reached:
                chosen[stage] = reached
                why.setdefault(stage, []).append(f"the {target} suites of {' '.join(reached)}")
    for stage, crate, jobs in ci:
        if stage in why:
            continue
        if crate in dependents(deps, changed):
            why[stage] = [f"a crate changed reaches {crate}"]
        elif of_every and crate in tested:
            left[stage] = (f"left to CI's {' and '.join(jobs)}, which the pull request of a change to "
                           f"{' or '.join(of_every)} runs")
    known = order + [s for s in every_stage if s not in order]
    stages = [s for s in known if s in why]
    for stage in known:
        reasons = why.get(stage)
        if reasons:
            shown = reasons if len(reasons) <= 4 else reasons[:4] + [f"and {len(reasons) - 4} more"]
            lines.append(f"pre-push: {stage:<9} RUN   {'; '.join(shown)}")
        elif stage in left:
            lines.append(f"pre-push: {stage:<9} skip  {left[stage]}")
        else:
            lines.append(f"pre-push: {stage:<9} skip  no changed path maps to it")
    if tested:
        rdeps = sorted(tested - crates)
        lines.append(f"pre-push: unit tests of {len(tested)} crate(s): {' '.join(sorted(crates))}"
                     + (f"; and, depending on them, {' '.join(rdeps)}" if rdeps else ""))
    return stages, sorted(tested), lines, chosen


def filterset(crates: list[str]) -> str:
    return " | ".join(f"package({c})" for c in crates)


def run_plan(args: argparse.Namespace) -> int:
    rules = parse_map(args.map)
    paths = changed_paths(args.base)
    if paths is None:
        print(f"pre-push: {args.base} is not here to compare with, so every stage runs "
              f"(fetch it, or set PRE_PUSH_BASE)")
    else:
        print(f"pre-push: {len(paths)} path(s) changed against {args.base} "
              f"(git diff --name-only {args.base}...HEAD)")
    stages, crates, lines, chosen = plan(ROOT, rules, args.always.split(), args.order.split(), paths,
                                         parse_suites(args.suites), parse_ci(args.ci))
    print("\n".join(lines))
    suites = "".join(f' PRE_PUSH_SUITES_{stage}="{" ".join(packages)}"' for stage, packages in chosen.items())
    pathlib.Path(args.out).write_text(
        f'PRE_PUSH_STAGES="{" ".join(stages)}" PRE_PUSH_TESTS="{filterset(crates)}"{suites}\n')
    return 0


def makefile_list(makefile: str, name: str) -> str:
    """One of the Makefile's lists, its lines joined; empty where it has none."""
    found = re.search(rf"^{name} := ((?:[^\n]*\\\n)*[^\n]*)$", makefile, re.M)
    return " ".join(found.group(1).replace("\\\n", " ").split()) if found else ""


def uncertain(own_map: str, own_ci: str) -> list[str]:
    """The map's paths of every crate that leave a stage to CI's jobs though
    CI's own rules (tools/ci_tier.py) do not run every one of those jobs on
    the pull request of a change to that path alone."""
    import ci_tier  # which reads this file, through job_map
    found = []
    for stage, _, jobs in parse_ci(own_ci):
        for glob, stages in parse_map(own_map):
            if WORKSPACE not in stages or stage in stages:
                continue
            chosen = ci_tier.select([glob])
            if not chosen.get("full") and not set(jobs) <= set(chosen.get("stages", [])):
                found.append(f"PRE_PUSH_MAP leaves the {stage} stage to CI for {glob}, and a pull request changing it "
                             f"is not certain to run {' and '.join(jobs)}: name {stage} beside {WORKSPACE} there")
    return found


def self_test() -> int:
    problems = []
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        (root / "Cargo.toml").write_text(
            '[workspace]\nmembers = ["crates/bus", "crates/sidecar", "crates/sidecar-bin", "crates/lone"]\n')
        crates = {
            "bus": ("meridian-bus", ""),
            "sidecar": ("meridian-sidecar", 'meridian-bus = { path = "../bus" }\n'),
            "sidecar-bin": ("meridian-sidecar-bin", "meridian-sidecar.workspace = true\n"),
            "lone": ("meridian-lone", "[dev-dependencies]\nmeridian-bus = { path = \"../bus\" }\n"),
        }
        for d, (name, dep) in crates.items():
            (root / "crates" / d / "src").mkdir(parents=True)
            body = f'[package]\nname = "{name}"\n'
            if dep and not dep.startswith("["):
                body += "\n[dependencies]\n"
            body += dep
            (root / "crates" / d / "Cargo.toml").write_text(body)
            (root / "crates" / d / "src" / "lib.rs").write_text("")
        (root / "crates" / "sidecar" / "src" / "lib.rs").write_text(
            'const T: &str = include_str!("../../../deploy/topics.tsv");\n')
        # Two crates with a Postgres suite, one a file and one a directory of
        # modules, and a suite of another name.
        for d, suite in (("sidecar", "postgres.rs"), ("lone", "postgres/main.rs"), ("bus", "nats.rs")):
            (root / "crates" / d / "tests" / suite).parent.mkdir(parents=True, exist_ok=True)
            (root / "crates" / d / "tests" / suite).write_text("")
        rules = parse_map("crates/*=crate deploy/*=crate Cargo.lock=workspace "
                          "proto/*=codegen,contract deploy/chart/*=chart")
        order = ["checks", "rust", "store", "codegen", "chart", "contract"]
        suites = parse_suites("store=postgres")
        everything = ["meridian-bus", "meridian-lone", "meridian-sidecar", "meridian-sidecar-bin"]
        # Both crates with a Postgres suite here are stores (neither depends
        # on the other): a change reaching both runs none, the store stage
        # skipped, its suites left to CI.
        cases = [
            (["README.md"], ["checks"], [], None),
            (["crates/sidecar/src/lib.rs"], ["checks", "rust", "store"],
             ["meridian-sidecar", "meridian-sidecar-bin"], ["meridian-sidecar"]),
            (["crates/sidecar-bin/src/lib.rs"], ["checks", "rust"], ["meridian-sidecar-bin"], None),
            (["crates/lone/tests/postgres/main.rs"], ["checks", "rust", "store"],
             ["meridian-lone"], ["meridian-lone"]),
            (["crates/bus/src/lib.rs"], ["checks", "rust"], everything, None),
            (["deploy/topics.tsv"], ["checks", "rust", "store"],
             ["meridian-sidecar", "meridian-sidecar-bin"], ["meridian-sidecar"]),
            (["deploy/chart/values.yaml"], ["checks", "chart"], [], None),
            (["proto/a.proto"], ["checks", "codegen", "contract"], [], None),
            (["Cargo.lock"], ["checks", "rust"], everything, None),
            (None, [s for s in order if s != "store"], everything, None),
        ]
        for paths, want_stages, want_crates, want_suites in cases:
            stages, tested, lines, chosen = plan(root, rules, ["checks"], order, paths, suites)
            if stages != want_stages or tested != want_crates or chosen.get("store") != want_suites:
                problems.append(f"{paths}: got {stages} {tested} {chosen}, "
                                f"want {want_stages} {want_crates} {want_suites}")
            if want_crates == everything and not any("left to CI" in line for line in lines):
                problems.append(f"{paths}: both stores reached, and no line says their suites are left to CI")
        # This workspace's own graph: a change whose tested crates include
        # two or more stores runs no suite here, and names those it leaves to
        # CI; one store's suites run (decisions log 2026-12-10, o1).
        bor_lake = ["meridian-bor", "meridian-conductor-bin", "meridian-dashboard-bin", "meridian-lake",
                    "meridian-member"]
        for touched, want, left in (
            (["bor", "lake"], None, bor_lake),
            (["bor-migrations", "lake-migrations"], None, bor_lake),
            (["bor", "dashboard-sign-in"],
             ["meridian-bor", "meridian-conductor-bin", "meridian-dashboard-bin", "meridian-member"], None),
            (["instrument", "street"], None,
             ["meridian-conductor-bin", "meridian-dashboard-bin", "meridian-instrument", "meridian-member",
              "meridian-street"]),
        ):
            paths = [f"crates/{d}/src/lib.rs" for d in touched]
            _, _, lines, chosen = plan(ROOT, parse_map("crates/*=crate"), ["checks"], order, paths, suites)
            said = [line for line in lines if "left to CI" in line]
            if chosen.get("store") != want:
                problems.append(f"{' + '.join(touched)}: store runs {chosen.get('store')}, want {want}")
            if left and not (said and all(s in said[0] for s in left)):
                problems.append(f"{' + '.join(touched)}: no line names the suites left to CI, {' '.join(left)}")
        # This repository's own map: the ownership model's searches, the sim
        # stage, run here where the change is the model's or how it is run, and
        # are left to CI's sim-1 and sim-2, and said so, only where the pull
        # request is certain to run both.
        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        own_map, own_order, own_ci = (makefile_list(makefile, f"PRE_PUSH_{name}") for name in ("MAP", "ORDER", "CI"))
        left_there = "left to CI's sim-1 and sim-2"
        for paths, runs, says in (
            (["crates/sim/src/ownership/tests.rs"], True, None),
            ([".config/nextest.toml"], True, None),
            (["tools/fresh-sources.sh"], True, None),
            (["Cargo.toml"], False, left_there),
            (["Cargo.lock"], False, left_there),
            (["Dockerfile.rust"], False, left_there),
            (["Cargo.lock", "crates/bor/src/lib.rs"], False, left_there),
            (["Cargo.lock", "crates/sim/Cargo.toml"], True, None),
            (["crates/bor/src/lib.rs"], False, "no changed path maps to it"),
            (["docs/a.md"], False, "no changed path maps to it"),
            (None, True, None),
        ):
            stages, _, lines, _ = plan(ROOT, parse_map(own_map), ["checks"], own_order.split(), paths, suites,
                                       parse_ci(own_ci))
            said = [line for line in lines if line.startswith("pre-push: sim ")]
            if ("sim" in stages) is not runs or len(said) != 1 or (says or "RUN") not in said[0]:
                problems.append(f"{paths}: the sim stage {'runs' if runs else 'is skipped'}, and is said: "
                                f"got {stages}, {said}")
        problems += uncertain(own_map, own_ci)
        # A crate the model comes to depend on: no pull request's rule runs
        # the legs for it, so a change to it runs them here. And a workspace
        # path whose pull request may not run them is never left to it.
        on_bus = parse_ci("sim=meridian-sidecar:sim-1,sim-2")
        for paths, runs in ((["crates/bus/src/lib.rs"], True), (["Cargo.lock"], False),
                            (["Cargo.lock", "crates/bus/src/lib.rs"], True), (["crates/lone/src/lib.rs"], False)):
            stages, _, _, _ = plan(root, rules, ["checks"], ["checks", "rust", "sim"], paths, (), on_bus)
            if ("sim" in stages) is not runs:
                problems.append(f"{paths}: a crate the sim stage's is built on: got {stages}")
        if not uncertain(own_map.replace(".config/*=workspace,sim", ".config/*=workspace"), own_ci):
            problems.append("a workspace path whose pull request may not run sim-1 and sim-2 is left to them, unsaid")
        stages, tested, _, _ = plan(root, parse_map("src/*=test docs/*=docs"), ["lint"],
                                    ["lint", "test", "docs"], ["src/a.py", "README.md"])
        if stages != ["lint", "test"] or tested != []:
            problems.append(f"no crates: got {stages} {tested}")
        stages, _, _, _ = plan(root, parse_map("src/*=test docs/*=docs"), ["lint"],
                               ["lint", "test", "docs"], None)
        if stages != ["lint", "test", "docs"]:
            problems.append(f"no crates, no base: got {stages}")
    if filterset(["a", "b"]) != "package(a) | package(b)":
        problems.append("filterset")
    for p in problems:
        print(f"pre_push.py self-test FAILED: {p}", file=sys.stderr)
    if not problems:
        print("pre_push.py self-test OK")
    return 1 if problems else 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--map", required=True)
    p.add_argument("--always", default="")
    p.add_argument("--order", default="")
    p.add_argument("--base", default="origin/main")
    p.add_argument("--suites", default="")
    p.add_argument("--ci", default="")
    p.add_argument("--out", required=True)
    args = parser.parse_args()
    return run_plan(args)


if __name__ == "__main__":
    sys.exit(main())
