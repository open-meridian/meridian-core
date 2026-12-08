#!/usr/bin/env python3
"""Every workspace crate in its layer, and every edge between them listed (S1).

tools/crate-layers.toml has a table for each crate of the workspace, by its
package name, saying what kind of crate it is and every edge it has:

    kind        library, component, binary or test
    component   the contract's component a component crate is part of (one
                of its ten, crates/grants/src/broker_tables.rs COMPONENTS);
                a binary crate's, where it is one component's
    deps        the workspace crates it depends on (dependencies and
                build-dependencies, target-specific ones too)
    dev         the workspace crates its tests depend on (dev-dependencies)
    exceptions  a binary crate's edge to another component's crate, each
                with its reason
    relinks     the binary crates that link this crate, directly or not:
                what is linked again when it changes

The table is held equal to the Cargo.toml files, read here on the host as
tools/pre_push.py reads them (tomllib, no cargo), and to these rules:

  - a library depends only on libraries;
  - a component crate on libraries and on its own component's crates;
  - a binary crate on libraries and its own component's crates, and on
    another component's crate only through `exceptions`;
  - nothing depends on a binary crate, a test's dev edge included;
  - dev edges are otherwise exempt from the layers, but listed;
  - `relinks` is the binary crates that reach a crate by its normal edges,
    and each store crate and each of the dashboard's crates has one.

A crate still to be cut into parts has a `[modules.<package>]` table
(INTERIM: each is deleted by the change that cuts its crate):

    parts.<package>   one per crate it is to be cut into: `modules`, its
                      top-level modules, and `deps`, the parts it may use
    upward            "<from>-><to>" = uses: each pair of top-level modules
                      where <from>'s part may not use <to>'s, with how many
                      times <from>'s code names <to> today

Every top-level module is in one part. A use is a path in a module's code,
outside #[cfg(test)], that starts `crate::` (or a `super::` reaching the
crate root) and names another top-level module, a braced list counting once
for each module it names; a name the crate root re-exports counts as its
module's, and comments and strings name nothing. The table holds each count
as the source has it; --base holds it at or below the base's, a pair the base
did not list refused, and the table changed only with a `Baseline-Change:`
trailer. So a count only goes down.

CI's lint stage also gives this cargo's own reading of the manifests
(`cargo metadata --no-deps`): an edge the two read differently -- a renamed
package, a target-specific, optional or build dependency -- fails it.

    check_layers.py [--repo-root .]
    check_layers.py --base REV            the modules' counts against REV's
    check_layers.py --metadata FILE|-     the diff against cargo's reading
    check_layers.py --self-test
"""

from __future__ import annotations

import argparse
import json
import pathlib
import os
import re
import subprocess
import sys
import tempfile

try:
    import tomllib
except ModuleNotFoundError:  # Python before 3.11
    sys.exit("check-layers: needs Python 3.11 or later (tomllib)")

TABLE = "tools/crate-layers.toml"
GENERATED = "crates/grants/src/broker_tables.rs"
KINDS = ("library", "component", "binary", "test")
KEYS = {"kind", "component", "deps", "dev", "exceptions", "relinks"}
# The crates that own a store (the configuration store is the conductor's):
# each says which binaries link it again when it changes.
STORES = ("meridian-bor", "meridian-lake", "meridian-street", "meridian-instrument", "meridian-config")


def components(root: pathlib.Path) -> set[str]:
    text = (root / GENERATED).read_text(encoding="utf-8")
    m = re.search(r"pub const COMPONENTS: \[&str; \d+\] = \[(.*?)\];", text, re.S)
    if not m:
        raise SystemExit(f"check-layers: {GENERATED} declares no COMPONENTS")
    return set(re.findall(r'"([^"]+)"', m.group(1)))


def workspace(root: pathlib.Path) -> dict[str, dict[str, set[str]]]:
    """Each member's package name -> {"deps": ..., "dev": ...}, its edges to
    other members, read from the manifests."""
    top = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    shared = top.get("workspace", {}).get("dependencies", {})
    manifests = {}
    for member in top.get("workspace", {}).get("members", []):
        manifest = tomllib.loads((root / member / "Cargo.toml").read_text(encoding="utf-8"))
        manifests[manifest["package"]["name"]] = manifest
    names = set(manifests)

    def package(key: str, value) -> str:
        if isinstance(value, dict):
            if value.get("workspace"):
                value = shared.get(key, {})
            if isinstance(value, dict) and value.get("package"):
                return value["package"]
        return key

    def tables(manifest: dict, kinds: tuple[str, ...]):
        for kind in kinds:
            yield manifest.get(kind, {})
        for target in manifest.get("target", {}).values():
            for kind in kinds:
                yield target.get(kind, {})

    graph = {}
    for name, manifest in manifests.items():
        edges = {}
        for field, kinds in (("deps", ("dependencies", "build-dependencies")), ("dev", ("dev-dependencies",))):
            found = set()
            for table in tables(manifest, kinds):
                found |= {package(k, v) for k, v in table.items()}
            edges[field] = (found & names) - {name}
        graph[name] = edges
    return graph


def reaching(graph: dict, crate: str) -> set[str]:
    """Every crate that depends on crate by normal edges, directly or not."""
    out, todo = set(), [crate]
    while todo:
        x = todo.pop()
        for name, edges in graph.items():
            if x in edges["deps"] and name not in out:
                out.add(name)
                todo.append(name)
    return out


def check(root: pathlib.Path) -> list[str]:
    try:
        whole = tomllib.loads((root / TABLE).read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as failed:
        return [f"{TABLE}: {failed}"]
    table = whole.get("crates", {})
    unknown = sorted(set(whole) - {"crates", "modules"})
    if unknown:
        return [f"{TABLE}: `{key}` is none of crates, modules" for key in unknown]
    graph = workspace(root)
    known = components(root)
    failures = []
    for name in sorted(set(graph) - set(table)):
        failures.append(f"{name}: a workspace crate with no table in {TABLE}")
    for name in sorted(set(table) - set(graph)):
        failures.append(f"{name}: a table in {TABLE} for no workspace crate")
    kind = {n: t.get("kind") for n, t in table.items()}
    component = {n: t.get("component") for n, t in table.items()}

    for name in sorted(set(graph) & set(table)):
        t, edges = table[name], graph[name]
        for key in sorted(set(t) - KEYS):
            failures.append(f"{name}: `{key}` is not a key of {TABLE}")
        if t.get("kind") not in KINDS:
            failures.append(f"{name}: kind {t.get('kind')!r} is none of {', '.join(KINDS)}")
            continue
        if t.get("component") is not None and t["component"] not in known:
            failures.append(f"{name}: component {t['component']!r} is none of the contract's")
        if t["kind"] == "component" and not t.get("component"):
            failures.append(f"{name}: a component crate names no component")
        if t["kind"] in ("library", "test") and "component" in t:
            failures.append(f"{name}: a {t['kind']} crate is no component's")
        for field in ("deps", "dev"):
            listed = set(t.get(field, []))
            for dep in sorted(edges[field] - listed):
                failures.append(f"{name} -> {dep}: an edge Cargo.toml has and the table does not list "
                                f"({field}); list it, if the layers allow it")
            for dep in sorted(listed - edges[field]):
                failures.append(f"{name} -> {dep}: listed in {field}, and Cargo.toml has no such edge")
        # The layers, over what Cargo.toml says.
        exceptions = t.get("exceptions", {})
        for dep in sorted(edges["deps"] | edges["dev"]):
            if kind.get(dep) == "binary":
                failures.append(f"{name} -> {dep}: nothing depends on a binary crate")
        for dep in sorted(edges["deps"]):
            theirs = kind.get(dep)
            if theirs is None or theirs == "binary":
                continue
            if t["kind"] == "library" and theirs != "library":
                failures.append(f"{name} -> {dep}: a library depends only on libraries ({dep} is a {theirs})")
            elif t["kind"] == "component" and theirs != "library" and \
                    not (theirs == "component" and component.get(dep) == t.get("component")):
                failures.append(f"{name} -> {dep}: a component crate depends on libraries and on its own "
                                f"component's crates; {dep} is {component.get(dep) or 'no component'}'s")
            elif t["kind"] == "binary" and theirs != "library" and \
                    not (theirs == "component" and t.get("component") and component.get(dep) == t["component"]):
                if not str(exceptions.get(dep, "")).strip():
                    failures.append(f"{name} -> {dep}: a binary crate reaches another component's crate only "
                                    "through `exceptions`, with its reason")
        for dep, reason in sorted(exceptions.items()):
            if t["kind"] != "binary":
                failures.append(f"{name}: `exceptions` are a binary crate's")
            elif dep not in edges["deps"]:
                failures.append(f"{name} -> {dep}: an exception for an edge Cargo.toml does not have")
            elif kind.get(dep) == "library" or (t.get("component") and component.get(dep) == t["component"]):
                failures.append(f"{name} -> {dep}: an exception for an edge the layers allow anyway")
            elif not str(reason).strip():
                failures.append(f"{name} -> {dep}: an exception with no reason is not one")
        # The relink check: the binaries that link this crate again.
        needs = name in STORES or (t["kind"] == "component" and t.get("component") == "dashboard")
        if "relinks" in t:
            if t["kind"] == "binary":
                failures.append(f"{name}: `relinks` is for the crates a binary links, not for a binary")
            else:
                linked = sorted(d for d in reaching(graph, name) if kind.get(d) == "binary")
                if sorted(t["relinks"]) != linked:
                    failures.append(f"{name}: relinks lists {sorted(t['relinks'])}, and the binary crates "
                                    f"linking it are {linked}")
        elif needs:
            failures.append(f"{name}: a store's or the dashboard's crate with no `relinks`")
    for package in sorted(set(whole.get("modules", {})) - set(graph)):
        failures.append(f"[modules.{package}]: no workspace crate {package}")
    return failures + check_modules(root, {p: t for p, t in whole.get("modules", {}).items() if p in graph})


# ── A crate still to be cut: its modules by part, and the uses that go up ──
IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
TRAILER = "Baseline-Change:"


def blanked(text: str) -> str:
    """text with its comments, strings and character literals blanked,
    every line kept where it was."""
    out, i, n = [], 0, len(text)

    def blank(part: str) -> str:
        return re.sub(r"[^\n]", " ", part)

    while i < n:
        c = text[i]
        word_before = i > 0 and (text[i - 1].isalnum() or text[i - 1] == "_")
        if text.startswith("//", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
        elif text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
        elif (raw := re.match(r'b?r(#*)"', text[i:i + 64])) and not word_before:
            end = text.find('"' + raw.group(1), i + raw.end())
            j = n if end < 0 else end + 1 + len(raw.group(1))
        elif c == '"' or (text.startswith('b"', i) and not word_before):
            j = i + (2 if c == "b" else 1)
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            j += 1
        elif c == "'" and (char := re.match(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'\n])'",
                                            text[i:i + 16])):
            j = i + char.end()
        else:
            out.append(c)
            i += 1
            continue
        out.append(blank(text[i:j]))
        i = j
    return "".join(out)


def closing(text: str, at: int) -> int:
    """Where the brace opened at `at` closes."""
    depth = 0
    for j in range(at, len(text)):
        if text[j] == "{":
            depth += 1
        elif text[j] == "}":
            depth -= 1
            if depth == 0:
                return j
    return len(text) - 1


def untested(text: str) -> str:
    """Blanked text with each #[cfg(test)] item blanked too: a block, or a
    `mod name;` whose file is then reached by nothing."""
    while m := re.search(r"#\[cfg\(test\)\]", text):
        j = m.end()
        while a := re.match(r"\s*#\[[^\]]*\]", text[j:]):
            j += a.end()
        semi, brace = text.find(";", j), text.find("{", j)
        end = semi if brace < 0 or 0 <= semi < brace else closing(text, brace)
        text = text[:m.start()] + re.sub(r"[^\n]", " ", text[m.start():end + 1]) + text[end + 1:]
    return text


def module_uses(src: pathlib.Path) -> tuple[set[str], dict[tuple[str, str], list[str]]]:
    """A crate's top-level modules, and each (from, to) pair's uses: the
    paths, as written, that its code outside #[cfg(test)] names them by."""
    root_text = untested(blanked((src / "lib.rs").read_text(encoding="utf-8")))
    tops = set(re.findall(r"\bmod\s+(" + IDENT + r")\s*;", root_text))
    # What the crate root re-exports is its module's.
    again = {}
    for m in re.finditer(r"\bpub\s+use\s+(" + IDENT + r")::(\{[^}]*\}|" + IDENT + r")\s*;", root_text):
        if m.group(1) in tops:
            again.update({name: m.group(1) for name in re.findall(IDENT, m.group(2)) if name != "self"})
    uses: dict[tuple[str, str], list[str]] = {}

    def walk(path: pathlib.Path, at: list[str]) -> None:
        text = untested(blanked(path.read_text(encoding="utf-8")))
        inline = [(m.end() - 1, closing(text, m.end() - 1))
                  for m in re.finditer(r"\bmod\s+" + IDENT + r"\s*\{", text)]
        if at:
            for m in re.finditer(r"(?<![$\w])(crate|super)((?:\s*::\s*super)*)\s*::\s*(\{|" + IDENT + r")", text):
                depth = len(at) + sum(1 for a, b in inline if a < m.start() < b)
                if m.group(1) == "super" and 1 + m.group(2).count("super") != depth:
                    continue  # within its own top-level module
                if m.group(3) == "{":
                    inner, level, item, heads = text[m.end():closing(text, m.end() - 1)], 0, "", []
                    for ch in inner + ",":
                        level += {"{": 1, "}": -1}.get(ch, 0)
                        if ch == "," and level == 0:
                            if item.strip():
                                heads.append(item.strip())
                            item = ""
                        else:
                            item += ch
                else:
                    written = re.match(IDENT + r"(?:\s*::\s*(?:" + IDENT + r"|\{[^}]*\}))*", text[m.start(3):])
                    heads = [written.group(0)]
                for head in heads:
                    name = re.match(IDENT, head)
                    to = name and (name.group(0) if name.group(0) in tops else again.get(name.group(0)))
                    if to and to != at[0]:
                        uses.setdefault((at[0], to), []).append("crate::" + re.sub(r"\s+", "", head))
        for m in re.finditer(r"((?:#\[[^\]]*\]\s*)*)\b(?:pub(?:\([a-z]+\))?\s+)?mod\s+(" + IDENT + r")\s*;", text):
            name = m.group(2)
            given = re.search(r'#\[path\s*=', m.group(1))
            if given:
                literal = re.search(r'#\[path\s*=\s*"([^"]+)"', path.read_text(encoding="utf-8")[m.start():m.end()])
                found = path.parent / literal.group(1)
            else:
                here = path.parent if not at or path.stem in ("lib", "mod") else path.parent / path.stem
                found = next((f for f in (here / f"{name}.rs", here / name / "mod.rs") if f.exists()), None)
            if found is None or not found.exists():
                raise SystemExit(f"check-layers: {path}: `mod {name};` has no file")
            walk(found, at + [name])

    walk(src / "lib.rs", [])
    return tops, uses


def library_of(root: pathlib.Path, package: str) -> pathlib.Path | None:
    top = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    for member in top.get("workspace", {}).get("members", []):
        manifest = tomllib.loads((root / member / "Cargo.toml").read_text(encoding="utf-8"))
        if manifest["package"]["name"] == package:
            lib = manifest.get("lib", {}).get("path", "src/lib.rs")
            return (root / member / lib).parent
    return None


def upward(table: dict, uses: dict) -> dict[str, list[str]]:
    """The pairs whose use goes up: <from>'s part may not use <to>'s."""
    parts = table.get("parts", {})
    part = {m: p for p, t in parts.items() for m in t.get("modules", [])}
    return {f"{a}->{b}": paths for (a, b), paths in sorted(uses.items())
            if a in part and b in part and part[a] != part[b]
            and part[b] not in parts[part[a]].get("deps", [])}


def check_modules(root: pathlib.Path, modules: dict) -> list[str]:
    failures = []
    for package, table in sorted(modules.items()):
        src = library_of(root, package)
        if src is None:
            failures.append(f"[modules.{package}]: no workspace crate {package} with a library")
            continue
        for key in sorted(set(table) - {"parts", "upward"}):
            failures.append(f"[modules.{package}]: `{key}` is none of parts, upward")
        tops, uses = module_uses(src)
        parts = table.get("parts", {})
        homes: dict[str, list[str]] = {}
        for name, t in sorted(parts.items()):
            for key in sorted(set(t) - {"deps", "modules"}):
                failures.append(f"[modules.{package}] {name}: `{key}` is none of deps, modules")
            for dep in t.get("deps", []):
                if dep not in parts:
                    failures.append(f"[modules.{package}] {name}: deps names {dep}, no part")
            for m in t.get("modules", []):
                homes.setdefault(m, []).append(name)
        for m in sorted(tops - set(homes)):
            failures.append(f"[modules.{package}]: the module {m} is in no part; put it in the one it will be cut "
                            "into")
        for m, names in sorted(homes.items()):
            if len(names) > 1:
                failures.append(f"[modules.{package}]: the module {m} is in {len(names)} parts ({', '.join(names)})")
            if m not in tops:
                failures.append(f"[modules.{package}] {names[0]}: lists {m}, no top-level module of {package}")
        listed = table.get("upward", {})
        found = upward(table, uses)
        for pair, paths in sorted(found.items()):
            said = ", ".join(sorted(set(paths)))
            if pair not in listed:
                failures.append(f"[modules.{package}] upward: {pair} is a new upward use ({len(paths)}: {said}); "
                                "use what is below it, or move the item down")
            elif len(paths) > listed[pair]:
                failures.append(f"[modules.{package}] upward: {pair} is used {len(paths)} times, more than the "
                                f"{listed[pair]} listed ({said}); a count only goes down")
            elif len(paths) < listed[pair]:
                failures.append(f"[modules.{package}] upward: {pair} is used {len(paths)} times; lower the "
                                f"{listed[pair]} listed to it")
        for pair in sorted(set(listed) - set(found)):
            failures.append(f"[modules.{package}] upward: {pair} is used no more; delete its line")
    return failures


def check_base(root: pathlib.Path, base: str) -> list[str]:
    """The modules' tables against the base's: each count at or below the
    base's, no pair the base did not list, and a change with its trailer."""
    def git(*args: str) -> subprocess.CompletedProcess:
        env = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE")}
        return subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, env=env)

    if git("rev-parse", "--verify", "--quiet", f"{base}^{{commit}}").returncode != 0:
        return [f"check-layers --base: {base} is not a commit here; fetch it"]
    was = git("show", f"{base}:{TABLE}")
    before = tomllib.loads(was.stdout).get("modules", {}) if was.returncode == 0 else {}
    now = tomllib.loads((root / TABLE).read_text(encoding="utf-8")).get("modules", {})
    if before == now:
        return []
    failures = []
    for package, table in sorted(now.items()):
        if package not in before:
            continue  # a table new on this branch starts at today's counts
        old = before[package].get("upward", {})
        for pair, count in sorted(table.get("upward", {}).items()):
            if pair not in old:
                failures.append(f"[modules.{package}] upward: {pair} is new against {base}; a count only goes down")
            elif count > old[pair]:
                failures.append(f"[modules.{package}] upward: {pair} raised from {old[pair]} to {count} against "
                                f"{base}; a count only goes down")
    log = git("log", "--format=%B", f"{base}..HEAD").stdout.splitlines()
    if not any(line.startswith(TRAILER) for line in log):
        failures.append(f"{TABLE}'s [modules] changed with no `{TRAILER}` trailer saying why")
    return failures


def metadata_diff(root: pathlib.Path, metadata: dict) -> list[str]:
    """cargo's reading of the manifests against this one's."""
    ours = workspace(root)
    members = set(metadata.get("workspace_members", []))
    packages = [p for p in metadata.get("packages", []) if p.get("id") in members]
    names = {p["name"] for p in packages}
    theirs = {}
    for p in packages:
        edges = {"deps": set(), "dev": set()}
        for d in p.get("dependencies", []):
            if d["name"] in names and d["name"] != p["name"] and d.get("path"):
                edges["dev" if d.get("kind") == "dev" else "deps"].add(d["name"])
        theirs[p["name"]] = edges
    failures = []
    for name in sorted(set(ours) | set(theirs)):
        if name not in ours or name not in theirs:
            failures.append(f"{name}: a member {'cargo' if name in theirs else 'the host'} reads and the other "
                            "does not")
            continue
        for field in ("deps", "dev"):
            for dep in sorted(theirs[name][field] - ours[name][field]):
                failures.append(f"{name} -> {dep} ({field}): cargo reads it, the host's reading misses it")
            for dep in sorted(ours[name][field] - theirs[name][field]):
                failures.append(f"{name} -> {dep} ({field}): the host reads it, cargo does not")
    return failures


def self_test() -> int:
    failures = []

    def manifest(name: str, deps=(), dev=(), extra="") -> str:
        text = f'[package]\nname = "{name}"\nversion = "0.1.0"\n\n[dependencies]\n'
        text += "".join(f'{d} = {{ path = "../{d.removeprefix("m-")}" }}\n' for d in deps)
        text += "\n[dev-dependencies]\n" + "".join(f'{d} = {{ path = "../{d.removeprefix("m-")}" }}\n' for d in dev)
        return text + extra

    crates = {
        "clock": manifest("m-clock"),
        "bor": manifest("m-bor", ["m-clock"]),
        "sidecar": manifest("m-sidecar", ["m-clock"]),
        "config": manifest("m-config", ["m-clock"], ["m-sidecar"]),
        "runtime": manifest("m-runtime", ["m-clock", "m-bor", "m-config", "m-sidecar"]),
    }
    table = '''
[crates.m-clock]
kind = "library"
deps = []
[crates.m-bor]
kind = "component"
component = "bor"
deps = ["m-clock"]
relinks = ["m-runtime"]
[crates.m-sidecar]
kind = "component"
component = "sidecar"
deps = ["m-clock"]
[crates.m-config]
kind = "component"
component = "conductor"
deps = ["m-clock"]
dev = ["m-sidecar"]
relinks = ["m-runtime"]
[crates.m-runtime]
kind = "binary"
deps = ["m-bor", "m-clock", "m-config", "m-sidecar"]
exceptions = { m-bor = "the composition root", m-config = "the same", m-sidecar = "the same" }
'''

    def run(crates: dict, table: str) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "tools").mkdir()
            (root / GENERATED).parent.mkdir(parents=True)
            (root / GENERATED).write_text('pub const COMPONENTS: [&str; 3] = [\n    "bor",\n    "conductor",\n'
                                          '    "sidecar",\n];\n')
            (root / "Cargo.toml").write_text(
                "[workspace]\nmembers = [" + ", ".join(f'"crates/{c}"' for c in crates) + "]\n"
                "[workspace.dependencies]\nm-clock-renamed = { path = \"crates/clock\", package = \"m-clock\" }\n")
            for c, text in crates.items():
                (root / "crates" / c).mkdir(parents=True)
                (root / "crates" / c / "Cargo.toml").write_text(text)
            (root / TABLE).write_text(table)
            # Stores, as the self-test's workspace names them.
            global STORES
            kept, STORES = STORES, ("m-bor", "m-config")
            try:
                return check(root)
            finally:
                STORES = kept

    def expect(what: str, found: list[str], *needles: str) -> None:
        if not needles and found:
            failures.append(f"{what}: refused: {found}")
        for needle in needles:
            if not any(needle in f for f in found):
                failures.append(f"{what}: not refused (wanted {needle!r}; got {found})")

    expect("the clean workspace passes", run(crates, table))

    # A component on a component.
    c = dict(crates, config=manifest("m-config", ["m-clock", "m-sidecar"], ["m-sidecar"]))
    expect("a component on another component", run(c, table.replace(
        'component = "conductor"\ndeps = ["m-clock"]', 'component = "conductor"\ndeps = ["m-clock", "m-sidecar"]')),
        "m-config -> m-sidecar: a component crate depends on libraries and on its own")

    # Anything on a binary crate, a dev edge too.
    c = dict(crates, clock=manifest("m-clock", [], ["m-runtime"]))
    expect("a dev edge on a binary crate", run(c, table.replace(
        'kind = "library"\ndeps = []', 'kind = "library"\ndeps = []\ndev = ["m-runtime"]')),
        "m-clock -> m-runtime: nothing depends on a binary crate")
    c = dict(crates, bor=manifest("m-bor", ["m-clock", "m-runtime"]))
    expect("a component on a binary crate", run(c, table.replace(
        'deps = ["m-clock"]\nrelinks = ["m-runtime"]\n[crates.m-sidecar]',
        'deps = ["m-clock", "m-runtime"]\nrelinks = ["m-runtime"]\n[crates.m-sidecar]')),
        "m-bor -> m-runtime: nothing depends on a binary crate")

    # An unlisted edge, a renamed and a target-specific one among them.
    c = dict(crates, bor=manifest("m-bor", ["m-clock", "m-sidecar"]))
    expect("an unlisted edge", run(c, table), "m-bor -> m-sidecar: an edge Cargo.toml has and the table")
    c = dict(crates, sidecar=manifest("m-sidecar", [], [], '\n[target.\'cfg(unix)\'.dependencies]\n'
                                                           'm-bor = { path = "../bor" }\n'))
    expect("a target-specific edge", run(c, table), "m-sidecar -> m-bor: an edge Cargo.toml has")
    c = dict(crates, sidecar=manifest("m-sidecar", [], [], "\n[build-dependencies]\nm-clock-renamed.workspace = true\n"))
    expect("a renamed build edge is read as its package", run(c, table))
    expect("a listed edge Cargo.toml lacks", run(crates, table.replace(
        'kind = "library"\ndeps = []', 'kind = "library"\ndeps = ["m-bor"]')),
        "m-clock -> m-bor: listed in deps")

    # A library on a component; an exception with no reason.
    c = dict(crates, clock=manifest("m-clock", ["m-bor"]))
    expect("a library on a component", run(c, table.replace(
        'kind = "library"\ndeps = []', 'kind = "library"\ndeps = ["m-bor"]')),
        "m-clock -> m-bor: a library depends only on libraries")
    expect("an exception with no reason", run(crates, table.replace('m-sidecar = "the same"', 'm-sidecar = " "')),
           "m-runtime -> m-sidecar: a binary crate reaches another component's crate only")

    # The relink check: another binary's edge to a store; a list missing a
    # dependent; a store with no list.
    c = dict(crates, **{"bor-bin": manifest("m-bor-bin", ["m-bor", "m-config"])})
    expect("another binary crate's edge to a store", run(c, table + '''
[crates.m-bor-bin]
kind = "binary"
component = "bor"
deps = ["m-bor", "m-config"]
exceptions = { m-config = "planted" }
'''), "m-bor: relinks lists ['m-runtime'], and the binary crates linking it are ['m-bor-bin', 'm-runtime']",
        "m-config: relinks lists ['m-runtime']")
    expect("a relinks list missing a dependent", run(crates, table.replace(
        'deps = ["m-clock"]\nrelinks = ["m-runtime"]\n[crates.m-sidecar]', 'deps = ["m-clock"]\nrelinks = []\n'
        '[crates.m-sidecar]')), "m-bor: relinks lists [], and the binary crates linking it are ['m-runtime']")
    expect("a store with no relinks", run(crates, table.replace(
        'deps = ["m-clock"]\nrelinks = ["m-runtime"]\n[crates.m-sidecar]', 'deps = ["m-clock"]\n[crates.m-sidecar]')),
        "m-bor: a store's or the dashboard's crate with no `relinks`")

    # A binary crate on another: refused, an exception with a reason or not.
    c = dict(crates, **{"bor-bin": manifest("m-bor-bin", ["m-bor", "m-runtime"])})
    reasoned = 'exceptions = { m-runtime = "the modules it calls are there" }\n'
    binaries = table.replace('relinks = ["m-runtime"]', 'relinks = ["m-bor-bin", "m-runtime"]') + '''
[crates.m-bor-bin]
kind = "binary"
component = "bor"
deps = ["m-bor", "m-runtime"]
'''
    expect("a binary crate's edge to another with no exception", run(c, binaries),
           "m-bor-bin -> m-runtime: nothing depends on a binary crate")
    expect("a binary crate's edge to another, with an exception", run(c, binaries + reasoned),
           "m-bor-bin -> m-runtime: nothing depends on a binary crate")

    # A crate with no table, and a table with no crate.
    expect("a crate with no table", run(crates, table.replace("[crates.m-clock]", "[crates.m-gone]")),
           "m-clock: a workspace crate with no table", "m-gone: a table in")

    # A crate still to be cut: a module in no part, in two, a new upward use
    # and a raised count; and against the base, a count raised in the table,
    # a pair new and a change with no trailer.
    lib = {
        "lib.rs": "pub mod low;\npub mod high;\npub mod top;\npub use high::Thing;\n",
        "low.rs": "// crate::high::named_in_a_comment\npub fn f() -> &'static str { \"crate::high::a_string\" }\n"
                  "#[cfg(test)]\nmod tests { use crate::high::Thing; }\n",
        "high.rs": "pub struct Thing;\nmod inner;\n",
        "high/inner.rs": "use super::super::low::f;\nuse super::Thing;\n",
        "top.rs": "use crate::{high::Thing, low};\n",
    }
    parts = """
[modules.m-cut.parts.m-low]
deps = []
modules = ["low"]
[modules.m-cut.parts.m-high]
deps = ["m-low"]
modules = ["high"]
[modules.m-cut.parts.m-top]
deps = ["m-low", "m-high"]
modules = ["top"]
[modules.m-cut.upward]
"""

    def cut(files: dict, text: str) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/cut"]\n')
            (root / "crates/cut").mkdir(parents=True)
            (root / "crates/cut/Cargo.toml").write_text(manifest("m-cut"))
            for name, body in files.items():
                (root / "crates/cut/src" / name).parent.mkdir(parents=True, exist_ok=True)
                (root / "crates/cut/src" / name).write_text(body)
            return check_modules(root, tomllib.loads(text)["modules"])

    expect("a crate's modules each in a part, nothing going up; a comment, a string and a test name nothing",
           cut(lib, parts))
    expect("a module in no part", cut(dict(lib, **{"lib.rs": lib["lib.rs"] + "pub mod spare;\n", "spare.rs": ""}),
                                      parts), "the module spare is in no part")
    expect("a module in two parts", cut(lib, parts.replace('modules = ["top"]', 'modules = ["top", "low"]')),
           "the module low is in 2 parts")
    upwards = dict(lib, **{"low.rs": "use crate::Thing;\n", "high/inner.rs": "pub fn g() { crate::top::h(); }\n"})
    expect("a new upward use: by a re-export, and from a file below its module", cut(upwards, parts),
           "low->high is a new upward use", "high->top is a new upward use")
    counted = parts + '"high->top" = 1\n"low->high" = 1\n'
    expect("an upward use listed at its count holds", cut(upwards, counted))
    raised = dict(upwards, **{"low.rs": "use crate::Thing;\nfn f() { let _ = crate::high::Thing; }\n"})
    expect("a raised count", cut(raised, counted), "low->high is used 2 times, more than the 1 listed")
    expect("a count the source has lowered", cut(dict(upwards, **{"low.rs": ""}), counted),
           "low->high is used no more")
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        (root / "tools").mkdir()

        def commit(text: str, message: str) -> None:
            (root / TABLE).write_text(text)
            for args in (["add", "-A"], ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", message]):
                subprocess.run(["git", "-C", tmp, *args], check=True, capture_output=True)

        subprocess.run(["git", "init", "-q", tmp], check=True, capture_output=True)
        commit(counted, "start")
        commit(counted.replace('"low->high" = 1', '"low->high" = 0'), "lower\n\nBaseline-Change: one fewer")
        expect("a count lowered, with its trailer", check_base(root, "HEAD~1"))
        commit(counted.replace('"low->high" = 1', '"low->high" = 2'), "raise\n\nBaseline-Change: more")
        expect("a count raised against the base", check_base(root, "HEAD~2"), "raised from 1 to 2")
        commit(counted + '"top->low" = 1\n', "add\n\nBaseline-Change: another")
        expect("a pair new against the base", check_base(root, "HEAD~3"), "top->low is new against")
        commit(counted, "back")
        commit(counted.replace('"low->high" = 1', '"low->high" = 0'), "lower, saying nothing")
        expect("a change with no trailer", check_base(root, "HEAD~1"), "with no `Baseline-Change:` trailer")

    # cargo's reading against the host's.
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        (root / "crates/a").mkdir(parents=True)
        (root / "crates/b").mkdir(parents=True)
        (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/a", "crates/b"]\n')
        (root / "crates/a/Cargo.toml").write_text(manifest("a", ["b"]))
        (root / "crates/b/Cargo.toml").write_text(manifest("b"))
        meta = {"workspace_members": ["a-id", "b-id"], "packages": [
            {"id": "a-id", "name": "a", "dependencies": [{"name": "b", "kind": None, "path": "/w/crates/b"}]},
            {"id": "b-id", "name": "b", "dependencies": []}]}
        expect("cargo and the host agree", metadata_diff(root, meta))
        meta["packages"][1]["dependencies"].append({"name": "a", "kind": "build", "path": "/w/crates/a"})
        expect("an edge only cargo reads", metadata_diff(root, meta), "b -> a (deps): cargo reads it")

    if failures:
        print("check-layers self-test FAILED:\n  " + "\n  ".join(failures), file=sys.stderr)
        return 1
    print("check-layers self-test OK: a component on another component, anything on a binary crate, "
          "an exception or not, an unlisted edge, a library on a component and an exception with no reason are refused; the "
          "relink check refuses another binary's edge to a store, a list missing a dependent and a store "
          "with none; and a crate still to be cut refuses a module in no part or in two, a new upward use "
          "and a raised count, and against the base a raised count, a new pair and a change with no trailer")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--repo-root", default=".")
    p.add_argument("--metadata", help="cargo metadata --no-deps --format-version 1, a file or - for stdin")
    p.add_argument("--base", help="the commit the [modules] counts may not rise above")
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args()
    if args.self_test:
        return self_test()
    root = pathlib.Path(args.repo_root)
    if args.base is not None:
        if not args.base:
            print("check-layers --base: no base given (CONTRACT_DIFF_BASE or PRE_PUSH_BASE)", file=sys.stderr)
            return 2
        failures = check_base(root, args.base)
        if failures:
            print("check-layers FAILED against the base:\n  " + "\n  ".join(failures), file=sys.stderr)
            return 1
        print(f"check-layers OK: every [modules] count at or below {args.base}'s")
        return 0
    if args.metadata:
        text = sys.stdin.read() if args.metadata == "-" else pathlib.Path(args.metadata).read_text()
        try:
            metadata = json.loads(text)
        except json.JSONDecodeError:
            print("check-layers FAILED: cargo metadata gave no reading to compare; its own error is above",
                  file=sys.stderr)
            return 1
        failures = metadata_diff(root, metadata)
        if failures:
            print("check-layers FAILED: cargo reads the manifests' edges differently:\n  " + "\n  ".join(failures),
                  file=sys.stderr)
            return 1
        print("check-layers OK: cargo's reading of every manifest's workspace edges is the host's")
        return 0
    failures = check(root)
    if failures:
        print(f"check-layers FAILED: {len(failures)} finding(s) against {TABLE}:\n  " + "\n  ".join(failures),
              file=sys.stderr)
        return 1
    graph = workspace(root)
    modules = tomllib.loads((root / TABLE).read_text(encoding="utf-8")).get("modules", {})
    counted = "".join(f", {package}'s {sum(t.get('upward', {}).values())} upward uses as listed"
                      for package, t in sorted(modules.items()))
    print(f"check-layers OK: {len(graph)} crates, {sum(len(e['deps']) for e in graph.values())} edges, each "
          f"listed and in its layer, and every relinks list the graph's{counted}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
