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
  - nothing depends on a binary crate, a test's dev edge included, but for
    a binary crate's normal edge to another listed in its `exceptions` with
    a reason that starts with INTERIM_EDGE, the marker of the interim;
  - dev edges are otherwise exempt from the layers, but listed;
  - `relinks` is the binary crates that reach a crate by its normal edges,
    and each store crate and each of the dashboard's crates has one.

CI's lint stage also gives this cargo's own reading of the manifests
(`cargo metadata --no-deps`): an edge the two read differently -- a renamed
package, a target-specific, optional or build dependency -- fails it.

    check_layers.py [--repo-root .]
    check_layers.py --metadata FILE|-     the diff against cargo's reading
    check_layers.py --self-test
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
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
# INTERIM(v31b): a binary crate may reach the runtime crate, whose component modules it still calls, by an exception whose reason starts with this; deleted when those modules have moved.
INTERIM_VERSION = "v31b"
INTERIM_EDGE = f"INTERIM({INTERIM_VERSION}):"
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
        table = tomllib.loads((root / TABLE).read_text(encoding="utf-8")).get("crates", {})
    except (OSError, tomllib.TOMLDecodeError) as failed:
        return [f"{TABLE}: {failed}"]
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
                if t["kind"] == "binary" and dep in edges["deps"] and \
                        str(exceptions.get(dep, "")).startswith(INTERIM_EDGE):
                    continue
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

    # A binary crate on another: only by an exception whose reason starts
    # with INTERIM_EDGE; with none, or with a reason not so marked, refused.
    c = dict(crates, **{"bor-bin": manifest("m-bor-bin", ["m-bor", "m-runtime"])})
    marked = f'exceptions = {{ m-runtime = "{INTERIM_EDGE} the modules it calls are there" }}\n'
    interim = table.replace('relinks = ["m-runtime"]', 'relinks = ["m-bor-bin", "m-runtime"]') + '''
[crates.m-bor-bin]
kind = "binary"
component = "bor"
deps = ["m-bor", "m-runtime"]
''' + marked
    expect("a binary crate's edge to another, marked", run(c, interim))
    expect("a binary crate's edge to another with no exception",
           run(c, interim.replace(marked, "")),
           "m-bor-bin -> m-runtime: nothing depends on a binary crate")
    expect("a binary crate's edge to another, its reason not marked",
           run(c, interim.replace(f'"{INTERIM_EDGE} the modules', '"the modules')),
           "m-bor-bin -> m-runtime: nothing depends on a binary crate")

    # A crate with no table, and a table with no crate.
    expect("a crate with no table", run(crates, table.replace("[crates.m-clock]", "[crates.m-gone]")),
           "m-clock: a workspace crate with no table", "m-gone: a table in")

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
    print("check-layers self-test OK: a component on another component, anything on a binary crate, a "
          "binary crate on another but by an exception marked as an interim, an "
          "unlisted edge, a library on a component and an exception with no reason are refused; and the "
          "relink check refuses another binary's edge to a store, a list missing a dependent and a store "
          "with none")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--repo-root", default=".")
    p.add_argument("--metadata", help="cargo metadata --no-deps --format-version 1, a file or - for stdin")
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args()
    if args.self_test:
        return self_test()
    root = pathlib.Path(args.repo_root)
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
    print(f"check-layers OK: {len(graph)} crates, {sum(len(e['deps']) for e in graph.values())} edges, each "
          "listed and in its layer, and every relinks list the graph's")
    return 0


if __name__ == "__main__":
    sys.exit(main())
