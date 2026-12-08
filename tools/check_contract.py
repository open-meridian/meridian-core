#!/usr/bin/env python3
"""Core's files from meridian-schema are the ones its pin gives, unedited; its
protos are the ones the pinned contract bundle was built with; and the
contract number it declares is the bundle's.

`make check-codegen` generates, at the meridian-schema revision the workspace
links (meridian-pb in Cargo.toml, a full commit SHA), everything core takes
from meridian-schema: the domain bindings, the book's transitions, the data
dictionary, the sidecar's typed operations, the broker's tables, each
refusal reason's status, the bus's tables, the contract's constants, core's
tools, and the chart's database logins and Kubernetes roles (meridian-schema's
generators, run on its contract bundle and boundaries/ alone), the bundle
itself, and the descriptor set of core's protos built by the buf the bundle's
manifest names.
This holds the repository to that fresh generation, and fails when:

  - a generated file differs from the fresh generation or is missing;
  - deploy/contract/ is not exactly the bundle's manifest (contract.json) and
    the files it lists, less the one named in LEFT_OUT, which no core reader
    uses; or any of them differs from the pin's copy or from the digest the
    manifest gives it;
  - a proto in proto/ is built into a descriptor that differs from the digest
    the bundle was built with, or proto/ and the bundle's list of core's
    protos differ;
  - CONTRACT_CURRENT in crates/bus/src/constants.rs, the generated constant
    the sidecar declares, is not the bundle's contract number;
  - the buf image Dockerfile.codegen builds the descriptors with is not the
    one the manifest names.

Each failure names its file. With --write, the generated files and
deploy/contract/ are written from the fresh generation instead (make codegen).

Usage:  python3 tools/check_contract.py --schema <dir> [--write] | --self-test
Exit:   0 unedited, 1 a file differs or does not match the bundle, 2 usage
"""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import pathlib
import re
import shutil
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
# Each generated file here, and its name in the fresh generation.
GENERATED = {
    "crates/domain/src/v1.rs": "v1.rs",
    "crates/bor/src/transitions.rs": "transitions.rs",
    "crates/dashboard-admin/src/tools/fields.json": "fields.json",
    "crates/sidecar/src/operations.rs": "operations.rs",
    "crates/grants/src/broker_tables.rs": "broker_tables.rs",
    "crates/sidecar/src/refusals.rs": "refusals.rs",
    "crates/bus/src/bus_tables.rs": "bus_tables.rs",
    "crates/bus/src/constants.rs": "constants.rs",
    "crates/dashboard-admin/src/tools/core_tools.rs": "core_tools.rs",
    "deploy/chart/files/database-logins.json": "database-logins.json",
    "deploy/chart/files/kubernetes-roles.json": "kubernetes-roles.json",
}
VENDORED = "deploy/contract"
# The bundle as the pin gives it, in the fresh generation.
FRESH_CONTRACT = "contract"
MANIFEST = "contract.json"
# The bundle's files core does not take. proto-comments.json repeats the
# protos' comments, which no core reader or check uses; the generator reads
# it at the pin.
LEFT_OUT = ("proto-comments.json",)
# The boundaries/ files deploy/contract/ holds beside the bundle: none, since
# the broker's tables are generated (crates/grants/src/broker_tables.rs).
BOUNDARIES = ()
# Core's protos built by the pinned buf, in the fresh generation.
FRESH_DESCRIPTORS = "core/descriptors.binpb"
PROTO = "proto"
# The contract number core declares: the generated constant the sidecar reads.
DECLARED = "crates/bus/src/constants.rs"
DECLARED_LINE = re.compile(r"^pub const CONTRACT_CURRENT: u32 = (\d+);$", re.M)
DOCKERFILE = "Dockerfile.codegen"
BUF_LINE = re.compile(r"^FROM (\S+) AS descriptors$", re.M)
FIX = "Run 'make codegen' and commit the result. Never edit a generated or vendored file by hand."
FIX_BUNDLE = ("A proto or contract number that differs from the bundle's needs a bundle built from it "
              "in meridian-schema, and meridian-pb's rev in Cargo.toml moved to it.")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def varint(data: bytes, at: int) -> tuple[int, int]:
    value, shift = 0, 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, at
        shift += 7


def fields(data: bytes):
    at = 0
    while at < len(data):
        tag, at = varint(data, at)
        number, wire = tag >> 3, tag & 7
        if wire == 0:
            value, at = varint(data, at)
        elif wire == 2:
            length, at = varint(data, at)
            value, at = data[at:at + length], at + length
        elif wire == 1:
            value, at = data[at:at + 8], at + 8
        elif wire == 5:
            value, at = data[at:at + 4], at + 4
        else:
            raise ValueError(f"wire type {wire}")
        yield number, wire, value


def file_descriptors(descriptors: bytes) -> dict[str, bytes]:
    """Each FileDescriptorProto in a FileDescriptorSet, by its file name."""
    out = {}
    for number, wire, value in fields(descriptors):
        if number == 1 and wire == 2:
            name = next((v.decode("utf-8") for n, w, v in fields(value) if n == 1 and w == 2), "")
            out[name] = value
    return out


def files_under(root: pathlib.Path) -> set[str]:
    return {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()} if root.is_dir() else set()


def read_manifest(path: pathlib.Path) -> dict | str:
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        return f"no readable manifest ({error})"
    if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), dict) \
            or not isinstance(manifest.get("boundaries"), dict):
        return "the manifest is not an object with files and boundaries"
    return manifest


def vendored_set(manifest: dict) -> dict[str, str]:
    """What deploy/contract/ holds, each path there and its path in the fresh
    generation: the manifest, the files it lists less LEFT_OUT, and BOUNDARIES."""
    out = {MANIFEST: f"{FRESH_CONTRACT}/{MANIFEST}"}
    out |= {name: f"{FRESH_CONTRACT}/{name}" for name in manifest["files"] if name not in LEFT_OUT}
    out |= {f"boundaries/{name}": f"{FRESH_CONTRACT}/boundaries/{name}" for name in BOUNDARIES}
    return out


def differs(ours: pathlib.Path, theirs: pathlib.Path, name: str) -> list[str]:
    if not theirs.is_file():
        return [f"{name}: the generation at the pin wrote no such file"]
    if not ours.is_file():
        return [f"{name} is missing"]
    if ours.read_bytes() == theirs.read_bytes():
        return []
    return [f"{name} is stale or hand-edited: it differs from the generation at the pin"]


def shown(ours: pathlib.Path, theirs: pathlib.Path) -> list[str]:
    """The first lines of a text file's difference, as the reader sees it."""
    try:
        a = ours.read_text(encoding="utf-8").splitlines()
        b = theirs.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return []
    return list(difflib.unified_diff(a, b, "here", "at the pin", n=1, lineterm=""))[:40]


def problems(fresh: pathlib.Path, root: pathlib.Path) -> tuple[list[str], list[str], list[str]]:
    """(files that differ from the pin, what differs from the bundle, a diff to show)."""
    stale, bundle, diff = [], [], []

    def compare(ours: pathlib.Path, theirs: pathlib.Path, name: str) -> None:
        found = differs(ours, theirs, name)
        stale.extend(found)
        if found and not diff and ours.is_file() and theirs.is_file():
            diff.extend(shown(ours, theirs))

    for ours, theirs in GENERATED.items():
        compare(root / ours, fresh / theirs, ours)

    manifest = read_manifest(fresh / FRESH_CONTRACT / MANIFEST)
    if isinstance(manifest, str):
        return stale + [f"{FRESH_CONTRACT}/{MANIFEST} at the pin: {manifest}"], bundle, diff
    want = vendored_set(manifest)
    here = root / VENDORED
    for rel, theirs in sorted(want.items()):
        compare(here / rel, fresh / theirs, f"{VENDORED}/{rel}")
    for rel in sorted(files_under(here) - set(want)):
        why = ("no core reader uses it, so deploy/contract/ leaves it out" if rel in LEFT_OUT
               else "the bundle's manifest at the pin does not list it")
        stale.append(f"{VENDORED}/{rel} is not the bundle's: {why}")
    digests = {**manifest["files"], **{f"boundaries/{k}": v for k, v in manifest["boundaries"].items()}}
    for rel in sorted(want):
        path = here / rel
        if rel != MANIFEST and path.is_file() and sha(path.read_bytes()) != digests.get(rel):
            stale.append(f"{VENDORED}/{rel} differs from its digest in the bundle's manifest")

    built = manifest.get("protos", {}).get("core", {})
    try:
        described = file_descriptors((fresh / FRESH_DESCRIPTORS).read_bytes())
    except (OSError, ValueError, IndexError) as error:
        described = {}
        bundle.append(f"{FRESH_DESCRIPTORS}: core's protos were not built into a descriptor set ({error})")
    protos = {p.relative_to(root / PROTO).as_posix() for p in (root / PROTO).rglob("*.proto")}
    for name in sorted(protos & set(built)):
        if name in described and sha(described[name]) != built[name]:
            bundle.append(f"{PROTO}/{name}: its descriptor differs from the one the bundle at the pin "
                          "was built with")
        elif name not in described and described:
            bundle.append(f"{PROTO}/{name} was not built into the descriptor set")
    for name in sorted(protos - set(built)):
        bundle.append(f"{PROTO}/{name} is not in the bundle at the pin")
    for name in sorted(set(built) - protos):
        bundle.append(f"{PROTO}/{name} is in the bundle at the pin and missing here")

    number = manifest.get("contract")
    try:
        declared = DECLARED_LINE.findall((root / DECLARED).read_text(encoding="utf-8"))
    except OSError:
        declared = []
    if not isinstance(number, int) or isinstance(number, bool):
        bundle.append(f"{FRESH_CONTRACT}/{MANIFEST} at the pin: the contract number is not a whole number")
    elif len(declared) != 1:
        bundle.append(f"{DECLARED}: no one line pub const CONTRACT_CURRENT: u32 = <n>;")
    elif int(declared[0]) != number:
        bundle.append(f"{DECLARED}: CONTRACT_CURRENT is {declared[0]}, the bundle's contract is {number}")

    try:
        images = BUF_LINE.findall((root / DOCKERFILE).read_text(encoding="utf-8"))
    except OSError:
        images = []
    if images != [manifest.get("buf")]:
        bundle.append(f"{DOCKERFILE}: the descriptors stage's buf {images} is not the bundle's "
                      f"{manifest.get('buf')!r}")
    return stale, bundle, diff


def write(fresh: pathlib.Path, root: pathlib.Path) -> list[str]:
    """The generated files and deploy/contract/ from the fresh generation."""
    manifest = read_manifest(fresh / FRESH_CONTRACT / MANIFEST)
    if isinstance(manifest, str):
        return [f"{FRESH_CONTRACT}/{MANIFEST} at the pin: {manifest}"]
    sources = {ours: fresh / theirs for ours, theirs in GENERATED.items()}
    sources |= {f"{VENDORED}/{rel}": fresh / theirs for rel, theirs in vendored_set(manifest).items()}
    missing = [f"{name}: the generation at the pin wrote no such file"
               for name, source in sources.items() if not source.is_file()]
    if missing:
        return missing
    shutil.rmtree(root / VENDORED, ignore_errors=True)
    for name, source in sources.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, root / name)
    return []


# ── The self-test ──────────────────────────────────────────────────────────

def _varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def _field(number: int, data: bytes) -> bytes:
    return _varint(number << 3 | 2) + _varint(len(data)) + data


def _descriptor(name: str, package: str) -> bytes:
    return _field(1, name.encode()) + _field(2, package.encode())


def _descriptors(files: dict[str, str]) -> bytes:
    return b"".join(_field(1, _descriptor(name, package)) for name, package in files.items())


BUF = "bufbuild/buf:1.0.0@sha256:" + "0" * 64
CORE_PROTOS = {"meridian/v1/book.proto": "meridian.v1", "meridian/v1/lake.proto": "meridian.v1"}


def _write(root: pathlib.Path, files: dict[str, bytes | str]) -> None:
    for rel, data in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data if isinstance(data, bytes) else data.encode("utf-8"))


def _clean(scratch: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path]:
    """A fresh generation, and a repository written from it by --write."""
    fresh, root = scratch / "fresh", scratch / "root"
    contract = {"topics.json": '{"rows": []}\n', "components.json": '{"rows": []}\n',
                "descriptors.binpb": b"\x0a\x00", "proto-comments.json": '{"rows": []}\n'}
    boundaries = {"operations.json": '{"operations": []}\n', "roles.json": '{"roles": []}\n',
                  "suites.json": "{}\n"}
    descriptors = {**CORE_PROTOS, "meridian/plugin/v1/sidecar.proto": "meridian.plugin.v1"}
    manifest = {"contract": 30, "bundle": 1, "buf": BUF,
                "files": {name: sha(data if isinstance(data, bytes) else data.encode())
                          for name, data in contract.items()},
                "boundaries": {name: sha(data.encode()) for name, data in boundaries.items()},
                "protos": {"core": {name: sha(_descriptor(name, package))
                                    for name, package in CORE_PROTOS.items()}}}
    _write(fresh, {**{name: f"{name}\n" for name in GENERATED.values()},
                   GENERATED[DECLARED]: "/// The contract.\npub const CONTRACT_CURRENT: u32 = 30;\n",
                   **{f"{FRESH_CONTRACT}/{k}": v for k, v in contract.items()},
                   f"{FRESH_CONTRACT}/{MANIFEST}": json.dumps(manifest, indent=1) + "\n",
                   **{f"{FRESH_CONTRACT}/boundaries/{k}": v for k, v in boundaries.items()
                      if k in BOUNDARIES},
                   FRESH_DESCRIPTORS: _descriptors(descriptors)})
    _write(root, {DOCKERFILE: f"FROM {BUF} AS descriptors\nRUN buf build\n",
                  **{f"{PROTO}/{name}": "syntax = \"proto3\";\n" for name in CORE_PROTOS}})
    if write(fresh, root):
        raise AssertionError("the clean generation does not write")
    return fresh, root


def self_test() -> int:
    failures: list[str] = []
    with tempfile.TemporaryDirectory() as scratch:
        fresh, root = _clean(pathlib.Path(scratch))
        stale, bundle, _ = problems(fresh, root)
        if stale or bundle:
            failures.append(f"the clean tree fails: {stale + bundle}")
        if (root / VENDORED / LEFT_OUT[0]).exists():
            failures.append(f"--write wrote {LEFT_OUT[0]} into {VENDORED}")
        if (root / VENDORED / "boundaries").exists():
            failures.append(f"--write wrote boundaries/ into {VENDORED}")

    def put(path: str, data: str | None, fresh_side: bool = False):
        def plant(fresh: pathlib.Path, root: pathlib.Path) -> None:
            target = (fresh if fresh_side else root) / path
            if data is None:
                target.unlink()
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(data, encoding="utf-8")
        return plant

    def one_byte(path: str):
        def plant(fresh: pathlib.Path, root: pathlib.Path) -> None:
            target = root / path
            data = bytearray(target.read_bytes())
            data[0] ^= 1
            target.write_bytes(bytes(data))
        return plant

    def both(path: str, data: str):
        """The same edit at the pin and here: the copies agree, the manifest does not."""
        def plant(fresh: pathlib.Path, root: pathlib.Path) -> None:
            put(path, data)(fresh, root)
            (fresh / FRESH_CONTRACT / path.removeprefix(VENDORED + "/")).write_text(data, encoding="utf-8")
        return plant

    def generated(path: str, data: str):
        """The same edit in the fresh generation and here: the file is a fresh
        generation, so only what it declares can fail."""
        def plant(fresh: pathlib.Path, root: pathlib.Path) -> None:
            put(path, data)(fresh, root)
            put(GENERATED[path], data, True)(fresh, root)
        return plant

    def renamed_field(fresh: pathlib.Path, root: pathlib.Path) -> None:
        files = {**CORE_PROTOS, "meridian/v1/book.proto": "meridian.v1.renamed"}
        (fresh / FRESH_DESCRIPTORS).write_bytes(_descriptors(files))

    def manifest(change):
        def plant(fresh: pathlib.Path, root: pathlib.Path) -> None:
            for copy in (fresh / FRESH_CONTRACT / MANIFEST, root / VENDORED / MANIFEST):
                document = json.loads(copy.read_text(encoding="utf-8"))
                change(document)
                copy.write_text(json.dumps(document, indent=1) + "\n", encoding="utf-8")
        return plant

    operations_rs = "crates/sidecar/src/operations.rs"
    broker_tables_rs = "crates/grants/src/broker_tables.rs"
    refusals_rs = "crates/sidecar/src/refusals.rs"
    bus_tables_rs = "crates/bus/src/bus_tables.rs"
    constants_rs = "crates/bus/src/constants.rs"
    core_tools_rs = "crates/dashboard-admin/src/tools/core_tools.rs"
    database_logins = "deploy/chart/files/database-logins.json"
    kubernetes_roles = "deploy/chart/files/kubernetes-roles.json"
    cases = [
        ("one byte of the typed operations", one_byte(operations_rs), operations_rs),
        ("the typed operations missing", put(operations_rs, None), operations_rs),
        ("a generation that wrote no typed operations", put("operations.rs", None, True), operations_rs),
        ("one byte of the broker's tables", one_byte(broker_tables_rs), broker_tables_rs),
        ("one byte of the refusals' statuses", one_byte(refusals_rs), refusals_rs),
        ("one byte of the bus's tables", one_byte(bus_tables_rs), bus_tables_rs),
        ("one byte of the contract's constants", one_byte(constants_rs), constants_rs),
        ("one byte of core's tools", one_byte(core_tools_rs), core_tools_rs),
        ("one byte of the database logins", one_byte(database_logins), database_logins),
        ("one byte of the Kubernetes roles", one_byte(kubernetes_roles), kubernetes_roles),
        ("one byte of the domain bindings", one_byte("crates/domain/src/v1.rs"), "crates/domain/src/v1.rs"),
        ("one byte of a vendored bundle file", one_byte(f"{VENDORED}/topics.json"),
         f"{VENDORED}/topics.json"),
        ("one byte of the vendored manifest", one_byte(f"{VENDORED}/{MANIFEST}"), f"{VENDORED}/{MANIFEST}"),
        ("a vendored bundle file missing", put(f"{VENDORED}/components.json", None),
         f"{VENDORED}/components.json"),
        ("a file the manifest does not list", put(f"{VENDORED}/notes.json", "{}\n"), f"{VENDORED}/notes.json"),
        ("the file left out, vendored", put(f"{VENDORED}/{LEFT_OUT[0]}", '{"rows": []}\n'),
         f"{VENDORED}/{LEFT_OUT[0]}"),
        ("a file at the old boundaries/ path", put(f"{VENDORED}/boundaries/roles.json", '{"roles": []}\n'),
         f"{VENDORED}/boundaries/roles.json"),
        ("a bundle file the manifest's digest does not give",
         both(f"{VENDORED}/topics.json", '{"rows": [1]}\n'), f"{VENDORED}/topics.json"),
        ("a core proto whose descriptor differs (a renamed field)", renamed_field,
         f"{PROTO}/meridian/v1/book.proto"),
        ("a core proto the bundle was not built with", put(f"{PROTO}/meridian/v1/extra.proto", "x\n"),
         f"{PROTO}/meridian/v1/extra.proto"),
        ("a bundle proto missing here", put(f"{PROTO}/meridian/v1/lake.proto", None),
         f"{PROTO}/meridian/v1/lake.proto"),
        ("a declared contract above the bundle's",
         generated(DECLARED, "pub const CONTRACT_CURRENT: u32 = 31;\n"), DECLARED),
        ("a declared contract below the bundle's",
         generated(DECLARED, "pub const CONTRACT_CURRENT: u32 = 29;\n"), DECLARED),
        ("no declared contract", generated(DECLARED, "pub const CURRENT: u32 = 30;\n"), DECLARED),
        ("a buf the manifest does not name",
         put(DOCKERFILE, "FROM bufbuild/buf:1.0.1@sha256:" + "1" * 64 + " AS descriptors\n"), DOCKERFILE),
        ("a manifest naming another buf", manifest(lambda m: m.update(buf="bufbuild/buf:2.0.0")), DOCKERFILE),
    ]
    for label, plant, named in cases:
        with tempfile.TemporaryDirectory() as scratch:
            fresh, root = _clean(pathlib.Path(scratch))
            plant(fresh, root)
            stale, bundle, _ = problems(fresh, root)
            if not any(line.startswith(named) for line in stale + bundle):
                failures.append(f"{label} passes, or fails without naming {named}: {stale + bundle}")

    if failures:
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        print(f"check-contract self-test FAILED: {len(failures)}", file=sys.stderr)
        return 1
    print(f"check-contract self-test OK: the clean tree passes, {len(cases)} planted edits each fail "
          "naming their file")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Hold core's generated and vendored files, its protos and its declared contract "
                    "number to meridian-schema at the workspace's pin.")
    parser.add_argument("--schema", help="the fresh generation at the pin (make check-codegen's scratch)")
    parser.add_argument("--write", action="store_true", help="write the tree from it instead (make codegen)")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    if not args.schema:
        parser.error("name the fresh generation: --schema <dir>")
    fresh = pathlib.Path(args.schema)
    if args.write:
        missing = write(fresh, ROOT)
        for line in missing:
            print(f"codegen FAILED: {line}", file=sys.stderr)
        if not missing:
            print("codegen: wrote " + ", ".join(GENERATED) + f" and {VENDORED}/")
        return 1 if missing else 0
    stale, bundle, diff = problems(fresh, ROOT)
    if stale or bundle:
        print("check-codegen FAILED: not meridian-schema at the pin:", file=sys.stderr)
        for line in stale + bundle:
            print(f"  {line}", file=sys.stderr)
        if diff:
            print("\n".join(diff), file=sys.stderr)
        print(file=sys.stderr)
        if stale:
            print(FIX, file=sys.stderr)
        if bundle:
            print(FIX_BUNDLE, file=sys.stderr)
        return 1
    print("check-codegen OK: " + ", ".join(GENERATED) + f" and {VENDORED}/ are a fresh generation at the "
          "schema pin; core's protos are the ones the bundle was built with, and CONTRACT_CURRENT is "
          "its contract")
    return 0


if __name__ == "__main__":
    sys.exit(main())
