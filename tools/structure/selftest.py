"""Each check red on a planted violation."""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

from .baselines import check_baselines
from .interims import check_interims
from .licences import check_licences
from .pins import check_pins
from .shellouts import check_shellouts
from .size import check_size


def self_test() -> int:
    cases, failed = 0, []

    def expect(name: str, cond: bool) -> None:
        nonlocal cases
        cases += 1
        if not cond:
            failed.append(name)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        cfg = {"repository": "open-meridian/x", "roadmap_version": "v31a",
               "interims_register": "tools/interims.tsv", "size_baseline": "tools/size.tsv",
               "pins_allowlist": "tools/pins.txt", "notice": True,
               "licence_scan": ["src/*"], "size_exempt": ["gen/*"],
               "shellouts": {"count": ["src/*.rs"], "skip": ["src/*tests.rs"],
                             "kinds": "tools/kinds.tsv"}}

        def write(path: str, text: str) -> None:
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text, encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", path], check=True)

        a_rs = ('fn pods(m: &M, ns: &str) {{\n    // S9: kubectl get pods\n'
                '    m.run("kubectl", &["get", "pods", "-n", ns]);\n}}\n'
                '// INTERIM({}): the conductor\'s API, then gone\n'
                '#[cfg(test)]\nmod tests {{\n    fn t(m: &M) {{ m.run("helm", &["list"]); }}\n}}\n')
        write("src/a.rs", a_rs.format("v33"))
        write("src/a_tests.rs", 'run("helm", &["list"]);\n')
        write("tools/kinds.tsv", "# kind\treason\nkubectl get pods\tthe pods' state\n")
        write("tools/size.tsv", "# path\tlines\nsrc/big.py\t1600\n")
        write("src/big.py", "x\n" * 1600)
        write("tools/pins.txt", "")
        write("NOTICE", "n\n")
        write("Cargo.toml", '[dependencies]\nc = { git = "https://x/c", rev = "' + "a" * 40 + '" }\n')
        write(".github/workflows/ci.yml", "steps:\n  - uses: actions/checkout@v4\n")
        write("tools/interims.tsv", "")
        check_interims(root, cfg, write=True)
        subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)

        expect("S4 holds on a later marker", check_interims(root, cfg, False) == [])
        expect("S9 holds on a named, listed kind; tests not counted", check_shellouts(root, cfg) == [])
        expect("S5 holds on a SHA and a version", check_pins(root, cfg) == [])
        expect("S2 is quiet at its baseline", check_size(root, cfg) == [])
        expect("S10 holds", check_licences(root, cfg) == [])

        write("src/b.rs", "// INTERIM(v31a): due now\n// INTERIM(v40)\n")
        said: list[str] = []
        found = check_interims(root, cfg, False, warnings=said)
        expect("S4: a due marker fails", any("INTERIM(v31a) is due" in f for f in found))
        expect("S4: a marker with no reason is said", any("names no reason" in f for f in said))
        write("src/b.rs", "// (INTERIM(v31a))\n")
        expect("S4: a marker with no reason is still due at its version",
               any("INTERIM(v31a) is due" in f for f in check_interims(root, cfg, False)))
        expect("S4: a stale register fails", any("is not the markers' register" in f for f in found))
        (root / "src/b.rs").unlink()
        subprocess.run(["git", "-C", str(root), "rm", "-q", "--cached", "src/b.rs"], check=True)
        cfg_files = dict(cfg, interims_register="tools/interims-files.tsv", interims_register_lines=False)
        check_interims(root, cfg_files, write=True)
        expect("S4: a register of files names no line",
               "\tsrc/a.rs\t" in (root / "tools/interims-files.tsv").read_text(encoding="utf-8"))
        write("src/a.rs", "// a line above\n" + a_rs.format("v33"))
        expect("S4: an edit above a marker leaves a register of files as it was",
               check_interims(root, cfg_files, False) == [])
        write("src/a.rs", a_rs.format("v33"))
        (root / "tools/interims-files.tsv").unlink()

        def s9(name: str, text: str, wanted: str) -> None:
            write("src/c.rs", text)
            expect(f"S9: {name}", any(wanted in f for f in check_shellouts(root, cfg)))
            write("src/c.rs", "")

        s9("a call that names no kind fails", 'fn c(m: &M) { m.run("helm", &["list"]); }\n',
           "src/c.rs:1: this call names no kind")
        s9("a kind not listed fails", 'fn c(m: &M) {\n    // S9: helm list\n    m.run("helm", &["list"]);\n}\n',
           "`helm list` is not in tools/kinds.tsv")
        s9("a kind the code does not have fails",
           'fn c(m: &M) {\n    // S9: kubectl get pods\n    m.run("kubectl", &["get", "secrets"]);\n}\n',
           "`kubectl get pods`: pods is in no string")
        s9("a kind named by its singular fails",
           'fn c(m: &M) {\n    // S9: kubectl get pod\n    m.run("kubectl", &["get", "pod"]);\n}\n',
           "write `kubectl get pod` as `kubectl get pods`")
        s9("a helper's call names its kind",
           'fn kube(m: &M, args: &[&str]) -> S { m.run("kubectl", args) }\n'
           'fn c(m: &M) { kube(m, &["get", "secrets"]); }\n', "src/c.rs:2: this call of `kube` names no kind")
        s9("a helper's helper's call names its kind",
           'fn kube(m: &M, args: &[&str]) -> S { m.run("kubectl", args) }\n'
           'fn again(m: &M, args: &[&str]) -> S { kube(m, args) }\n'
           'fn c(m: &M) { again(m, &["get", "secrets"]); }\n', "src/c.rs:3: this call of `again`")
        s9("a helper given the resource names it at its call",
           'fn listed(m: &M, what: &str) -> S { m.run("kubectl", &["get", what, "-o", "json"]) }\n'
           'fn c(m: &M) { listed(m, "secrets"); }\n', "src/c.rs:2: this call of `listed`")
        s9("a closure's call names its kind",
           'fn c(m: &M) {\n    // S9: kubectl get pods\n    let k = |args: &[&str]| m.run("kubectl", args);\n'
           '    k(&["get", "secrets"]);\n}\n', "src/c.rs:4: this call of `k`")
        s9("a tool's name outside a call fails", 'const K: &str = "kubectl";\n', "outside a call")
        write("src/c.rs", 'fn listed(m: &M, what: &str) -> S { m.run("kubectl", &["get", what, "-o", "json"]) }\n'
                          'fn c(m: &M) {\n    // S9: kubectl get pods\n    listed(m, "pods");\n}\n')
        expect("S9: a helper's call that names its kind holds", check_shellouts(root, cfg) == [])
        write("src/c.rs", "")
        write("src/a.rs", "// INTERIM(v33): the conductor's API, then gone\n")
        expect("S9: a kind no longer called fails",
               any("`kubectl get pods` is no longer called" in f for f in check_shellouts(root, cfg)))
        write("src/a.rs", a_rs.format("v33"))
        write("tools/kinds.tsv", "kubectl get pod\tthe pods' state\n")
        expect("S9: a kind listed by its singular fails",
               any("listed as `kubectl get pods`" in f for f in check_shellouts(root, cfg)))
        write("tools/kinds.tsv", "# kind\treason\nkubectl get pods\tthe pods' state\n")

        write("Cargo.toml", '[dependencies]\nc = { git = "https://x/c", branch = "main" }\n'
                            'd = { path = "../d" }\n')
        write(".github/workflows/ci.yml", "steps:\n  - uses: o/a@main\n  - uses: actions/checkout@v4\n"
                                          "    with:\n      repository: o/b\n      ref: main\n")
        write("pyproject.toml", '[project]\ndependencies = ["m @ git+https://x/m@main"]\n')
        found = check_pins(root, cfg)
        expect("S5: a git branch fails", any("[dependencies] c" in f for f in found))
        expect("S5: a sibling checkout fails", any("sibling checkout" in f and "../d" in f for f in found))
        expect("S5: an action at a branch fails", any("uses o/a@main" in f for f in found))
        expect("S5: another repository checked out at a branch fails",
               any("checks out o/b at main" in f for f in found))
        expect("S5: a pyproject git dependency at a branch fails", any("pyproject.toml" in f for f in found))
        write("crates/x/Cargo.toml", '[package]\nname = "x"\n[dependencies]\ny = { path = "../y" }\n')
        write(".github/workflows/sdk.yml",
              "steps:\n  - uses: actions/checkout@v4\n    with:\n"
              "      repository: ${{ github.repository_owner }}/c\n"
              "  - uses: actions/checkout@v4\n    with:\n"
              "      repository: ${{ github.repository_owner }}/s\n"
              "      ref: ${{ steps.sdk.outputs.ref }}\n"
              "  - uses: actions/checkout@v4\n    with:\n"
              "      repository: ${{ github.repository_owner }}/t\n"
              "      ref: ${{ steps.other.outputs.ref }}\n")
        write("tools/sdk.txt", "# the SDK's release\nmain\n")
        cfg_refs = dict(cfg, pins_refs={"steps.sdk.outputs.ref": "tools/sdk.txt"})
        found = check_pins(root, cfg_refs)
        expect("S5: a path inside the repository is a workspace member",
               not any("crates/x/Cargo.toml" in f for f in found))
        expect("S5: the owner's repository checked out at its default branch fails",
               any("checks out open-meridian/c at its default branch" in f for f in found))
        expect("S5: a ref read from a pin file holding a branch fails",
               any("checks out open-meridian/s at main (tools/sdk.txt)" in f for f in found))
        expect("S5: a ref from an expression no pin file names fails",
               any("checks out open-meridian/t at ${{ steps.other.outputs.ref }}" in f for f in found))
        write("tools/sdk.txt", "# the SDK's release\nv0.37.1\n")
        expect("S5: a ref read from a pin file holding a release holds",
               not any("open-meridian/s" in f for f in check_pins(root, cfg_refs)))
        write("crates/x/Cargo.toml", '[package]\nname = "x"\n[dependencies]\ny = { path = "../../../y" }\n')
        expect("S5: a path leaving the repository from a member is a sibling checkout",
               any("crates/x/Cargo.toml" in f and "sibling" in f for f in check_pins(root, cfg_refs)))
        write("crates/x/Cargo.toml", "")
        write(".github/workflows/sdk.yml", "")
        write("tools/pins.txt", "uses o/a@main # INTERIM(v33): o/a has no release yet\n"
                                "checks out o/b # no marker\n")
        found = check_pins(root, cfg)
        expect("S5: a listed exception with its marker is allowed",
               not any("uses o/a@main" in f for f in found))
        expect("S5: a listed exception with no marker fails", any("no `INTERIM" in f for f in found))
        write("Cargo.toml", "")
        write("pyproject.toml", "")
        write(".github/workflows/ci.yml", "")

        write("src/big.py", "x\n" * 1700)
        write("src/new.py", "x\n" * 1501)
        found = check_size(root, cfg)
        expect("S2: a listed file that grew is reported", any("grew from 1600 to 1700" in f for f in found))
        expect("S2: a new file over the limit is reported", any("src/new.py" in f for f in found))
        write("gen/huge.py", "x\n" * 5000)
        expect("S2: a generated file is exempt", not any("gen/huge.py" in f for f in check_size(root, cfg)))

        write("src/copied.py", "# SPDX-License-Identifier: AGPL-3.0-or-later\n")
        expect("S10: an AGPL file in an Apache repository fails",
               any("src/copied.py" in f for f in check_licences(root, cfg)))
        (root / "NOTICE").unlink()
        subprocess.run(["git", "-C", str(root), "rm", "-q", "--cached", "NOTICE"], check=True)
        expect("S10: a missing NOTICE fails", any("NOTICE" in f for f in check_licences(root, cfg)))
        write("NOTICE", "n\n")
        (root / "src/copied.py").unlink()
        subprocess.run(["git", "-C", str(root), "rm", "-q", "--cached", "src/copied.py"], check=True)

        write("Cargo.toml", '[workspace]\nmembers = ["crates/*"]\n'
                            '[workspace.package]\nlicense = "AGPL-3.0-or-later"\n')
        write("crates/core/Cargo.toml", '[package]\nname = "core"\nlicense.workspace = true\n')
        write("crates/kit/Cargo.toml", '[package]\nname = "kit"\nlicense = "Apache-2.0"\n'
                                       '[dev-dependencies]\ncore = { path = "../core" }\n')
        write("crates/kit/src/lib.rs", "pub fn f() {}\n")
        expect("S10: an Apache crate whose dev-dependency is AGPL holds", check_licences(root, cfg) == [])
        write("crates/kit/Cargo.toml", '[package]\nname = "kit"\nlicense = "Apache-2.0"\n'
                                       '[dependencies]\ncore = { path = "../core" }\n')
        expect("S10: an Apache crate depending on an AGPL crate fails",
               any("kit (Apache-2.0) depends on core (AGPL-3.0-or-later)" in f for f in check_licences(root, cfg)))
        write("crates/kit/Cargo.toml", '[package]\nname = "kit"\nlicense = "Apache-2.0"\n')
        write("crates/kit/src/lib.rs", "// SPDX-License-Identifier: AGPL-3.0-or-later\n")
        expect("S10: AGPL text in an Apache crate fails",
               any("crates/kit/src/lib.rs carries a GPL or AGPL licence, in kit" in f
                   for f in check_licences(root, cfg)))
        write("crates/core/src/lib.rs", "// SPDX-License-Identifier: AGPL-3.0-or-later\n")
        write("crates/kit/src/lib.rs", "pub fn f() {}\n")
        expect("S10: AGPL text in an AGPL crate holds", check_licences(root, cfg) == [])
        for path in ("Cargo.toml", "crates/core/Cargo.toml", "crates/kit/Cargo.toml"):
            write(path, "")

        cfg_img = dict(cfg, notices=[{"dockerfile": "Dockerfile", "stage": "runtime",
                                      "files": ["LICENSE", "NOTICE", "kit:/kit/NOTICE"]}])
        write("LICENSE", "l\n")
        write("Dockerfile", "FROM scratch AS kit\nCOPY k /kit/\n"
                            "FROM debian AS runtime\n# COPY LICENSE NOTICE /doc/\n"
                            "COPY --from=kit /kit/x /x\n")
        found = check_licences(root, cfg_img)
        expect("S10: an image that ships no LICENSE fails", any("runtime image ships no LICENSE" in f for f in found))
        expect("S10: a bundled component's NOTICE not shipped fails",
               any("ships no /kit/NOTICE from the kit stage" in f for f in found))
        write("Dockerfile", "FROM scratch AS kit\nCOPY k /kit/\n"
                            "FROM debian AS runtime\nCOPY LICENSE \\\n     NOTICE /doc/\n"
                            "COPY --from=kit /kit/x /kit/NOTICE /x/\n")
        expect("S10: an image shipping its notices holds", check_licences(root, cfg_img) == [])
        write("Dockerfile", "FROM debian\n")
        expect("S10: a stage that is not there fails",
               any("no stage 'runtime'" in f for f in check_licences(root, cfg_img)))
        write("Dockerfile", "")

        env = ["-c", "user.name=t", "-c", "user.email=t@t"]
        write("tools/kinds.tsv", "kubectl get pods\tthe pods' state\nhelm list\t\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "base"], check=True)
        write("tools/more.tsv", "")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "empty"], check=True)
        cfg_new = dict(cfg, size_baseline="tools/new-size.tsv")
        write("tools/new-size.tsv", "src/big.py\t1700\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "start\n\nBaseline-Change: today's figures"], check=True)
        expect("a baseline new on the branch starts at today's figures",
               check_baselines(root, cfg_new, "HEAD~1") == [])
        write("tools/new-size.tsv", "src/big.py\t1800\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "grow\n\nBaseline-Change: grew"], check=True)
        expect("S2: a baseline entry may not rise, trailer or not",
               any("raises src/big.py to 1800" in f for f in check_baselines(root, cfg_new, "HEAD~1")))
        # A file renamed keeps its figure at its new path.
        (root / "lib").mkdir(exist_ok=True)
        subprocess.run(["git", "-C", str(root), "mv", "src/big.py", "lib/big.py"], check=True)
        write("tools/new-size.tsv", "lib/big.py\t1700\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "moved\n\nBaseline-Change: the file moved"], check=True)
        expect("S2: a moved file's row keeps the figure it had",
               check_baselines(root, cfg_new, "HEAD~1") == [])
        write("tools/new-size.tsv", "lib/big.py\t1700\nlib/other.py\t1600\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "another\n\nBaseline-Change: another"], check=True)
        expect("S2: a new row for a file no move made is a rise",
               any("raises lib/other.py to 1600" in f for f in check_baselines(root, cfg_new, "HEAD~1")))
        subprocess.run(["git", "-C", str(root), "mv", "lib/big.py", "src/big.py"], check=True)
        write("tools/new-size.tsv", "src/big.py\t1700\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qam",
                        "back\n\nBaseline-Change: back"], check=True)
        cfg_out = dict(cfg, output_baseline="tools/output.tsv")
        write("tools/output.tsv", "root_help_lines\t50\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "budget\n\nBaseline-Change: today's figures"], check=True)
        write("tools/output.tsv", "root_help_lines\t55\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "longer\n\nBaseline-Change: longer help"], check=True)
        expect("output: a figure of the output budget may not rise, trailer or not",
               any("raises root_help_lines to 55" in f for f in check_baselines(root, cfg_out, "HEAD~1")))
        write("tools/output.tsv", "root_help_lines\t45\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "shorter\n\nBaseline-Change: shorter help"], check=True)
        expect("output: a figure of the output budget may go down",
               check_baselines(root, cfg_out, "HEAD~1") == [])
        write("tools/kinds.tsv", "kubectl get pods\tthe pods' state\nhelm list\t\nhelm history\twhy\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "add a kind"], check=True)
        found = check_baselines(root, cfg, "HEAD~1")
        expect("a baseline changed with no trailer fails", any("no `Baseline-Change:`" in f for f in found))
        expect("S9: a new kind without a trailer naming it fails",
               any("`helm history` is new in tools/kinds.tsv with no" in f for f in found))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "add a kind\n\nBaseline-Change: helm history, the release's revisions"], check=True)
        expect("S9: a new kind with its reason and a trailer naming it holds",
               check_baselines(root, cfg, "HEAD~1") == [])
        write("tools/kinds.tsv", "kubectl get pods\tthe pods' state\nhelm list\t\nhelm history\t\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "add a kind\n\nBaseline-Change: helm history"], check=True)
        found = check_baselines(root, cfg, "HEAD~1")
        expect("S9: a new kind with no reason fails, trailer or not",
               any("`helm history` is new and gives no reason" in f for f in found))
        expect("S9: the number of kinds with no reason may not rise",
               any("2 kinds with no reason, up from 1" in f for f in found))
        write("tools/kinds.tsv", "kubectl get pods\t\nhelm list\t\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "drop a reason\n\nBaseline-Change: kubectl get pods"], check=True)
        expect("S9: a reason taken away counts against the ratchet",
               any("2 kinds with no reason, up from 1" in f for f in check_baselines(root, cfg, "HEAD~1")))
        write("tools/kinds.tsv", "kubectl get pods\tthe pods' state\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "lower it\n\nBaseline-Change: helm list moved to the API"], check=True)
        expect("a kind removed, with its trailer, holds", check_baselines(root, cfg, "HEAD~1") == [])
        expect("a base that is not there fails rather than passing unread",
               any("not a commit here" in f for f in check_baselines(root, cfg, "origin/nowhere")))

        def move(version: str, message: str) -> None:
            write("src/a.rs", a_rs.format(version))
            check_interims(root, cfg, write=True)
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", message], check=True)

        move("v34", "later")
        expect("S4: a marker moved to a later version with no trailer fails",
               any("INTERIM(v33) moved to INTERIM(v34)" in f for f in check_baselines(root, cfg, "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "later\n\nBaseline-Change: the size baseline, lowered"], check=True)
        expect("S4: a trailer that names no INTERIM marker does not cover a move",
               any("moved to INTERIM(v34)" in f for f in check_baselines(root, cfg, "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "later\n\nBaseline-Change: INTERIM(v40) to v41, on the product owner's word"],
                       check=True)
        expect("S4: a trailer naming another marker does not cover a move",
               any("moved to INTERIM(v34)" in f for f in check_baselines(root, cfg, "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "later\n\nBaseline-Change: INTERIM(v33) to v34, on the product owner's word"],
                       check=True)
        expect("S4: a marker moved with its trailer holds", check_baselines(root, cfg, "HEAD~1") == [])
        move("v32", "sooner")
        expect("S4: a marker brought sooner needs no trailer", check_baselines(root, cfg, "HEAD~1") == [])
        write("src/d.rs", "// the stop-gap's end (INTERIM(v40))\n")
        move("v32", "a marker naming no reason")
        expect("S4: the markers naming no reason may not grow in number",
               any("1 INTERIM markers name no reason, up from 0" in f
                   for f in check_baselines(root, cfg, "HEAD~1")))
        write("src/d.rs", "")
        move("v32", "its reason")
        expect("S4: fewer markers naming no reason holds", check_baselines(root, cfg, "HEAD~1") == [])

    for name in failed:
        print(f"FAIL  {name}", file=sys.stderr)
    if failed:
        print(f"code-structure self-test FAILED: {len(failed)} of {cases}", file=sys.stderr)
        return 1
    print(f"code-structure self-test OK: {cases} cases, each check red on its planted violation")
    return 0
