"""Each check red on a planted violation."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

from .baselines import check_baselines
from .blocking import check_blocking
from .failing_first import branch_of, check_failing_first, queue_branch
from .interims import check_interims
from .licences import check_licences
from .pins import check_pins
from .quarantine import check_quarantine
from .shellouts import check_shellouts
from .size import check_size
from .transactions import check_transactions
from .conformance import check_conformance
from .hand_on import NAMES, check_hand_on, check_sender_rows
from .write_paths import check_write_paths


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

        # Every published image listed, each with notices generated in its build.
        write("publish.yaml", "IMAGE: ghcr.io/open-meridian/meridian-runtime\n"
                              "  BACKUP: ghcr.io/open-meridian/meridian-backup\n")
        write("gen.sh", "")
        made = "COPY --from=notices /n/NOTICES /doc/\n"
        write("Dockerfile", "FROM debian AS build\nFROM build AS notices\nCOPY gen.sh /\nRUN /gen.sh /n/NOTICES\n"
                            "FROM debian AS runtime\nCOPY LICENSE NOTICE /doc/\n" + made
                            + "FROM scratch AS harness\nCOPY LICENSE NOTICE /doc/\n")
        entry = {"image": "meridian-runtime", "dockerfile": "Dockerfile", "stage": "runtime",
                 "files": ["LICENSE", "NOTICE", "notices:/n/NOTICES"], "generated": "notices:/n/NOTICES"}
        cfg_pub = dict(cfg, notices=[entry], notices_published="publish.yaml",
                       notices_generators=["gen.sh"])
        expect("S10: an image publish names with no notices entry fails",
               any("publishes meridian-backup, and no [[notices]] entry" in f for f in check_licences(root, cfg_pub)))
        harness = {"image": "meridian-backup", "dockerfile": "Dockerfile", "stage": "harness",
                   "files": ["LICENSE", "NOTICE"]}
        cfg_pub["notices"] = [entry, harness]
        expect("S10: every published image with generated notices holds", check_licences(root, cfg_pub) == [])
        cfg_pub["notices"] = [dict(entry, generated=None), harness]
        expect("S10: an image on a base with no generated notices fails",
               any("built on debian, and its entry names no generated" in f for f in check_licences(root, cfg_pub)))
        cfg_pub["notices"] = [entry, harness]
        write("Dockerfile", "FROM debian AS notices\nCOPY n /n/\n"
                            "FROM debian AS runtime\nCOPY LICENSE NOTICE /doc/\n" + made)
        expect("S10: notices from a stage that runs no generator fail",
               any("runs no generator" in f for f in check_licences(root, cfg_pub)))
        write("NOTICES", "written by hand\n")
        expect("S10: a notices file kept in the repository fails",
               any("NOTICES is in the repository" in f for f in check_licences(root, cfg_pub)))
        write("NOTICES", "")
        subprocess.run(["git", "-C", str(root), "rm", "-q", "--cached", "NOTICES"], check=True)

        # The extra files' crate versions, the chart's copies, the one licence list.
        write("Cargo.lock", '[[package]]\nname = "aws-lc-rs"\nversion = "1.18.1"\n')
        write("extra.tsv", "# crate\tversion\tfile\twhat\naws-lc-rs\t1.18.0\tgen.sh\tits NOTICE\n")
        write("chart/LICENSE", "l\n")
        write("chart/NOTICE", "an old notice\n")
        write("deny.toml", '[licenses]\nallow = ["MIT", "ISC"]\n')
        write("about.toml", 'accepted = ["MIT"]\n')
        cfg_more = dict(cfg, notices_extra="extra.tsv", notices_chart="chart",
                        licence_lists=["deny.toml:licenses.allow", "about.toml:accepted"])
        found = check_licences(root, cfg_more)
        expect("S10: an extra file for a crate version the lock does not hold fails",
               any("names aws-lc-rs 1.18.0, which Cargo.lock does not hold" in f for f in found))
        expect("S10: a chart NOTICE that is not the repository's fails",
               any("chart/NOTICE is not the repository's NOTICE" in f for f in found))
        expect("S10: an allow-list and an accepted list that differ fail",
               any("about.toml:accepted (ISC differ)" in f for f in found))
        write("extra.tsv", "aws-lc-rs\t1.18.1\tgen.sh\tits NOTICE\n")
        write("chart/NOTICE", "n\n")
        write("about.toml", 'accepted = ["ISC", "MIT"]\n')
        expect("S10: extra files, the chart's copies and one licence list hold",
               check_licences(root, cfg_more) == [])
        for path in ("Dockerfile", "publish.yaml", "Cargo.lock", "extra.tsv", "deny.toml", "about.toml"):
            write(path, "")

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

        # S2 per change, each change on a branch of its own off `trunk`.
        subprocess.run(["git", "-C", str(root), "checkout", "-q", "-b", "trunk"], check=True)
        write("src/big.py", "x\n" * 1600)
        write("tools/size.tsv", "# path\tlines\nsrc/big.py\t1600\n")
        write("proto/c.proto", "x\n" * 1600)
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "trunk"], check=True)
        interim = {"path": "proto/c.proto", "lines": 1600, "why": "INTERIM(v40): split at the next revision"}
        held = dict(cfg, size_interim=[interim])

        def change(files: dict[str, str], message: str) -> None:
            subprocess.run(["git", "-C", str(root), "checkout", "-q", "-B", "change", "trunk"], check=True)
            for path, text in files.items():
                write(path, text)
            subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", message], check=True)

        change({"src/small.py": "x\n"}, "a small change")
        expect("S2 is quiet on a change that grows nothing over the limit",
               check_size(root, held, "trunk")[0] == [])
        change({"src/big.py": "x\n" * 1601}, "grow it")
        expect("S2: a listed file that grew with no trailer fails",
               any("grew from 1600 to 1601" in f for f in check_size(root, held, "trunk")[0]))
        change({"src/big.py": "x\n" * 1601}, "grow it\n\nSize-Exception: src/big.py: one more case")
        expect("S2: a listed file that grew with a trailer naming it holds",
               check_size(root, held, "trunk")[0] == [])
        expect("S2: a row the file has passed is noted",
               any("its row is 1600" in n for n in check_size(root, held, "trunk")[1]))
        change({"src/big.py": "x\n" * 1601, "src/other.py": "x\n"},
               "grow it\n\nSize-Exception: src/other.py: not the file that grew")
        found = check_size(root, held, "trunk")[0]
        expect("S2: a trailer naming another file does not cover a growth",
               any("grew from 1600 to 1601" in f for f in found))
        expect("S2: a trailer naming an unlisted file fails", any("names src/other.py" in f for f in found))
        change({"src/big.py": "x\n" * 1601}, "grow it\n\nSize-Exception: src/big.py grows by one")
        expect("S2: a trailer in another form fails",
               any("is not `Size-Exception: <path>: <reason>`" in f for f in check_size(root, held, "trunk")[0]))
        change({"src/new.py": "x\n" * 1501}, "a new file\n\nSize-Exception: src/new.py: big")
        expect("S2: a new file over the limit fails, trailer or not",
               any("src/new.py has 1501 lines" in f and "is new" in f for f in check_size(root, held, "trunk")[0]))
        change({"src/a_tests.rs": "x\n" * 1501}, "cross it\n\nSize-Exception: src/a_tests.rs: crossed")
        expect("S2: a file crossing the limit has no trailer route",
               any("had 1 at the merge base" in f for f in check_size(root, held, "trunk")[0]))
        change({"gen/huge.py": "x\n" * 5000}, "generated")
        expect("S2: a generated file is exempt", check_size(root, held, "trunk")[0] == [])
        subprocess.run(["git", "-C", str(root), "mv", "src/big.py", "lib/big.py"], check=True)
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "moved"], check=True)
        expect("S2: a renamed listed file is no new file", not any(
            "lib/big.py" in f and "is new" in f for f in check_size(root, held, "trunk")[0]))
        expect("S2: a base that is not there fails rather than passing unread",
               any("not a commit here" in f for f in check_size(root, held, "origin/nowhere")[0]))
        change({"proto/c.proto": "x\n" * 1601}, "grow the held file")
        expect("S2: a file size_interim holds may not grow",
               any("proto/c.proto has 1601 lines, and size_interim holds it at 1600" in f
                   for f in check_size(root, held, "trunk")[0]))
        change({"proto/c.proto": "x\n" * 1601}, "grow it\n\nSize-Exception: proto/c.proto: one more message")
        found = check_size(root, held, "trunk")[0]
        expect("S2: a file size_interim holds may not grow with a trailer either",
               any("size_interim holds it at 1600" in f for f in found)
               and any("names proto/c.proto, which has no row" in f for f in found))
        change({"src/small.py": "x\n"}, "a small change")
        expect("S2: a file size_interim holds is quiet at its lines", check_size(root, held, "trunk")[0] == [])
        bare = dict(cfg, size_interim=[dict(interim, why="split at the next revision")])
        expect("S2: a size_interim entry with no INTERIM marker fails",
               any("names no `INTERIM(vNN): reason`" in f for f in check_size(root, bare, "trunk")[0]))
        change({"proto/c.proto": "x\n" * 1500}, "split it")
        expect("S2: a size_interim entry whose file is at the limit is stale",
               any("at or under 1500: remove its entry" in f for f in check_size(root, held, "trunk")[0]))
        change({"proto/c.proto": "x\n" * 1550}, "shrink it")
        expect("S2: a size_interim entry follows its file down",
               any("lower its entry to 1550" in f for f in check_size(root, held, "trunk")[0]))

        # S2's exemptions and stop-gaps change in the open, as a baseline does.
        def configured(text: str, message: str) -> dict:
            write("tools/code-structure.toml", text)
            subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", message], check=True)
            return dict(cfg, **tomllib.loads(text))

        entry = '{ path = "proto/c.proto", lines = 1600, why = "INTERIM(v40): split at the next revision" }'
        change({"src/small.py": "y\n"}, "off trunk")
        configured(f'size_exempt = ["gen/*"]\nsize_interim = [\n  {entry},\n]\n',
                   "the held file\n\nBaseline-Change: proto/c.proto, until the next revision")
        expect("S2: a size_interim entry named in a trailer holds", check_baselines(root, held, "HEAD~1") == [])
        second = configured(f'size_exempt = ["gen/*"]\nsize_interim = [\n  {entry},\n'
                            '  { path = "src/big.py", lines = 1601, why = "INTERIM(v40): later" },\n]\n',
                            "a second one")
        found = check_baselines(root, second, "HEAD~1")
        expect("S2: a second size_interim entry with no trailer fails",
               any("size_interim changed with no `Baseline-Change:`" in f for f in found))
        expect("S2: a new size_interim entry not named in a trailer fails",
               any("src/big.py is new in tools/code-structure.toml's size_interim" in f for f in found))
        raised = configured(f'size_exempt = ["gen/*"]\nsize_interim = [\n  {entry.replace("1600", "1700")},\n]\n',
                            "raise it\n\nBaseline-Change: proto/c.proto grew")
        expect("S2: a size_interim entry may not rise, trailer or not",
               any("size_interim raises proto/c.proto to 1700" in f for f in check_baselines(root, raised, "HEAD~1")))
        exempt = configured(f'size_exempt = ["gen/*", "src/*"]\nsize_interim = [\n  {entry},\n]\n',
                            "exempt the sources")
        found = check_baselines(root, exempt, "HEAD~1")
        expect("S2: a size_exempt glob added with no trailer fails",
               any("size_exempt changed with no `Baseline-Change:`" in f for f in found))
        expect("S2: a new size_exempt glob not named in a trailer fails",
               any("src/* is new in tools/code-structure.toml's size_exempt" in f for f in found))
        runner = configured(f'size_exempt = ["gen/*"]\nsize_interim = [\n  {entry},\n]\n'
                            'ignored_run_by = ["later"]\n', "a runner")
        expect("S7: a target joining ignored_run_by with no trailer naming it fails",
               any("S7: later is new in tools/code-structure.toml's ignored_run_by" in f
                   for f in check_baselines(root, runner, "HEAD~1")))

        # S7: a fix names the test that failed first.
        test_file = "src/a_tests.rs"
        change({test_file: "fn keeps_the_fill() {}\n"}, "fix\n\nFailing-First: src/a_tests.rs::keeps_the_fill")
        expect("S7: a fix naming its test, in a file it touches, holds",
               check_failing_first(root, "trunk", "fix-the-fill") == [])
        change({"src/c.rs": "// c\n"}, "fix, no line")
        expect("S7: a fix with no Failing-First line fails",
               any("is a fix" in f for f in check_failing_first(root, "trunk", "fix-the-fill")))
        # The queue's run: its pull request's branch read from its ref, by a
        # stand-in gh that knows pull request 7 alone.
        stand_in = root / ".bin"
        stand_in.mkdir()
        (stand_in / "gh").write_text('#!/bin/sh\ncase "$*" in "api repos/o/x/pulls/7 "*) echo fix-the-fill ;;\n'
                                     '  *) echo "HTTP 404: Not Found" >&2; exit 1 ;; esac\n', encoding="utf-8")
        (stand_in / "gh").chmod(0o755)
        path_was = os.environ["PATH"]
        os.environ["PATH"] = f"{stand_in}{os.pathsep}{path_was}"
        try:
            queue = "refs/heads/gh-readonly-queue/main/pr-{}-" + "a" * 40
            branch, _ = queue_branch("o/x", queue.format(7))
            expect("S7: a merge queue's run reads its pull request's branch from its ref", branch == "fix-the-fill")
            expect("S7: a merge queue's run of a fix with no line fails, as its pull request's run does",
                   any("fix-the-fill is a fix" in f
                       for f in check_failing_first(root, "trunk", branch_of(root, branch))))
            branch, said = queue_branch("o/x", queue.format(8))
            expect("S7: a queue's pull request that cannot be read is said, never passed unread",
                   branch is None and "pull request 8 of o/x could not be read: HTTP 404" in said)
            expect("S7: a ref that is no queue's names no branch", queue_branch("o/x", "refs/heads/main")[0] is None)
        finally:
            os.environ["PATH"] = path_was
        expect("S7: a change that is not a fix needs no line", check_failing_first(root, "trunk", "the-fill") == [])
        change({test_file: "fn keeps_the_fill() {}\n"}, "fix\n\nFailing-First: src/a_tests.rs::no_such_test")
        expect("S7: a line naming a test that isn't there fails",
               any("holds no no_such_test" in f for f in check_failing_first(root, "trunk", "fix-x")))
        subprocess.run(["git", "-C", str(root), "checkout", "-q", "trunk"], check=True)
        write(test_file, "fn keeps_the_fill() {}\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "the test, on trunk"], check=True)
        change({"src/c.rs": "// c2\n"}, "fix\n\nFailing-First: src/a_tests.rs::keeps_the_fill")
        expect("S7: a named test the change doesn't touch fails",
               any("does not touch src/a_tests.rs" in f for f in check_failing_first(root, "trunk", "fix-x")))
        change({test_file: "fn t() {}\n"}, "fix\n\nFailing-First: a red run's log (t red at abc)")
        expect("S7: a line in a free-text form fails",
               any("is not `Failing-First: <file>::<test name>`" in f
                   for f in check_failing_first(root, "trunk", "fix-x")))
        change({"tests/test_x.py": "class TestFill:\n    def test_kept(self): ...\n"},
               "fix\n\nFailing-First: tests/test_x.py::TestFill::test_kept[case-1]")
        expect("S7: a pytest id with its class and case holds", check_failing_first(root, "trunk", "fix-x") == [])

        # A named file gone from the head: only a test this change made, and
        # moved since, holds.
        gone, line = "src/bin_a/broker.rs", "Failing-First: src/bin_a/broker.rs::keeps_the_fill"
        a_test = "#[tokio::test(flavor = \"multi_thread\")]\nasync fn keeps_the_fill() {}\n"

        def after_moving(to: dict[str, str], line: str = line, first: str = a_test,
                         path: str = gone) -> tuple[list[str], list[str]]:
            change({path: first}, f"the test\n\n{line}")
            subprocess.run(["git", "-C", str(root), "rm", "-q", "--ignore-unmatch", path], check=True)
            for at, text in to.items():
                write(at, text)
            subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "moved"], check=True)
            notes: list[str] = []
            return check_failing_first(root, "trunk", "the-fill", notes), notes

        found, notes = after_moving({"src/one.rs": a_test})
        expect("S7: a test this change made and moved, defined once, holds and is said",
               found == [] and notes == [f"S7: `{line}`: {gone} moved to src/one.rs"])
        found, notes = after_moving({"src/one.rs": "fn other() {}\n"})
        expect("S7: a gone file whose test no touched file defines fails",
               any("no file this change touches defines the test keeps_the_fill" in f for f in found) and notes == [])
        found, _ = after_moving({"src/one.rs": a_test, "src/two.rs": a_test})
        expect("S7: a gone file whose test two files define fails, naming both",
               any("is defined 2 times, in src/one.rs, src/two.rs" in f for f in found))
        for said, text in [
            ("a comment", f"// {a_test.replace(chr(10), ' ')}\n/* {a_test} */\nfn other() {{}}\n"),
            ("a string", f'const T: &str = r#"\n{a_test}"#;\n'),
            ("a helper", "async fn keeps_the_fill() {}\n"),
            ("a longer name", a_test.replace("keeps_the_fill", "keeps_the_fill_twice")),
        ]:
            found, _ = after_moving({"src/one.rs": text})
            expect(f"S7: a gone file's test named only in {said} fails",
                   any("defines the test keeps_the_fill" in f for f in found))
        found, _ = after_moving({"src/one.rs": "// keeps_the_fill\n"})
        expect("S7: the file that only names a gone file's test is said",
               any("named, but not as that test, in src/one.rs" in f for f in found))
        found, _ = after_moving({"src/one.rs": a_test}, first="fn other() {}\n")
        expect("S7: a line whose commit never had the test fails",
               any("which carries the line, has no src/bin_a/broker.rs with keeps_the_fill in it" in f for f in found))
        found, _ = after_moving({"src/one.rs": a_test}, line="Failing-First: src/a_tests.rs::keeps_the_fill",
                                path=test_file)
        expect("S7: a gone file older than the change fails",
               any("src/a_tests.rs is older than this change" in f for f in found))
        in_module = "mod fills {\n    #[test]\n    fn keeps_the_fill() {}\n}\nmod others {}\n"
        for held_there, at, text in [(True, "src/one.rs", in_module), (True, "src/fills.rs", a_test),
                                     (False, "src/one.rs", a_test),
                                     (False, "src/one.rs", "mod fills {}\n" + a_test)]:
            found, _ = after_moving({at: text}, line=f"Failing-First: {gone}::fills::keeps_the_fill", first=in_module)
            expect(f"S7: a moved test named by its module, in {at}, {'holds' if held_there else 'fails'} by it",
                   (found == []) is held_there)
        cased = "class TestFill:\n    @pytest.mark.parametrize('n', [1])\n    def test_kept(self, n): ...\n"
        for held_there, text in [(True, cased), (False, cased.replace("    @pytest.mark.parametrize('n', [1])\n", "")),
                                 (False, cased.replace("TestFill", "TestOther")),
                                 (False, f"T = {cased!r}\n")]:
            found, _ = after_moving({"tests/test_y.py": text}, path="tests/test_x.py", first=cased,
                                    line="Failing-First: tests/test_x.py::TestFill::test_kept[1]")
            expect("S7: a moved pytest id resolves by its class and its cases, or fails", (found == []) is held_there)

        # The name a line gives is a definition in code, not a word.
        def naming(path: str, text: str, test: str = "keeps_the_fill") -> list[str]:
            change({path: text}, f"fix\n\nFailing-First: {path}::{test}")
            return check_failing_first(root, "trunk", "fix-x")

        a_class = "class TestFill(unittest.TestCase):\n    def test_kept(self): ...\n"
        for said, path, text, test in [
            ("a suite's case its tests call", "src/s.rs", "pub async fn keeps_the_fill(s: &S) {}\n", "keeps_the_fill"),
            ("a self-test's function", "e2e/s.py", "def keeps_the_fill(holds): ...\n", "keeps_the_fill"),
            ("a class of tests", "e2e/s.py", a_class, "TestFill"),
            ("a name in a file of another language", "e2e/s.test.mjs", 'test("keeps_the_fill", f);\n', "keeps_the_fill"),
            ("a test in the module named", "src/s.rs", in_module, "fills::keeps_the_fill"),
        ]:
            expect(f"S7: a line naming {said} holds", naming(path, text, test) == [])
        for said, path, text, test in [
            ("a comment says", "src/s.rs", f"// {a_test.replace(chr(10), ' ')}\n/// `keeps_the_fill` is gone.\nfn o() {{}}\n",
             "keeps_the_fill"),
            ("a string says", "src/s.rs", f'const T: &str = r#"\n{a_test}"#;\n', "keeps_the_fill"),
            ("a Python comment says", "e2e/s.py", "# def keeps_the_fill(holds): ...\n", "keeps_the_fill"),
            ("a Python string says", "e2e/s.py", 'T = "def keeps_the_fill(): ..."\n', "keeps_the_fill"),
            ("a call says", "src/s.rs", "fn o() { keeps_the_fill(); }\n", "keeps_the_fill"),
            ("another module has", "src/s.rs", in_module, "others::keeps_the_fill"),
            ("a class of no test has", "e2e/s.py", "class TestFill: ...\n", "TestFill"),
        ]:
            expect(f"S7: a line naming what only {said} fails",
                   any("in its code" in f for f in naming(path, text, test)))
        found, _ = after_moving({"src/one.rs": a_test}, first=f"// {a_test.replace(chr(10), ' ')}\n")
        expect("S7: a moved line whose commit had the test in a comment alone fails",
               any("which carries the line, has no src/bin_a/broker.rs with keeps_the_fill in it" in f for f in found))

        def commit(files: dict[str, str], message: str) -> None:
            for at, text in files.items():
                write(at, text)
            subprocess.run(["git", *env, "-C", str(root), "commit", "--allow-empty", "-qm", message], check=True)

        def checked() -> tuple[list[str], list[str]]:
            notes: list[str] = []
            return check_failing_first(root, "trunk", "the-fill", notes), notes

        # A test this change moved out of a file that stays, which says so.
        old, old_line = "src/fill.rs", "Failing-First: src/fill.rs::keeps_the_fill"
        for said, first, then, why in [
            ("made and moved, defined once, holds", a_test, {old: "// keeps_the_fill is in one.rs\n", "src/one.rs": a_test},
             None),
            ("moved, its file silent, fails", a_test, {old: "fn o() {}\n", "src/one.rs": a_test},
             "does not say where the test went"),
            ("moved to two files fails", a_test,
             {old: "// keeps_the_fill\n", "src/one.rs": a_test, "src/two.rs": a_test}, "is defined 2 times"),
            ("its commit never defined fails", "// keeps_the_fill\n",
             {old: "// keeps_the_fill\n", "src/one.rs": a_test}, "which carries the line, has no src/fill.rs with"),
            ("named in its old file and defined nowhere fails", a_test, {old: "// keeps_the_fill\n"},
             "no file this change touches defines the test"),
        ]:
            change({old: first}, f"the test\n\n{old_line}")
            commit(then, "moved")
            found, notes = checked()
            expect(f"S7: a test {said}", found == [] and notes == [f"S7: `{old_line}`: moved to src/one.rs"]
                   if why is None else any(why in f for f in found) and notes == [])

        # A test this change reversed: the line that named it holds where its
        # commit defined it, and the later commit that took it out names it
        # and names a test of its own; without any one of them it fails.
        reverse, reverse_line = "#[test]\nfn drops_the_fill() {}\n", "Failing-First: src/fill.rs::drops_the_fill"
        named = f"keeps_the_fill asked for what the ruling ended\n\n{reverse_line}"
        for said, steps, why in [
            ("holds by all three", [({old: a_test}, old_line), ({old: reverse}, named)], None),
            ("whose line's commit had it in a comment alone fails",
             [({old: "// keeps_the_fill\n"}, old_line), ({old: a_test}, "the test"), ({old: reverse}, named)],
             "which carries the line, does not define keeps_the_fill"),
            ("by a commit that does not name it fails",
             [({old: a_test}, old_line), ({old: reverse}, f"the ruling's\n\n{reverse_line}")], "does not name it"),
            ("by a commit that names it in a Failing-First line alone fails",
             [({old: a_test}, old_line),
              ({old: reverse, "src/a.py": "# keeps_the_fill\n"},
               f"the ruling's\n\n{reverse_line}\nFailing-First: src/a.py::keeps_the_fill")], "does not name it"),
            ("named by another commit than the one that took it out fails",
             [({old: a_test}, old_line), ({old: reverse}, f"the ruling's\n\n{reverse_line}"), ({}, named)],
             "does not name it"),
            ("by a commit with no line of its own fails",
             [({old: a_test}, old_line), ({old: reverse}, "keeps_the_fill ended")],
             "carries no `Failing-First:` line of its own"),
            ("by a commit whose own line names a comment fails",
             [({old: a_test}, old_line), ({old: "// drops_the_fill\n"}, named), ({old: reverse}, "its test")],
             "carries no `Failing-First:` line of its own"),
            ("and still defined in another file fails",
             [({old: a_test}, old_line), ({old: reverse, "src/one.rs": a_test}, named)], "is still defined, in src/one.rs"),
        ]:
            change(steps[0][0], f"the test\n\n{steps[0][1]}")
            for files, message in steps[1:]:
                commit(files, message)
            found, notes = checked()
            expect(f"S7: a reversed test {said}",
                   found == [] and len(notes) == 1 and notes[0].startswith(f"S7: `{old_line}`: reversed by ")
                   if why is None else any(why in f and f"`{old_line}`" in f for f in found))
        # Taken out beside the line's commit, not after it.
        change({old: a_test}, "the test")
        subprocess.run(["git", "-C", str(root), "branch", "-qf", "beside"], check=True)
        commit({old: reverse}, named)
        subprocess.run(["git", "-C", str(root), "checkout", "-q", "beside"], check=True)
        commit({old: a_test + "// more\n"}, f"its line\n\n{old_line}")
        taken = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], check=True, capture_output=True,
                               text=True).stdout.strip()
        subprocess.run(["git", "-C", str(root), "checkout", "-q", "-"], check=True)
        subprocess.run(["git", *env, "-C", str(root), "merge", "-q", "-s", "ours", "-m", "both", taken], check=True)
        expect("S7: a reversed test taken out by no commit later than its line's fails",
               any("no later commit of this change took keeps_the_fill out" in f for f in checked()[0]))
        expect("S7: a base that is not there fails rather than passing unread",
               any("not a commit here" in f for f in check_failing_first(root, "origin/nowhere", "fix-x")))

        # S7: a test held out of the runs is run by a listed target, or has a row.
        held = dict(cfg, quarantine="tools/q.tsv", ignored_run_by=["runs", "all-of-it"])
        q_head = "test\tsince\towner\treason\tends\n"
        q_row = "crates/q/src/lib.rs::kept_out\t2026-12-09\tq\tv40 item 1 fixes it\tv40\n"
        lib_rs = ('#[cfg(test)]\nmod tests {{\n    #[test]\n    #[ignore = "{}"]\n    fn run_there() {{}}\n\n'
                  '    #[test]\n    #[ignore = "{}"]\n    fn kept_out() {{}}\n}}\n')
        write("crates/q/Cargo.toml", '[package]\nname = "meridian-q"\n')
        write("crates/q/src/lib.rs", lib_rs.format("needs a server: make runs runs it", "a known gap"))
        write("crates/q/tests/postgres.rs", '#[test]\n#[ignore = "the whole binary: make all-of-it"]\nfn every() {}\n')
        q_make = ("ci-local: stage\nstage:\n\t@$(MAKE) -s all-of-it\n"
                  "runs: helper\n\t@x run --rm tests run-tests -p meridian-q --lib -- --ignored --exact "
                  "tests::run_there --nocapture >log 2>&1 \\\n\t\t|| exit 1\nhelper:\n\t@true\n"
                  "all-of-it: inner\ninner:\n\t@run-tests -p meridian-q --test postgres -- --include-ignored\n")
        write("Makefile", q_make)
        write("tools/q.tsv", q_head + q_row)
        expect("S7: a test its listed target runs, and one with its row, hold", check_quarantine(root, held) == [])

        def q(name: str, wanted: str, cfg_q: dict | None = None) -> None:
            expect(f"S7: {name}", any(wanted in f for f in check_quarantine(root, cfg_q or held)))
            write("crates/q/src/lib.rs", lib_rs.format("needs a server: make runs runs it", "a known gap"))
            write("tools/q.tsv", q_head + q_row)

        write("tools/q.tsv", q_head)
        q("a held-out test with no row fails", "`crates/q/src/lib.rs::kept_out` is held out of the runs (a known gap) "
                                               "with no row")
        write("crates/q/src/lib.rs", lib_rs.format("needs a server: MERIDIAN_URL", "a known gap"))
        q("a variable alone is no run elsewhere", "`crates/q/src/lib.rs::run_there` is held out of the runs "
                                                  "(needs a server: MERIDIAN_URL) with no row")
        write("crates/q/src/lib.rs", lib_rs.format("run later: make someday", "a known gap"))
        q("a target not in ignored_run_by fails", "names make someday, which is not in ignored_run_by")
        write("crates/q/src/lib.rs", lib_rs.format("needs a server: make runs", "a known gap").replace(
            "fn run_there", "fn run_here"))
        q("a listed target whose recipe does not select the test fails",
          "whose recipe runs no ignored test selecting tests::run_here")
        write("tools/q.tsv", q_head + q_row.replace("\tq\t", "\t\t"))
        q("a row with no owner fails", "`crates/q/src/lib.rs::kept_out` has no owner")
        write("tools/q.tsv", q_head + q_row.replace("\tv40\n", "\t\n"))
        q("a row with no end fails", "`crates/q/src/lib.rs::kept_out` has no end")
        write("tools/q.tsv", q_head + q_row.replace("\tv40\n", "\tv31a\n"))
        q("a row due at the roadmap version fails", "was to end at v31a")
        write("crates/q/src/lib.rs", lib_rs.format("needs a server: make runs runs it", "INTERIM(v41): a gap"))
        q("a row's end differs from its reason's marker fails", "ends v40, but its reason's marker is INTERIM(v41)")
        write("tools/q.tsv", q_head + q_row + q_row.replace("kept_out", "fixed_since"))
        q("a row whose test is gone fails", "`crates/q/src/lib.rs::fixed_since` is not held out of the runs")
        write("tools/q.tsv", q_head + q_row + "crates/q/src/lib.rs::run_there\t2026-12-09\tq\tr\tv40\n")
        q("a row for a test a listed target runs fails", "`crates/q/src/lib.rs::run_there` is not held out")
        write("tools/q.tsv", q_head + q_row.replace("\tq\t", "\tnobody\t"))
        q("a row whose owner is no component fails", "owner nobody is no component")
        q("a listed target that runs no ignored test fails", "names make helper, whose recipe runs no ignored test",
          dict(held, ignored_run_by=["runs", "all-of-it", "helper"]))
        write("Makefile", q_make.replace("--exact tests::run_there", "run_there"))
        q("a by-hand target selecting by a filter fails", "make runs is run by hand, never by make ci-local, and "
                                                          "runs ignored tests by a filter or a whole binary")
        write("Makefile", q_make.replace("ci-local: stage", "ci-local: other"))
        q("a by-hand target running a whole binary fails", "make all-of-it is run by hand, never by make ci-local")
        write("Makefile", q_make)
        write(".config/nextest.toml", "[[profile.ci.overrides]]\nfilter = 'test(=flaky)'\nretries = 3\n")
        q("a per-test retry override with no row fails", "`.config/nextest.toml::test(=flaky)` is held out")
        write(".config/nextest.toml", "[profile.ci]\nretries = 1\n")
        mark = "@pytest.mark." + "xfail"
        write("tests/test_q.py", f"import pytest\n\n\n{mark}\ndef test_late():\n    assert False\n")
        q("a pytest xfail with no row fails", "`tests/test_q.py::test_late` is held out")
        write("tests/test_q.py", "def test_late():\n    if True:\n        " + "pytest." + "skip('later')\n")
        q("a pytest skip inside a test with no row fails", "`tests/test_q.py::test_late` is held out")
        write("tests/test_q.py", "def test_late():\n    pass\n")
        expect("S7: the quarantine holds again", check_quarantine(root, held) == [])

        # S13: a store crate's blocking calls, per file, a ratchet.
        stores = dict(cfg, store_crates=["meridian-x"], blocking_baseline="tools/blocking.tsv",
                      clock_baseline="tools/clock.tsv")
        change({"crates/x/Cargo.toml": '[package]\nname = "meridian-x"\n',
                "crates/y/Cargo.toml": '[package]\nname = "meridian-y"\n',
                "crates/x/src/lib.rs": "fn f() { std::thread::sleep(d); }\n#[cfg(test)]\nmod a_tests;\n",
                "crates/x/src/a_tests.rs": "fn t() { std::thread::sleep(d); }\n",
                "crates/y/src/lib.rs": "fn f() { std::thread::sleep(d); }\n",
                "tools/blocking.tsv": "crates/x/src/lib.rs\t1\n",
                "tools/clock.tsv": "crates/x/src/lib.rs\t1\n"},
               "stores\n\nBaseline-Change: the store crates' blocking calls, today's")
        expect("S13 holds at its baseline; a test module and a crate not listed are not read",
               check_blocking(root, stores) == [])
        write("crates/x/src/b.rs", "fn f() { std::thread::sleep(d); }\n")
        expect("S13: a thread::sleep in a file not listed fails",
               any("crates/x/src/b.rs has 1 blocking calls, above its 0" in f for f in check_blocking(root, stores)))
        write("crates/x/src/b.rs", "use std::thread::sleep;\nfn f() { sleep(d); }\n")
        expect("S13: a thread::sleep brought by `use` fails",
               any("crates/x/src/b.rs has 1" in f for f in check_blocking(root, stores)))
        write("crates/x/src/b.rs", "use tokio::task;\nfn f() { task::block_in_place(|| g()); }\n")
        expect("S13: a block_in_place fails", any("crates/x/src/b.rs has 1" in f for f in check_blocking(root, stores)))
        write("crates/x/src/b.rs", "use tokio::time::sleep;\nasync fn f() { sleep(d).await; tokio::time::sleep(d).await; }\n")
        expect("S13: tokio's sleep is not a blocking call", check_blocking(root, stores) == [])
        write("crates/x/src/lib.rs", "fn f() { std::thread::sleep(d); std::thread::sleep(d); }\n")
        expect("S13: a listed file's count above its row fails",
               any("above its 1" in f for f in check_blocking(root, stores)))
        write("crates/x/src/lib.rs", "")
        expect("S13: a count below its row asks for the row lowered",
               any("below its 1" in f for f in check_blocking(root, stores)))
        write("crates/x/src/lib.rs", "fn f() { std::thread::sleep(d); }\n")
        write("crates/x/src/b.rs", "fn f() { std::thread::sleep(d); }\n")
        check_blocking(root, stores, write=True)
        expect("S13: --write never raises or adds a row",
               (root / "tools/blocking.tsv").read_text(encoding="utf-8").endswith("crates/x/src/lib.rs\t1\n")
               and "src/b.rs" not in (root / "tools/blocking.tsv").read_text(encoding="utf-8"))
        write("crates/x/src/b.rs", "")
        expect("S13: a store crate missing from the tree fails rather than passing unread",
               any("no crates/*/Cargo.toml" in f for f in check_blocking(root, dict(stores, store_crates=["meridian-z"]))))
        # S12's and S13's baselines: a row raised, or a file joining, fails, trailer or not.
        write("tools/blocking.tsv", "crates/x/src/lib.rs\t2\n")
        write("tools/clock.tsv", "crates/x/src/lib.rs\t1\ncrates/x/src/b.rs\t1\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm",
                        "raise\n\nBaseline-Change: a second sleep"], check=True)
        found = check_baselines(root, stores, "HEAD~1")
        expect("S13: a raised blocking row fails",
               any("S13: tools/blocking.tsv raises crates/x/src/lib.rs to 2" in f for f in found))
        expect("S12: a file joining the clock baseline fails",
               any("S12: tools/clock.tsv raises crates/x/src/b.rs to 1" in f for f in found))
        write("tools/blocking.tsv", "crates/x/src/lib.rs\t1\n")
        write("tools/clock.tsv", "crates/x/src/lib.rs\t2\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "raise\n\nBaseline-Change: a second timer"], check=True)
        expect("S12: a raised clock row fails",
               any("S12: tools/clock.tsv raises crates/x/src/lib.rs to 2" in f
                   for f in check_baselines(root, stores, "HEAD~1")))
        write("tools/clock.tsv", "")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m", "lowered"], check=True)
        expect("S12: a lowered baseline with no trailer fails",
               any("tools/clock.tsv changed with no `Baseline-Change:`" in f
                   for f in check_baselines(root, stores, "HEAD~1")))
        configured('store_crates = ["meridian-x"]\n', "listed\n\nBaseline-Change: meridian-x, a store")
        cut = configured('store_crates = []\n', "no stores")
        expect("S13: a crate leaving store_crates with no trailer fails",
               any("meridian-x left tools/code-structure.toml's store_crates" in f
                   for f in check_baselines(root, dict(stores, **cut), "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "no stores\n\nBaseline-Change: meridian-x is no store now"], check=True)
        expect("S13: a crate leaving store_crates named in a trailer holds",
               not any("store_crates" in f for f in check_baselines(root, dict(stores, **cut), "HEAD~1")))

        # S6: transactions open only through the one helper; a ratchet while
        # the stores move; rule 1 in the helper and in what it is handed.
        tx = dict(stores, transaction_helper="crates/h/src/transaction.rs",
                  transactions_baseline="tools/transactions.tsv")
        helper = "use postgres::Client;\npub fn write() { c.transaction(); c.batch_execute(\"COMMIT\"); }\n"
        held_one = "fn f(c: &mut C) { c.transaction(); }\n#[cfg(test)]\nmod tests {\n    fn t() { c.transaction(); }\n}\n"
        moved = ("use meridian_changes::transaction;\nfn g(c: &mut C) {\n    std::thread::sleep(d);\n"
                 "    transaction::write(c, fail, |tx| {\n        tx.execute(\"SELECT 'https://x' -- BEGIN\", &[])\n"
                 "    })\n}\n// c.transaction(); \"BEGIN\"\n")
        clippy = ('disallowed-methods = [\n  "std::thread::sleep",\n  { path = "tokio::time::sleep", reason = "r" },\n'
                  '  { path = "meridian_bus::Bus::call", reason = "r" },\n]\n')
        change({"crates/h/src/transaction.rs": helper, "crates/x/src/s.rs": held_one, "crates/x/src/m.rs": moved,
                "crates/h/clippy.toml": clippy, "tools/transactions.tsv": "crates/x/src/s.rs\t1\n"},
               "the helper\n\nBaseline-Change: the transactions opened outside it, today's")
        expect("S6 holds at its baseline; the helper, a test module, a comment and SQL text are not counted",
               check_transactions(root, tx) == [])
        for planted, said in (("fn f(c: &mut C) { c.transaction().unwrap(); }\n", "transaction()"),
                              ("fn f(c: &mut C) { c\n    .build_transaction()\n    .start(); }\n", "build"),
                              ('fn f(c: &mut C) { c.batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE"); }\n', "BEGIN"),
                              ('fn f(c: &mut C) { c.execute(r#"ROLLBACK"#, &[]); }\n', "a raw ROLLBACK"),
                              ('fn f(c: &mut C) { let u = "https://x"; c.batch_execute("COMMIT"); }\n',
                               "a COMMIT after a string holding //"),
                              # Review A1 F3: any case, any statement of the
                              # text, END and ABORT, and the path forms.
                              ('fn f(c: &mut C) { c.batch_execute("begin"); }\n', "a lowercase begin"),
                              ('fn f(c: &mut C) { c.batch_execute("SET x = 1; BEGIN"); }\n',
                               "a BEGIN after another statement"),
                              ('fn f(c: &mut C) { c.batch_execute("SET x = 1;\n  begin isolation level serializable"); }\n',
                               "a lowercase begin on the text's next line"),
                              ('fn f(c: &mut C) { c.batch_execute("END"); }\n', "END"),
                              ('fn f(c: &mut C) { c.batch_execute("abort"); }\n', "a lowercase abort"),
                              ("fn f(c: &mut C) { postgres::Client::transaction(&mut c).unwrap(); }\n",
                               "Client::transaction as a path"),
                              ("fn f(c: &mut C) { GenericClient::transaction(c); }\n",
                               "GenericClient::transaction as a path"),
                              ("fn f(t: &mut T) { Transaction::savepoint(t, \"s\"); }\n",
                               "Transaction::savepoint as a path")):
            write("crates/x/src/b.rs", planted)
            expect(f"S6: {said} opened outside the helper fails",
                   any("crates/x/src/b.rs opens or ends 1 transactions itself, above its 0" in f
                       for f in check_transactions(root, tx)))
        write("crates/x/src/b.rs", 'fn f() { let s = "end of the stream"; let t = "SELECT CASE WHEN a THEN 1 END";\n'
              '    let u = "Commit failed"; let v = "BEGIN_AT"; let w = "a; begin again"; }\n')
        expect("S6: words that only look like statements are not counted", check_transactions(root, tx) == [])
        write("crates/x/src/b.rs", "")
        # Review A1 F1/F3: a captured store's write to a table its log
        # captures sits in a `write_named` closure, or in a function handed
        # the transaction whose callers all do; a migration's are its Job's.
        spec = ('pub const CHANGES: meridian_changes::captured::Spec = meridian_changes::captured::Spec {\n'
                '    prefix: "c",\n    tables: &["c_venue", "c_launch"],\n};\n')
        named = (spec + "impl S {\n"
                 "    fn write_named<T>(&self, conn: &mut C, run: impl FnOnce(&mut Tx<'_>) -> R) -> R {\n"
                 "        transaction::write(conn, fail, |tx| { CHANGES.prepare(&mut **tx, 1, 2)?; run(tx) })\n    }\n"
                 "    fn keep(&self) -> R {\n        self.write_named(&mut *self.conn()?, |tx| {\n"
                 '            tx.execute("INSERT INTO c_venue (a) VALUES ($1)", &[])\n        })\n    }\n'
                 "    fn end(&self) -> R {\n        self.write_named(&mut conn, |tx| part(tx))\n    }\n"
                 '    fn state(&self) -> R {\n        self.conn()?.execute("UPDATE c_state SET a = 1", &[])\n    }\n'
                 "    fn migrate(&self) -> R {\n        transaction::write(&mut conn, fail, |tx| part(tx))\n    }\n"
                 "    fn keep_each(&self, table: &str) -> R {\n        self.write_named(&mut conn, |tx| {\n"
                 '            tx.execute(&format!("DELETE FROM {table} WHERE a = 1"), &[])\n        })\n    }\n}\n'
                 "fn part(tx: &mut Transaction<'_>) -> R {\n"
                 '    tx.execute("UPDATE c_launch SET a = 2", &[])\n}\n')
        write("crates/c/src/postgres.rs", named)
        migrations = ('pub const MIGRATIONS: &[M] = &[M { then: Some(backfill) }];\n'
                      'fn backfill(tx: &mut C) { tx.execute("DELETE FROM c_venue", &[]); }\n'
                      "pub fn redact(tx: &mut Transaction<'_>) -> R {\n"
                      '    tx.execute("UPDATE c_venue SET a = 0", &[])\n}\n')
        write("crates/c/src/migrations.rs", migrations)
        expect("S6: a captured store's writes in write_named, its helpers' and its migrations' hold",
               check_transactions(root, tx) == [])
        # Review A1c N2: a migrations.rs function is held to the caller walk
        # as well. Reached from write_named it holds; reached from a
        # transaction naming no writer it fails; a hook named as a value is
        # the migration's.
        write("crates/c/src/postgres.rs", named.replace(
            "impl S {\n", "impl S {\n    fn hide(&self) -> R {\n"
            "        self.write_named(&mut conn, |tx| migrations::redact(tx))\n    }\n", 1))
        expect("S6: a migrations.rs write reached in write_named holds", check_transactions(root, tx) == [])
        write("crates/c/src/postgres.rs", named.replace(
            "impl S {\n", "impl S {\n    fn hide(&self) -> R {\n"
            "        transaction::write(&mut conn, fail, |tx| migrations::redact(tx))\n    }\n", 1))
        found = check_transactions(root, tx)
        expect("S6: a migrations.rs write serving code reaches outside write_named fails",
               any("crates/c/src/migrations.rs:" in f and "outside write_named" in f for f in found)
               and len(found) == 1)
        for planted, said in (('    fn keep_venue(&self) -> R {\n        self.conn()?\n'
                               '            .execute("INSERT INTO c_venue (a) VALUES ($1)", &[])\n    }\n',
                               "an autocommit write to a captured table"),
                              ("    fn stop(&self) -> R {\n        transaction::write(&mut conn, fail, |tx| {\n"
                               '            tx.execute("update c_venue set a = 3", &[])\n        })\n    }\n',
                               "a captured write in a transaction that names no writer"),
                              ("    fn stop(&self) -> R {\n        let mut conn = self.conn()?;\n"
                               "        part(&mut conn)\n    }\n",
                               "a helper's captured write reached outside write_named"),
                              # Re-review R4: a name beginning `migrat` is
                              # exempt only where `migrate` alone reaches it,
                              # and a table named by format! is checked.
                              ("    pub fn migrated_venue(&self) -> R {\n        self.conn()?\n"
                               '            .execute("INSERT INTO c_venue (a) VALUES ($1)", &[])\n    }\n'
                               "    fn serve(&self) -> R {\n        self.migrated_venue()\n    }\n",
                               "a write named migrat* that serving code reaches"),
                              ("    fn keep_any(&self, table: &str) -> R {\n        self.conn()?\n"
                               '            .execute(&format!("INSERT INTO {table} (a) VALUES ($1)"), &[])\n    }\n',
                               "an autocommit write to a table format! names"),
                              # Review A1c N3: the other forms of a write.
                              ('    fn clear(&self) -> R {\n        self.conn()?.execute("TRUNCATE c_venue", &[])\n    }\n',
                               "a TRUNCATE of a captured table"),
                              ('    fn clear(&self) -> R {\n        self.conn()?.execute("truncate table c_state, c_venue", &[])\n    }\n',
                               "a TRUNCATE naming a captured table second"),
                              ('    fn only(&self) -> R {\n        self.conn()?.execute("UPDATE ONLY c_venue SET a = 1", &[])\n    }\n',
                               "an UPDATE ONLY of a captured table"),
                              ('    fn schema(&self) -> R {\n'
                               '        self.conn()?.execute("DELETE FROM public.c_venue WHERE a = 1", &[])\n    }\n',
                               "a write to a schema-qualified captured table"),
                              ('    fn quoted(&self) -> R {\n'
                               '        self.conn()?.execute("INSERT INTO \\"c_venue\\" (a) VALUES ($1)", &[])\n    }\n',
                               "a write to a quoted captured table"),
                              ('    fn quoted_any(&self, table: &str) -> R {\n'
                               '        self.conn()?.execute(&format!("UPDATE \\"{table}\\" SET a = 1"), &[])\n    }\n',
                               "a write to a quoted table format! names"),
                              ('    fn merge(&self) -> R {\n        self.conn()?\n'
                               '            .execute("MERGE INTO c_venue USING x ON true WHEN MATCHED THEN DELETE", &[])\n    }\n',
                               "a MERGE into a captured table"),
                              # A method named migrate on another type: the
                              # name is the store's only.
                              ("    fn serve(&self) -> R {\n        Probe.migrate()\n    }\n}\nimpl Probe {\n"
                               '    fn migrate(&self) -> R {\n        self.conn()?\n'
                               '            .execute("INSERT INTO c_venue (a) VALUES ($1)", &[])\n    }\n}\nimpl S {\n',
                               "a write in a migrate of another type that serving code reaches"),
                              ("}\nimpl Probe {\n    fn migrate_within(&self) -> R {\n        self.conn()?\n"
                               '            .execute("INSERT INTO c_venue (a) VALUES ($1)", &[])\n    }\n}\nimpl S {\n',
                               "a write in a migrate_within of another type")):
            write("crates/c/src/postgres.rs", named.replace("impl S {\n", "impl S {\n" + planted, 1))
            found = check_transactions(root, tx)
            expect(f"S6: {said} fails", any("crates/c/src/postgres.rs:" in f and "outside write_named" in f
                                             for f in found) and len(found) == 1)
        (root / "crates/c/src/postgres.rs").unlink()
        (root / "crates/c/src/migrations.rs").unlink()
        write("crates/x/src/s.rs", "fn f(c: &mut C) { c.transaction(); c.transaction(); }\n")
        expect("S6: a listed file's count above its row fails", any("above its 1" in f for f in check_transactions(root, tx)))
        write("crates/x/src/s.rs", "")
        expect("S6: a count below its row asks for the row lowered",
               any("below its 1" in f for f in check_transactions(root, tx)))
        write("crates/x/src/s.rs", held_one)
        for planted, said in (("    transaction::write(c, fail, |tx| {\n        std::thread::sleep(d);\n", "a sleep"),
                              ("    transaction::read(c, fail, |tx| {\n        self.bus.call(&topic, &ask);\n",
                               "a bus call"),
                              ("    transaction::write(c, fail, |tx| {\n        tokio::time::sleep(d);\n", "a timer"),
                              ("    self.write_named(c, |tx| {\n        std::thread::sleep(d);\n",
                               "a sleep in a captured store's write_named"),
                              ("    transaction::write_ending(c, fail, |tx| Ok(()), |_, commit| {\n"
                               "        std::thread::sleep(d);\n", "a sleep where the caller ends it"),
                              ("    transaction::write_async(pool, fail, async |tx| {\n"
                               "        tokio::time::sleep(d).await;\n", "an async timer"),
                              ("    transaction::read_async(pool, fail, async |tx| {\n"
                               "        bus.call_stamped(&topic, &ask).await;\n", "an async bus call")):
            write("crates/x/src/m.rs", "fn g(c: &mut C) {\n" + planted + "        Ok(())\n    })\n}\n")
            expect(f"S6: {said} inside a transaction fails",
                   any("crates/x/src/m.rs:3" in f and "inside a transaction" in f for f in check_transactions(root, tx)))
        write("crates/x/src/m.rs", moved)
        write("crates/h/src/transaction.rs", "use meridian_bus::Bus;\n" + helper)
        expect("S6: the helper bringing in the bus fails",
               any("uses meridian_bus::Bus" in f for f in check_transactions(root, tx)))
        write("crates/h/src/transaction.rs", helper + "fn w() { std::thread::sleep(d); }\n")
        expect("S6: the helper sleeping fails",
               any("transaction.rs:3 uses std::thread::sleep" in f for f in check_transactions(root, tx)))
        write("crates/h/src/transaction.rs", helper)
        write("crates/h/clippy.toml", clippy.replace('  { path = "tokio::time::sleep", reason = "r" },\n', ""))
        expect("S6: the helper's crate not disallowing a timer in clippy fails",
               any("crates/h/clippy.toml does not disallow tokio::time::sleep" in f for f in check_transactions(root, tx)))
        (root / "crates/h/clippy.toml").unlink()
        expect("S6: the helper's crate with no clippy.toml fails",
               any("crates/h/clippy.toml is not a file here" in f for f in check_transactions(root, tx)))
        write("crates/h/clippy.toml", clippy)
        write("crates/x/src/b.rs", "fn f(c: &mut C) { c.transaction(); }\n")
        check_transactions(root, tx, write=True)
        expect("S6: --write never raises or adds a row",
               (root / "tools/transactions.tsv").read_text(encoding="utf-8").endswith("crates/x/src/s.rs\t1\n")
               and "src/b.rs" not in (root / "tools/transactions.tsv").read_text(encoding="utf-8"))
        write("crates/x/src/b.rs", "")
        expect("S6: a helper that is not there fails rather than passing unread",
               any("not a file here" in f for f in check_transactions(root, dict(tx, transaction_helper="crates/h/x.rs"))))
        write("tools/transactions.tsv", "crates/x/src/s.rs\t2\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "raise\n\nBaseline-Change: a second one"],
                       check=True)
        expect("S6: a raised transactions row fails",
               any("S6: tools/transactions.tsv raises crates/x/src/s.rs to 2" in f
                   for f in check_baselines(root, tx, "HEAD~1")))
        write("tools/transactions.tsv", "crates/x/src/s.rs\t1\n")
        subprocess.run(["git", *env, "-C", str(root), "commit", "-qm", "lowered\n\nBaseline-Change: back"], check=True)

        # S7's conformance clause: every store crate's tests run the shared
        # store suite; one that skips it is red (the planted case).
        write("crates/x/Cargo.toml", '[package]\nname = "meridian-x"\n')
        expect("S7: a store crate whose tests do not run the shared suite fails",
               any("meridian-x (crates/x) does not run the shared store suite" in f
                   for f in check_conformance(root, stores)))
        write("crates/x/tests/postgres.rs", "// meridian_changes::conformance::suite(&url, None);\n"
              "fn t() { let s = \"conformance::suite(\"; }\n")
        expect("S7: the suite named in a comment or a string is not run",
               any("does not run the shared store suite" in f for f in check_conformance(root, stores)))
        write("crates/x/tests/postgres.rs", "#[test]\nfn shared() {\n    meridian_changes::conformance::suite(&url, None);\n}\n")
        # Review A1 F2: the suite runs the store's own writes, through the
        # hook its tests implement; a call with no hook of the store's own
        # tests the helper alone.
        expect("S7: a store crate whose tests run the suite with no hook of their own fails",
               any("meridian-x (crates/x) runs the shared store suite with no hook" in f
                   for f in check_conformance(root, stores)))
        write("crates/x/tests/postgres/conformance.rs",
              "// impl conformance::Writes for Hook {}\nfn t() { let s = \"impl Writes for Hook\"; }\n")
        expect("S7: a hook named in a comment or a string is no hook",
               any("with no hook" in f for f in check_conformance(root, stores)))
        write("crates/x/tests/postgres/conformance.rs",
              "use meridian_changes::conformance::{self, Writes};\nstruct Hook;\nimpl Writes for Hook {}\n")
        expect("S7: a store crate whose tests run the shared suite through its hook holds",
               check_conformance(root, stores) == [])
        (root / "crates/x/tests/postgres/conformance.rs").unlink()
        expect("S7: a store_crates name with no crate fails",
               any("no crates/*/Cargo.toml has that name" in f
                   for f in check_conformance(root, dict(stores, store_crates=["meridian-none"]))))

        # S11: a non-blocking send on a write path names where its loss is
        # counted and who re-sends it; what nothing re-sends is listed.
        paths = dict(cfg, write_paths=["crates/w/src/w.rs"])
        send = "        match tx.try_send(m) {\n            _ => {}\n        }\n"
        site = "fn f() {\n    {\n" + send + "    }\n}\n"
        said = "        // S11: counted in the subscription's drops; re-sent by the publisher's next beat\n"
        change({"crates/w/src/w.rs": site, "crates/w/src/v.rs": site}, "a site")
        expect("S11: a try_send on a write path with no comment fails",
               any("crates/w/src/w.rs:3: `try_send`" in f for f in check_write_paths(root, paths)))
        expect("S11: a module not listed is not a write path", check_write_paths(root, cfg) == [])
        write("crates/w/src/w.rs", site.replace(send, said + send))
        expect("S11: the comment over its statement holds", check_write_paths(root, paths) == [])
        write("crates/w/src/w.rs", site.replace("try_send(m) {", "try_send(m) { // S11: counted in drops; "
                                                "re-sent by the sweep"))
        expect("S11: the comment on its line holds", check_write_paths(root, paths) == [])
        write("crates/w/src/w.rs", site.replace(send, "        // S11: counted in drops\n" + send))
        expect("S11: a comment not in S11's form does not hold",
               any("crates/w/src/w.rs:4: `try_send`" in f for f in check_write_paths(root, paths)))
        write("crates/w/src/w.rs", site.replace(send, said + "        let x = 1;\n" + send))
        expect("S11: a comment over another statement does not hold",
               any("crates/w/src/w.rs:5: `try_send`" in f for f in check_write_paths(root, paths)))
        for token in ("try_reserve", "try_acquire", "try_acquire_owned", "try_lock"):
            write("crates/w/src/w.rs", site.replace("try_send", token))
            expect(f"S11: a {token} on a write path with no comment fails",
                   any(f"crates/w/src/w.rs:3: `{token}`" in f for f in check_write_paths(root, paths)))
        write("crates/w/src/w.rs", "// a tx.try_send(m) said only here\n#[cfg(test)]\nmod tests {\n"
                                   "    fn t() { tx.try_send(m); }\n}\n")
        expect("S11: a token in a comment, or in a test module, is not a site",
               check_write_paths(root, paths) == [])
        expect("S11: a write path that names no file here fails",
               any("names crates/w/src/gone.rs" in f
                   for f in check_write_paths(root, dict(cfg, write_paths=["crates/w/src/gone.rs"]))))
        listed = dict(paths, write_path_exceptions=[{"topic": "t.signed-in", "subscriber": "crates/w/src/v.rs",
                                                     "why": "INTERIM(v40): asked again from v40"}])
        expect("S11: an exception with its subscriber and its marker holds", check_write_paths(root, listed) == [])
        expect("S11: an exception with no marker fails",
               any("carries no `INTERIM(vNN): reason`" in f for f in check_write_paths(
                   root, dict(paths, write_path_exceptions=[{"topic": "t.x", "subscriber": "crates/w/src/v.rs",
                                                              "why": "later"}]))))
        expect("S11: an exception whose subscriber is not a file fails",
               any("is not a file here" in f for f in check_write_paths(
                   root, dict(paths, write_path_exceptions=[{"topic": "t.x", "subscriber": "crates/w/src/no.rs",
                                                              "why": "INTERIM(v40): asked"}]))))
        two = 'write_paths = ["crates/w/src/w.rs", "crates/w/src/v.rs"]\n'
        configured(two, "listed\n\nBaseline-Change: crates/w/src/v.rs writes")
        one = configured('write_paths = ["crates/w/src/w.rs"]\n', "drop one")
        expect("S11: a write path removed with no trailer naming it fails",
               any("no longer lists crates/w/src/v.rs" in f for f in check_baselines(root, dict(cfg, **one), "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "drop one\n\nBaseline-Change: crates/w/src/v.rs writes nothing now"], check=True)
        expect("S11: a write path removed with its trailer holds",
               not any("no longer lists" in f for f in check_baselines(root, dict(cfg, **one), "HEAD~1")))
        excepted = two + ('write_path_exceptions = [\n  { topic = "t.signed-in", subscriber = "crates/w/src/v.rs", '
                          'why = "INTERIM(v40): asked again from v40" },\n]\n')
        held_s11 = configured(excepted, "an exception")
        expect("S11: an exception added with no trailer fails",
               any("write_path_exceptions changed with no `Baseline-Change:`" in f
                   for f in check_baselines(root, dict(cfg, **held_s11), "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "an exception\n\nBaseline-Change: the sign-ins, until v40"], check=True)
        expect("S11: an exception added with a trailer not naming its topic fails",
               any("t.signed-in is new in tools/code-structure.toml's write_path_exceptions" in f
                   for f in check_baselines(root, dict(cfg, **held_s11), "HEAD~1")))
        subprocess.run(["git", *env, "-C", str(root), "commit", "-q", "--amend", "-m",
                        "an exception\n\nBaseline-Change: t.signed-in, nothing re-sends it until v40"], check=True)
        expect("S11: an exception added with its trailer naming it holds",
               not any("S11" in f for f in check_baselines(root, dict(cfg, **held_s11), "HEAD~1")))
        gone = configured(two, "the exception goes")
        expect("S11: an exception removed with no trailer fails",
               any("write_path_exceptions changed with no `Baseline-Change:`" in f
                   for f in check_baselines(root, dict(cfg, **gone), "HEAD~1")))

        # T5: what handed a request on stays out, each name planted in turn.
        plants = ("self.bus.hand_on(e)", "Bus::hand_on(&bus, e)", "owners::named_by_the_record(g)",
                  "bor::serve_opens(&bus, d)", "mover.handing_opens(o)", "moves::opens_handed_on(b)",
                  'let t = "platform.lake.internal.read-from-writer";', "meridian_bus::owners::hand_to(1)",
                  "hand_to_named(1)", "crate::owners::NOT_THIS_GROUPS", "owners::answered_here()",
                  "use meridian_bus::owners::{TAKE_SHARD, handed};", "h.get(WRITER_GROUP_HEADER)",
                  'h.get("Meridian-Writer-Group")', "b.request_to_group(t, e, w, 1)", "b.serve_group(t, q, 1, h)",
                  "bus.hand_writes_on(1, w)", "bus.route_writes_by(o)", "bus.hand_to_owner(1, t, e)",
                  "hand_unless_refusing(r, t, e)", "bus.stop_writing_here(l)", "bus.refuse_from_here()",
                  "bus.refused_once_fenced(t, h)", 'format!("{t} {NO_LONGER_WRITES}")', "serve(INTERNAL_RECORD)",
                  'serve("platform.lake.internal.record")', "bus.serve(INTERNAL_COMMAND, q, h)",
                  'bus.request("platform.book.internal.command", e)', 'get("http://a"); bus.hand_on(e);',
                  """get(r#"a "//" b"#, '"', "//"); bus.hand_on(e); // \"""")
        gone = tuple(name._replace(held=()) for name in NAMES)
        for plant in plants:
            write("crates/h/src/h.rs", f"fn f() {{\n    {plant}\n}}\n")
            expect(f"T5: `{plant}` in shipped code fails",
                   [f for f in check_hand_on(root, gone) if "crates/h/src/h.rs:2: " in f] != [])
        write("crates/bus/src/b.rs", "impl Bus {\n    pub fn hand_on(&self) {}\n}\n")
        expect("T5: the bus's `hand_on` defined again fails",
               any("crates/bus/src/b.rs:2: " in f for f in check_hand_on(root, gone)))
        write("crates/bus/src/b.rs", "")
        write("crates/h/src/h.rs", "// bus.hand_on(e)\nfn hand_on(q: &Q) {\n    q.0.hand_on();\n    scratch::answered_here(c);\n"
                                   "    self.handed(e);\n}\n#[cfg(test)]\nmod tests {\n    fn t() { bus.hand_on(e); }\n}\n")
        write("crates/sim/src/s.rs", "fn refuse_from_here() {}\n")
        expect("T5: another's function of the name, a comment, a test and the simulation hold",
               check_hand_on(root, gone) == [])
        opened = "#[cfg(test)]\nmod tests {\n    fn t() { split('{', \"http://{\", r#\"{\"{\"#); } // {\n}\n"
        write("crates/h/src/h.rs", opened + "fn f() { bus.hand_on(e); }\n")
        expect("T5: code after a test module whose literals open braces is read",
               any("crates/h/src/h.rs:5: " in f for f in check_hand_on(root, gone)))
        kept = tuple(name._replace(held=("crates/h/src/h.rs",)) for name in NAMES if "header" in name.said)
        held = "fn f() { b.serve_group(t, q, 1, h); }\n"
        for says, marker in (("no marker", ""), ("a marker of another end", "// INTERIM(v32): the hand-on, until later\n"),
                             ("a marker of another thing", "// INTERIM(v32): the stream, until A2\n")):
            write("crates/h/src/h.rs", marker + held)
            expect(f"T5: a name in its listed file with {says} fails",
                   any("with no `INTERIM(vNN)" in f for f in check_hand_on(root, kept)))
        write("crates/h/src/h.rs", "// INTERIM(v32): the hand-on, until A2\n" + held)
        expect("T5: a name in its listed file with its marker holds", check_hand_on(root, kept) == [])
        write("crates/h/src/h.rs", "fn f() {}\n")
        expect("T5: a listed file that no longer holds the name fails",
               any("no longer holds" in f for f in check_hand_on(root, kept)))

        # T20: the register, by what it held of the interim identity and holds of the login `runtime`.
        login = "v33\tcrates/member/src/broker/runtime_32_0.rs\tthe login `runtime` is kept until v33\n"
        for planted, holds in ((login, True), ("", False),
                               (login + "v32\tcrates/bus/src/inbox.rs\tthe credential that asked\n", False),
                               (login + "v32\tcrates/lake/src/tests/shards.rs\tdeleted with the reply-inbox check.\n", False),
                               (login + "v32\tcrates/bus/src/sender.rs\tthe four ask on `_INBOX.runtime.`\n", False),
                               (login + "v32\tcrates/bus/src/nats.rs\tthe lake's hand-on, until A2\n", True)):
            write("tools/interims.tsv", planted)
            expect(f"T20: a register of {planted.splitlines()[1:] or planted!r} {'holds' if holds else 'fails'}",
                   (check_sender_rows(root, cfg) == []) == holds)

    for name in failed:
        print(f"FAIL  {name}", file=sys.stderr)
    if failed:
        print(f"code-structure self-test FAILED: {len(failed)} of {cases}", file=sys.stderr)
        return 1
    print(f"code-structure self-test OK: {cases} cases, each check red on its planted violation")
    return 0
