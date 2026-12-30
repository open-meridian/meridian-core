"""tools/check_internal_topics.py's self-test: a clean tree passes, and each
planted literal no internal row matches fails, naming its file.

Run by `python3 tools/check_internal_topics.py --self-test`.
"""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile

from check_internal_topics import TOPICS, unlisted

ROWS = ["platform.lake.internal.record", "platform.lake.internal.changes.{partition}",
        "platform.book.internal.raise-shard.{group}", "platform.lake.internal.raise-shard.{group}",
        "platform.lake.internal.write-ahead.{instance}.{key}"]
CLEAN = '''\
//! platform.analytics.internal.unlisted, in prose.
pub const RECORD: &str = "platform.lake.internal.record";
/* platform.analytics.internal.unlisted
   /* nested */ still prose: platform.analytics.internal.unlisted */
fn changes(partition: u32) -> String {
    format!("platform.lake.internal.changes.{partition}")
}
fn raise(domain: &str, group: &str) -> String {
    format!("platform.{domain}.internal.raise-shard.{group}")
}
fn raise_topic(domain: &str) -> String {
    format!("platform.{domain}.internal.raise-shard")
}
const STREAM: &str = "platform.lake.internal.write-ahead.>";
const TAIL: &str = "platform.lake.internal.changes.*";
#[cfg(test)]
mod tests {
    const FIXTURE: &str = "platform.analytics.internal.unlisted";
}
'''
LIVE = "crates/a/src/lib.rs"


def self_test() -> int:
    failures: list[str] = []

    def run(files: dict[str, str]) -> list[str]:
        with tempfile.TemporaryDirectory() as scratch:
            root = pathlib.Path(scratch)
            rows = [{"topic": row, "subject_form": "internal"} for row in ROWS]
            rows.append({"topic": "platform.lake.query.read-dataset", "subject_form": "request"})
            for rel, text in {TOPICS: json.dumps({"rows": rows}), **files}.items():
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                (root / rel).write_text(text, encoding="utf-8")
            return unlisted(root)

    found = run({LIVE: CLEAN, "crates/a/src/tests.rs": 'const X: &str = "platform.lake.internal.gone";\n',
                 "crates/a/tests/bus.rs": 'const X: &str = "platform.lake.internal.gone";\n'})
    if found:
        failures.append(f"the clean tree fails: {found}")

    cases = [
        ("a planted literal in live code", 'const X: &str = "platform.analytics.internal.unlisted";\n'),
        ("a literal after a test module", CLEAN + 'const X: &str = "platform.analytics.internal.unlisted";\n'),
        ("a placeholder domain no row has the rest of",
         'fn x(domain: &str) -> String { format!("platform.{domain}.internal.unlisted") }\n'),
        ("a row's subject with a segment more", 'const X: &str = "platform.lake.internal.record.extra";\n'),
        ("a request row's subject written internal", 'const X: &str = "platform.lake.internal.read-dataset";\n'),
        ("a tail no row is under", 'const X: &str = "platform.lake.internal.record.>";\n'),
        ("a row less a last token that is no group's",
         'const X: &str = "platform.lake.internal.changes";\n'),
    ]
    for label, planted in cases:
        found = run({LIVE: CLEAN, "crates/b/src/lib.rs": planted})
        if not any(line.startswith("crates/b/src/lib.rs:") for line in found):
            failures.append(f"{label} passes, or fails without naming its file: {found}")

    if failures:
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        print(f"check-internal-topics self-test FAILED: {len(failures)}", file=sys.stderr)
        return 1
    print(f"check-internal-topics self-test OK: the clean tree passes, {len(cases)} planted literals each "
          "fail naming their file")
    return 0
