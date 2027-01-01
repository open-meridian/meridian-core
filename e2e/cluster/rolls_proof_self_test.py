"""The cases of a published writer's proof said more lines back than the
watch keeps of an ended container (rolls_published.py, `earlier`). Run by
`rollout.py --self-test`, beside rolls_self_test.py, which is at its size.

The lines are the ha upgrade run's of 2026-12-30 on this Mac, on this
checkout at 6aa7246f (the first upgrade's kept logs): the published
lake-77b8c78b94-5sx7r ended with exit 75 at 03:10:35, fenced by another
member's Lease, its 400 kept lines beginning at 03:06:42 with no line of
its seat, and was refused; the published conductor-665c658584-wp9x4,
fenced the same way with 218 lines, its seat among them, was allowed. The
lake's own seat line was cut and is in no kept log: the conductor's, of
the same release and run (03:04:43), stands for its form. The fake kubectl
gives a read its last `--tail` lines, as the kubelet does.
"""

import json
from types import SimpleNamespace

import rolls
import rolls_published
from rolls_self_test import THEIRS, pod

WHO = "lake-77b8c78b94-5sx7r"
SEAT = ("2026-12-30T03:04:43.033026689Z 2026-12-30T03:04:43.032758Z  INFO meridian_member::member: took the seat through the "
        "ownership record component=\"lake\" generation=2 epoch=4 items=0")
FENCED = ("2026-12-30T03:10:35.232448648Z 2026-12-30T03:10:35.229399Z ERROR meridian_member::member: stepping down: this member "
          "no longer writes component=\"lake\" why=\"another member (fo-meridian-runtime-lake-77b8c78b94-qfqld_18f5e9112aec1e7f) "
          "holds the lease\"")
RENEWED = ("2026-12-30T03:10:21.427265392Z 2026-12-30T03:10:21.426856Z  INFO meridian_member::member: the lease is renewed again; "
           "this writer wrote on under its epoch meanwhile component=\"lake\" unrenewed_s=10")


def batches(count):
    """`count` of the lake's lines of a batch, one a half second, from 03:06:42."""
    return [f"2026-12-30T03:{(402 + n // 2) // 60:02d}:{(402 + n // 2) % 60:02d}.{5 * (n % 2)}00000000Z  INFO "
            f"meridian_lake::service: a batch recorded and published lake_record_to_delivery_ms=329 recorded=1 restated=0"
            for n in range(count)]


def restarted(log, later=None):
    """`(the restart as a Watch keeps it, the reads asked of the ended
    container)`: the published lake's writer seen ended with exit 75 at a
    roll's second look, its ended container's log `log`; `later` what a
    read with no `--tail` gives where that is another log."""
    now, asked = {"at": 0}, []

    def kubectl(args, **_):
        if "pods" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                pod(WHO, THEIRS, restarts=now["at"], ended=75 if now["at"] else None, component="lake")]}))
        if "leases" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": []}))
        if "--previous" not in args:
            return SimpleNamespace(returncode=1, stdout="")
        asked.append([arg for arg in args if arg.startswith("--tail=")])
        tail = next((int(arg.partition("=")[2]) for arg in args if arg.startswith("--tail=")), None)
        lines = log[-tail:] if tail else log if later is None else later
        return SimpleNamespace(returncode=0 if lines else 1, stdout="\n".join(lines))
    watch = rolls.Watch("ns", "fo", run=kubectl, clock=lambda: 100.0 + now["at"])
    watch.look()
    now["at"] = 1
    watch.look()
    return next(e for e in watch.roll["events"] if e["what"] == "restarted"), asked


def judged(event):
    """Why the restart is a fault as `Published` judges it, three pods of
    the database's set replaced in the roll; nothing where allowed."""
    return rolls_published.Published(rolls_published.LACKING, {"database": ["database-0", "database-1", "database-2"], "broker": []},
                                     ("lake",), lambda line: False).restart("lake", event)


def a_proof_said_before_the_kept_lines_is_looked_for_in_the_whole_log(holds):
    whole = [SEAT, *batches(420), RENEWED, FENCED]
    event, asked = restarted(whole)
    holds(len(event["said"]) == rolls.BEFORE and event["said"] == whole[-rolls.BEFORE:]
          and not any(rolls_published.SEATED in line for line in event["said"]), True,
          f"the red run's lines: the ended container's kept lines are its last {rolls.BEFORE} still, its seat not among them")
    holds(judged(event) == "", True, "and its seat, said 422 lines before it was fenced, is found in its whole log: allowed as the "
          "conductor fenced the same way was")
    holds(asked == [[f"--tail={rolls.BEFORE}"], []], True, f"by one more read of the ended container, of its whole log ({asked})")
    # The same words are wanted, of the same container.
    event, _ = restarted([*batches(421), RENEWED, FENCED])
    holds("nor its being fenced after its own seat" in judged(event), True, "planted: no seat said in its whole log, and it fails")
    event, _ = restarted([*batches(421), RENEWED, FENCED], later=[SEAT, *batches(430), RENEWED])
    holds("nor its being fenced after its own seat" in judged(event), True,
          "planted: the whole read is of a log that does not end with the kept lines, another container's, and shows nothing")
    event, _ = restarted([SEAT, *batches(420), RENEWED, FENCED.replace("ERROR meridian_member::member", "ERROR meridian_lake")])
    holds("nor its being fenced after its own seat" in judged(event), True, "planted: its seat found, and the error another's: fails")
    # A log the kept lines hold whole is read once, as it was.
    event, asked = restarted([SEAT, *batches(216), FENCED])
    holds(judged(event) == "" and asked == [[f"--tail={rolls.BEFORE}"]], True,
          f"the conductor's case: 218 lines, kept whole, read once and allowed ({asked})")


def self_test(holds):
    a_proof_said_before_the_kept_lines_is_looked_for_in_the_whole_log(holds)
