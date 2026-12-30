"""The cases of a standby's word that stands at a roll's first look and
that its log's tail no longer reaches (standing_words.py). Run by
`rollout.py --self-test`, beside rolls_self_test.py, which is at its size.

The lines are the ha upgrade run's of 2026-12-30 on this Mac, on this
checkout at 6aa7246f (the roll's kept logs): conductor-5fb685c6cd-76zdr,
this checkout's, under the rolled-back broker from 03:14:59, its login
refused every two seconds until the second upgrade's broker took it at
03:28:58; the rollback watched for 866 s; the second upgrade's first look
about 03:28:08, a member of its release holding the Lease 50 s on. The fake
kubectl gives a read its last `--tail` lines, as the kubelet does.
"""

import calendar
import json
import time
from types import SimpleNamespace

import rolls
from rolls_self_test import FULL, OURS, Checks, pod

WHO, OTHER = "conductor-5fb685c6cd-76zdr", "conductor-5fb685c6cd-mtpxf"
NO_WORD = "its log gives no word of its readiness for 50.0s"


def at(clock):
    """A time of 2026-12-30, "03:15:00.010008", as the watch's clock counts it."""
    whole, _, part = clock.partition(".")
    return calendar.timegm(time.strptime(f"2026-12-30T{whole}", "%Y-%m-%dT%H:%M:%S")) + float(f"0.{part or 0}")


def line(clock, said):
    return (at(clock), f"2026-12-30T{clock}Z 2026-12-30T{clock}Z {said}")


def its_log():
    """What the copy said, in order: its three words, each failed login
    and each owner map not read through the rollback, and its two words on
    the second upgrade's broker."""
    said = [line("03:14:47.289659", " INFO meridian_member::member::asked: a standby: ready, it could take the lease connection=2"),
            line("03:14:59.809934", " INFO meridian_member::member::asked: a standby: not ready, it has no connection to the "
                                    "broker now connection=2"),
            line("03:15:00.010008", " WARN meridian_member::member::asked: a standby: not ready, the broker refuses its login "
                                    "connection=2")]
    for n in range(418):
        clock = time.strftime("%H:%M:%S", time.gmtime(at("03:15:02") + 2 * n))
        said.append(line(f"{clock}.000001", "ERROR async_nats::connector: authorization violation error=nats: authorization violation"))
        if n % 8 == 0:
            said.append(line(f"{clock}.000002", " WARN meridian_bus::routing::reading: the owner map was not read"))
    return said + [
        line("03:28:58.232202", " INFO meridian_member::member::asked: a standby: not ready, nothing asked yet on this connection "
                                "connection=3"),
        line("03:28:58.543807", " INFO meridian_member::member::asked: a standby: ready, it could take the lease connection=3")]


def copy(name, ready, uid):
    made = pod(name, OURS, ready=ready, component="conductor")
    made["metadata"]["uid"] = uid
    return made


def both_rolls(last="03:27:30", again="u-76zdr", restarted=False):
    """`Rolls` driven as e2e/failover/run.py drives it over the rollback and
    the second upgrade, three looks each: the second upgrade's checks. The
    rollback's last look is at `last`; the copy's uid in the second upgrade
    is `again`; `restarted`, its container started again between the two,
    its log beginning there."""
    now, log = {"at": at("03:14:40"), "second": False}, its_log()

    def kubectl(args, **_):
        if "annotate" in args:
            return SimpleNamespace(returncode=0, stdout="annotated")
        second, held = now["second"], now["second"] and now["at"] >= at("03:28:58")
        if "pods" in args or "jobs" in args:
            items = [copy(WHO, now["at"] < at("03:15:00") or now["at"] >= at("03:29:20"), again if second else "u-76zdr"),
                     copy(OTHER, bool(held), "u-mtpxf")] if "pods" in args else []
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": items}))
        if "leases" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-conductor"}, "spec": {"holderIdentity": f"{OTHER}_17" if held else ""}}]}))
        tail = next((int(arg.partition("=")[2]) for arg in args if arg.startswith("--tail=")), None)
        since = at("03:28:00") if restarted and second else 0
        lines = [said for when, said in log if since <= when <= now["at"]] if WHO in args and "--previous" not in args else []
        return SimpleNamespace(returncode=0 if lines else 1, stdout="\n".join(lines[-tail:] if tail else lines))
    run = rolls.Rolls("ns", "fo", FULL, OURS, ("conductor",), ("conductor",), run=kubectl, say=lambda said: None,
                      threaded=False, published=lambda: "", kept_at=None, clock=lambda: now["at"],
                      wait=lambda seconds: now.update(at=now["at"] + seconds))
    first, s = Checks(), Checks()
    run.begin(first, "the rollback")
    now["at"] = at("03:15:05")
    run.watch.look()
    now["at"] = at(last)
    run.end(first, "the rollback", broker=False)
    now.update(at=at("03:28:08"), second=True)
    run.begin(s, "the second upgrade", nobody=("conductor",))
    now["at"] = at("03:28:58")
    run.watch.look()
    now["at"] = at("03:29:22")
    run.end(s, "the second upgrade", upgrade=True)
    return [what for what in s.failed() if "no standby of the upgraded release was not ready beside" in what and WHO in what]


def a_word_standing_at_a_rolls_first_look_survives_the_tail(holds):
    slow = both_rolls()
    holds(slow == [], True, "the red run's lines: the copy's word that the broker refuses its login, said in the rollback and "
          f"read by its watch, stands at the second upgrade's first look though its log's tail begins after it ({slow})")
    # Nothing is carried that this roll's reads do not join to: the fault is the one it was.
    for what, how in (("the rollback's last read of it before its log's tail begins", {"last": "03:15:05"}),
                      ("the pod made again under its name", {"again": "another"}),
                      ("its container started again since the rollback", {"restarted": True})):
        slow = both_rolls(**how)
        holds(len(slow) == 1 and NO_WORD in slow[0], True, f"planted: {what}, and no word of its readiness is a fault ({slow})")


def self_test(holds):
    a_word_standing_at_a_rolls_first_look_survives_the_tail(holds)
