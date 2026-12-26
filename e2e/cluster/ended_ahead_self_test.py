"""The cases of a published copy's restart in a second upgrade that the
rollback before it already judged (ended_ahead.py, `judged_in` and the
"judged" way; the decisions log, 2026-12-26, batch 1226c, Q4). Run by
`rollout.py --self-test`, beside rolls_self_test.py, which is at its size.

The figures are PR CI 51900842543's (the ha upgrade job, 160470314157):
conductor-c5cb97bf7-bz54b, of the rolled-back release, restarted three
times in the rollback's watch (+10 s, +30 s, +50 s), each time on the schema
ahead of it, the last saying so at 05:37:53.67; the second upgrade's watch
saw its count rise once more at +44 s, the pod going, and read no last
words. The count's rise to 4 tells that the container of count 3 ended: the
one the rollback read. Its status's two times were not printed by that run:
05:37:53 for both is taken from its line's own time.
"""

import json
from types import SimpleNamespace

import rolls
from ended_ahead import judged_in
from rolls_self_test import FULL, OURS, THEIRS, Checks, pod

WHO, UID = "conductor-c5cb97bf7-bz54b", "febe3d9e-a7be-4f9a-89a9-ed139c78c12d"
AHEAD = ("2026-12-26T05:37:53.674020300Z 2026-12-26T05:37:53.673907Z ERROR meridian_conductor: the configuration "
         f"store's database is at schema version 49, which is {rolls.SCHEMA_AHEAD} (47).")
OTHER = "2026-12-26T05:37:53.674020300Z ERROR meridian_conductor: the key could not be read"
RAN = ("2026-12-26T05:37:53Z", "2026-12-26T05:37:53Z")


def copy(count, name=WHO, uid=UID, image=THEIRS, code=1, ran=RAN, going=False, running=False):
    """The rolled-back release's conductor as a look's pod list gives it,
    at restart count `count`, its last container ended `ran`."""
    made = pod(name, image, ready=False, going=going, restarts=count, ended=code if count else None,
               component="conductor", ran=ran)
    made["metadata"]["uid"] = uid
    if running:
        made["status"]["containerStatuses"][0]["state"] = {"running": {"startedAt": "2026-12-26T05:37:54Z"}}
    return made


def rolled_back(said=(AHEAD,), held=("conductor",), **how):
    """The record a rollback leaves (`judged_in`) of a roll whose last look
    saw the copy at count 3, its restart to it read as `said`."""
    last = rolls.look([copy(3, **how)], [], 150.0)
    events = [{"at": 150.0, "what": "restarted", "who": WHO, "container": "conductor", "by": 1, "count": 3, "exit": 1,
               "runtime": True, "said": list(said)}]
    return judged_in({"last": last, "events": events, "words": {}}, held, OURS)


def upgraded_again(record, said=(), count=4, uid=UID, by=1, ran=RAN, code=1):
    """`ended_ahead` of the second upgrade's restart to `count`, the copy
    there at its first look at count 3, the rollback's `record` carried."""
    roll = {"first": {"pods": {WHO: {"uid": uid, "runs": {"conductor": (count - by, 1)}}}}, "words": {}, "judged": record}
    return rolls.ended_ahead(roll, {"who": WHO, "container": "conductor", "by": by, "count": count, "exit": code,
                                    "ran": list(ran), "said": list(said)}, {"component": "conductor", "uid": uid},
                             ["conductor"])


def both_rolls(held=("conductor",), second=4, again=UID, then=RAN):
    """`Rolls` driven as e2e/failover/run.py drives it over a rollback and
    the upgrade after it, two looks each: the second upgrade's checks."""
    looks = [[copy(2, ran=("2026-12-26T05:37:28Z",) * 2)], [copy(3)], [copy(3, uid=again)],
             [copy(second, uid=again, going=True, ran=then)]]
    now = {"at": 0, "waited": 0}

    def kubectl(args, **_):
        if "annotate" in args:
            return SimpleNamespace(returncode=0, stdout="annotated")
        if "pods" in args or "jobs" in args:
            items = [pod("bor-old-1", THEIRS), *looks[now["at"]]] if "pods" in args else []
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": items}))
        if "leases" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"items": [
                {"metadata": {"name": f"{FULL}-{c}"}, "spec": {"holderIdentity": held_by}}
                for c, held_by in (("bor", "bor-old-1_17"), ("conductor", ""))]}))
        # The rollback read the ended container's words; the second upgrade, the pod going, none.
        lines = [AHEAD] if "--previous" in args and now["at"] == 1 else []
        return SimpleNamespace(returncode=0 if lines else 1, stdout="\n".join(lines))
    run = rolls.Rolls("ns", "fo", FULL, OURS, ("bor", "conductor"), ("bor", "conductor"), run=kubectl,
                      say=lambda line: None, threaded=False, published=lambda: "", kept_at=None,
                      clock=lambda: 100.0 + now["at"] + now["waited"],
                      wait=lambda seconds: now.update(waited=now["waited"] + seconds))
    first, s = Checks(), Checks()
    run.begin(first, "the rollback")
    now["at"] = 1
    run.end(first, "the rollback", but=held, broker=False)
    now["at"] = 2
    run.begin(s, "the second upgrade", nobody=("conductor",), ahead=("conductor",))
    now["at"] = 3
    run.end(s, "the second upgrade", upgrade=True)
    return s, first


def restarted(s):
    return [what for what in s.failed() if "no container of the runtime restarted" in what]


def a_restart_the_rollback_judged_is_not_judged_again_and_any_other_is(holds):
    record = rolled_back()
    holds(list(record) == [(UID, "conductor", 3)] and record[(UID, "conductor", 3)]["verdict"] == ""
          and record[(UID, "conductor", 3)]["words"] == [AHEAD], True,
          f"the rollback leaves its verdict on the copy's last ended container by pod uid, container and restart count, "
          f"with its words ({record})")
    way, unshown = upgraded_again(record)
    holds((way, unshown) == ("judged", ""), True, "the red run's figures: the count's rise to 4, no last words read, is the end "
          "the rollback judged at count 3, and is not judged again")
    # That record missing: red.
    way, unshown = upgraded_again({})
    holds(way == "" and "its last words were not read" in unshown and "left no verdict" in unshown
          and f"{UID}, conductor, restart count 3" in unshown, True, f"planted: no record of the rollback's is a fault, said ({unshown})")
    # A higher count, or the same count on another pod: judged, by its own words.
    for what, how in (("a higher count", {"count": 5}), ("the same count on another uid", {"uid": "another"})):
        way, unshown = upgraded_again(record, **how)
        holds(way == "" and "left no verdict" in unshown, True, f"planted: {what}, its last words not read, fails ({unshown})")
        holds(upgraded_again(record, said=[AHEAD], **how)[0] == "last", True, f"{what} is judged by its own last words")
    holds(upgraded_again(record, by=2, count=5)[0] == "", True, "planted: two exits between two looks, one of them the judged one, fails")
    # The record is of one container, by its two times and its exit code: the rollback's last look may have caught
    # the next one counted and not yet running, and its record would then sit one count too high (1226c Q4, amended).
    for what, how, why in (("times that differ", {"ran": ("2026-12-26T05:38:44Z", "2026-12-26T05:38:45Z")}, "and this one ran"),
                           ("times missing", {"ran": ()}, "did not give both times"),
                           ("one time missing", {"ran": RAN[:1]}, "did not give both times"),
                           ("an exit code that differs", {"code": 137}, "one exit with 1 is wanted")):
        way, unshown = upgraded_again(record, **how)
        holds(way == "" and why in unshown, True, f"planted: {what} is not the end the rollback judged, and fails ({unshown})")
    holds(upgraded_again(record, said=[AHEAD], ran=())[0] == "last", True, "and with no times it goes by its own words")
    # The record does not speak over words that were read.
    way, unshown = upgraded_again(record, said=[OTHER])
    holds(way == "" and "say something else" in unshown, True, f"planted: last words read that say something else fail ({unshown})")
    holds(upgraded_again(record, said=[AHEAD])[0] == "last", True, "and words read that say the schema are shown by themselves")
    # A verdict that is not the ruled one is carried, with its words.
    for what, how, why in (("another exit code", {"code": 75}, "ended with exit 75"),
                           ("other words", {"said": (OTHER,)}, "the key could not be read"),
                           ("no word read within its times", {"said": ()}, "read no word of it")):
        bad = rolled_back(**how)
        way, unshown = upgraded_again(bad)
        holds(way == "" and why in unshown and "the rollback's verdict" in unshown, True,
              f"planted: the rollback's record of {what} is a fault here, in its words ({unshown})")
    # What the rollback leaves no record of.
    for what, how in (("a container still running at its last look", {"running": True}),
                      ("a store it did not hold to a schema ahead", {"held": ("bor",)}),
                      ("a pod of this checkout's image", {"image": OURS})):
        holds(rolled_back(**how) == {}, True, f"no record is left of {what}")
    # Through `Rolls`: the rollback's end keeps the record, the next roll's begin carries it.
    s, first = both_rolls()
    holds(restarted(s) == [] and any("judged in the rollback" in note and AHEAD[-60:] in note for note in s.noted)
          and any("kept for the roll after it" in note and UID in note for note in first.noted), True,
          f"the red run's two rolls: the restart is allowed, and said with the rollback's words ({s.failed()} {s.noted} {first.noted})")
    for what, how in (("the rollback held nothing to a schema ahead", {"held": ()}), ("a count two higher", {"second": 5}),
                      ("the pod made again under its name", {"again": "another"}),
                      ("the ended container's times another's", {"then": ("2026-12-26T05:38:44Z",) * 2})):
        holds(len(restarted(both_rolls(**how)[0])) == 1, True, f"planted: {what} fails")


def self_test(holds):
    a_restart_the_rollback_judged_is_not_judged_again_and_any_other_is(holds)
