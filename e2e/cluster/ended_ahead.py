"""Whether a published pod's restart in a second upgrade is its store's
crash loop on a schema ahead of it, going on from the rollback (rolls.py,
`restarts_as_ruled`; the decisions log, 2026-12-25).

Whose words they are is shown by the kubelet's times, not by the restart
count. The watch files nothing under a count: a read made late in a look is
of whichever container runs by then, and the look's pod list may still give
the count before (PR CI 51838813698, where such a read gave nothing, and
51854459808, where it gave the next container's first line). Each line
kubectl gives with `--timestamps` begins with the time the node's runtime
took it, and the pod's status gives when the container that last ended
started and finished, by the same clock, in whole seconds. A line is taken
as the pipe is drained, which may be after the process ended, so the times
reach one second past the second it finished in. Containers of a crash loop
are the kubelet's back-off apart, 10 s and more, but for a pod's first
restart, which has none: the one before may have said a line in the second
the ended one started in, and the latest line by its time is never that one.
"""

import calendar
import re
import time

# What the kubelet answers for a container's words before its restart once
# it no longer has them (CI run 51541545223; PR CI 51739735267).
UNRETRIEVABLE = "unable to retrieve container logs"
# What a component says as it refuses a schema ahead of it.
SCHEMA_AHEAD = "newer than this binary understands"
# A line's first time, the kubelet's: its second, and the rest of it. A read
# may give the kubelet's answer for a container it no longer has and a line
# behind it with no newline between (PR CI 51854459808, the job's log, 898):
# that answer is set aside.
STAMP = re.compile(rf"(?:{UNRETRIEVABLE} for \S*?)?(\d{{4}}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z(?: |$)")
# How far past the second a container finished in its lines may be taken.
PAST = 1


def second(stamp):
    """A status's time, or a line's, as the clock's whole seconds: None
    where it is none."""
    try:
        return calendar.timegm(time.strptime(stamp.removesuffix("Z"), "%Y-%m-%dT%H:%M:%S"))
    except (AttributeError, ValueError):
        return None


def within(lines, ran):
    """Of `lines`, those the kubelet took from the start `ran` gives, a
    container's `(startedAt, finishedAt)`, to PAST the end of the second it
    finished in, in the order of their times, whatever order they were read
    in. A line with no readable time counts for nothing, and none does where
    either time is not readable."""
    start, finish = (second(each) for each in (*ran, None, None)[:2])
    timed = [(STAMP.match(line), line) for line in lines]
    timed = [((second(at.group(1)), float(at.group(2) or 0)), line) for at, line in timed if at]
    return [line for at, line in sorted(timed, key=lambda each: each[0])
            if None not in (start, finish, at[0]) and start <= at[0] <= finish + PAST]


def judged_in(roll, held, ours):
    """What a rollback leaves for the upgrade after it of the restarts it
    judged, by `(pod uid, container, restart count)`: of each pod off this
    checkout's image (`ours`) of a workload the rollback `held` to ending
    on a schema ahead of it (rollout.refused_as_ruled), or of its reader,
    the container that last ended as the roll's last look gave it, none
    running since: its exit code, its two times, the latest word the watch
    read within them (the lines read at its restart, and those kept while
    the pod was not ready), and the `verdict`, "" where it is the ruled one
    (exit 1, that word saying SCHEMA_AHEAD), else what it is in its place.
    The kubelet counts a container's restart when it starts the next, so
    the rise to the count after this one, seen in the next roll, tells of
    this same end and of no other (`ended_ahead`, "judged")."""
    record = {}
    for name, pod in ((roll.get("last") or {}).get("pods") or {}).items():
        if ours in pod["images"] or pod.get("job") or pod["component"].removesuffix("-reader") not in held:
            continue
        for container, (count, code) in pod["runs"].items():
            if count < 1 or pod.get("began", {}).get(container) is not None:
                continue
            ran = [each for each in pod.get("ended", {}).get(container) or () if each]
            read = [line for e in roll["events"] if e["what"] == "restarted" and (e["who"], e["container"]) == (name, container)
                    for line in e["said"]] + [line for uid, c, line in roll.get("words", {}).get(name, ())
                                              if (uid, c) == (pod["uid"], container)]
            words = within(read, ran)[-1:]
            record[(pod["uid"], container, count)] = {"who": name, "exit": code, "ran": ran, "words": words, "verdict": (
                f"ended with exit {code}" if code != 1 else "the rollback's watch read no word of it within its times"
                if not words else "" if SCHEMA_AHEAD in words[0] else f"its latest word was \"{words[0][-160:]}\"")}
    return record


def ended_ahead(roll, event, pod, ahead):
    """`(way, unshown)`: how a published pod's restart in a second upgrade is
    shown to be its store's crash loop on a schema ahead of it, going on from
    the rollback; or "" and the first condition not shown, to end its fault.
    All of: its store one of `ahead` (the moved stores' workloads the rollback
    held, by name) or that store's reader; the pod there at the roll's first
    look, not made in it, and restarted at least once by then; one exit in the
    event, with 1, as the pod's status says; and its words saying SCHEMA_AHEAD,
    one of three ways. "last": the ended container's last words, read at the
    restart. "judged": where no last word was read, or the kubelet no longer
    had them and the watch kept none, the verdict the rollback left of that
    same container (`judged_in`: this pod's uid, this container, the count
    before this restart), where it is the ruled one and of this container:
    the event's two times and exit code are the record's (the rollback's
    last look may catch the next container counted and not yet running, its
    record then a count too high; an event without both times goes by its
    own words); a record with another verdict, or none, is the fault, in its words: a higher count, and the
    same count on another pod, have no record and are shown by their own
    words or not at all (the decisions log, 2026-12-26, 1226c Q4). "kept": where the kubelet answered those with UNRETRIEVABLE and
    nothing else, or no last word was read and the rollback's verdict of that
    same container is the ruled one (PR CI 52677435146: the record stood
    only where the watch had read nothing of it within its times, or
    something else), of every line the watch read of this pod (its uid) and this
    container in the roll, those within the ended container's own times
    (`within`), as the pod's status gave them in the pod list of the look
    that saw the restart (the event's `ran`, kept there with its exit code:
    every later look overwrites the pod's status), the latest of them by its
    time saying it. Words of another container or pod, a status without both
    times, or last words read that say something else, show nothing, and the
    fault says which."""
    first, ran = roll["first"]["pods"].get(event["who"]), [each for each in event.get("ran") or () if each]
    said = [line for line in event["said"] if line.strip()]
    kept = within([line for uid, container, line in roll.get("words", {}).get(event["who"], ())
                   if uid == pod.get("uid") and container == event["container"]], ran)
    last, times = any(SCHEMA_AHEAD in line for line in said), len(ran) == 2 and f"{ran[0]} to {PAST} s past the end of {ran[1]}"
    key = (pod.get("uid"), event["container"], event.get("count", 0) - 1)
    record = roll.get("judged", {}).get(key)
    same = bool(record) and len(ran) == 2 and (ran, event["exit"]) == (record["ran"], record["exit"])
    agreed = same and not record["verdict"]
    judged = agreed and SCHEMA_AHEAD not in (kept or [""])[-1]
    named = f"that container ({', '.join(map(str, key[:2]))}, restart count {key[2]})"
    left = (f"; the rollback left no verdict on {named}" if not record else
            f"; the rollback's verdict on {named} was: {record['verdict']}" if record["verdict"] else
            f"; the rollback left a verdict on {named}, and the look that saw this restart did not give both times of "
            f"the container it ended" if len(ran) != 2 else
            f"; the rollback's verdict on {named} is of one that ran {' to '.join(record['ran'])} and ended with exit "
            f"{record['exit']}, and this one ran {' to '.join(ran)} and ended with exit {event['exit']}" if not same else "")
    unshown = next((why for shown, why in (
        (pod.get("component", "").removesuffix("-reader") in ahead, "its store is not one the rollback held as moved"),
        (first and first["uid"] == pod.get("uid"), "the pod was not there at the roll's first look"),
        (first and first["runs"].get(event["container"], (0, None))[0] >= 1, "it had not restarted by the roll's first look"),
        # Two ends between two looks are a fault on a correct run too: only the last one's words, times and exit can be
        # read. The kubelet's back-off keeps them 10 s and more apart but for a pod's first, so it takes looks that far apart.
        (event["by"] == 1 and event["exit"] == 1, "one exit with 1 is wanted"),
        (last or said and all(UNRETRIEVABLE in w for w in said) or agreed and not said,
         f"its last words {'say something else' if said else 'were not read' + left}"),
        (last or judged or SCHEMA_AHEAD in (kept or [""])[-1], "the kubelet no longer had its last words, and " + (
            "the pod's status, at the look that saw the restart, did not give both times of its ended container" if not times else
            f"the latest the watch read of this container within its times, {times}, is \"{kept[-1][-160:]}\"" if kept
            else f"the watch read no line of this container within its times, {times}") + left)) if not shown), "")
    return (("" if unshown else "last" if last else "judged" if judged else "kept"),
            unshown and f"; nor shown to be its store's crash loop on a schema ahead of it since the rollback: {unshown}")
