"""A standby's words of its readiness that stand at a roll's first look:
from when one there and not ready is timed (`standing_from`), and those the
roll before read of it, which its log's tail may no longer reach
(`left_standing`, `carried`). Beside rolls.py, which is at its size.

A standby says a word of its readiness once each time that changes, and no
more until the next change (rolls.py, WORDS). The watch reads a pod's last
400 lines (rolls.BEFORE). A copy refused by a rolled-back broker says so
once and then logs each failed login: in the ha upgrade run of 2026-12-30,
on this checkout at 6aa7246f, conductor-5fb685c6cd-76zdr said "not ready,
the broker refuses its login" at 03:15:00, the rollback lasted 866 s, and
the second upgrade's first read of it, 03:28, began after that word: "no
word of its readiness" for 50 s, a fault, of a copy whose word stood.
"""


def standing_from(readiness, began):
    """`(when, which)`: from when a copy there and not ready at a roll's
    first look (`began`) is timed, by its words of its readiness before it
    (`of_readiness`); that look where it said none by then. The first word of
    its last stretch not ready; or its last word, where that is "ready" and its pod is not.
    What it said before is the roll before's, judged there. Where no "ready" comes before the stretch in the
    lines read, its oldest word, and said so: the tail may not reach the stretch's start."""
    from rolls import READY  # rolls.py reads this module as it begins
    before = [said for said in readiness if said[0] <= began]
    if not before:
        return began, "the first look, with no word of its readiness by then"
    if before[-1][1] == READY:
        return before[-1][0], "its last word \"ready\" and its pod not"
    stretch = []
    for said in reversed(before):
        if said[1] == READY:
            return stretch[-1][0], "the first word of its last stretch not ready before the first look"
        stretch.append(said)
    return stretch[-1][0], "the oldest word its log's tail kept: the stretch may have begun before it"


def left_standing(roll):
    """What a roll leaves the one after it of each pod there at its last
    look, by name: its uid, the words it said as a standby that the watch
    kept, and every line the watch read of it while it was not ready
    (`Watch.look`, by container)."""
    pods = (roll.get("last") or {}).get("pods") or {}
    return {name: (pods[name]["uid"], list(lines), set(roll.get("words", {}).get(name, ())))
            for name, lines in roll.get("standby", {}).items() if lines and name in pods}


def carried(roll, left):
    """`roll`, each pod's standby words the roll before `left` put before
    those this roll's watch kept, from its last "ready" on: the stretch that
    stands. Only of the same pod, by its uid at this roll's first look, and
    only where a line this roll read of it is one the roll before read too,
    of the same container: the two reads then join, and no word said
    between them is unread. A pod made again, a container started again, and
    a log whose tail no longer reaches the roll before's last read carry
    nothing, and are judged by what this roll read alone, as before."""
    import rolls  # as `standing_from` does
    first = (roll.get("first") or {}).get("pods") or {}
    for name, (uid, lines, read) in left.items():
        if first.get(name, {}).get("uid") != uid or not read & set(roll.get("words", {}).get(name, ())):
            continue
        ready = [at for at, kind, *_ in rolls.of_readiness(rolls.words(lines)) if kind == rolls.READY]
        kept = roll["standby"].setdefault(name, [])
        kept[:0] = [line for line in lines if line not in kept and (rolls.said_at(line) or 0) >= (ready or [0])[-1]]
    return roll
