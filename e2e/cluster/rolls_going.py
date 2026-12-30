"""A Lease taken by a pod already going: its deletion begun, then the take.

A member told to stop takes nothing: a standby holds nothing and ends, and a
stop that lands while it takes its Lease gives the Lease up (ruled
2026-11-15). A pod that takes one while going was not told, or did not hear:
it holds the Lease through its termination grace and is ended holding it,
the Lease naming a pod that is gone until it lapses (merge queue run
52657159698: the launcher's standby, which listened for a stop only once it
served).

`Rolls` here is rolls.py's, with that rule held at each roll's end, of this
checkout's pods alone: a published image is not this checkout's to mend.
rolls.py is at its size, so the rule and its place in the roll are here.

What a watch can tell. A look sees a pod going, and a later look sees it
hold a Lease it did not hold the look before: the take is after the first
look, so after its deletion began. Seen going and holding in one look, the
watch cannot say which came first: printed, not judged.

A take in flight when the stop lands is let finish and given up, so a take
while going is a fault only where the pod kept the Lease: it holds it still
at the look after the take's, or is gone with the Lease naming it. Held at
one look alone, it gave it up: printed, not judged.
"""

import rolls


def taken_going(roll, leases):
    """Each take of one of `leases`, by its name, by a pod the roll saw
    going at or before the look that saw the take: `(the take's event, when
    the roll first saw the pod going)`. A pod going at the roll's first look
    is seen then; one made again under its name is a new pod."""
    going = {name: roll["first"]["at"] for name, pod in roll["first"]["pods"].items() if pod.get("going")}
    for event in roll["events"]:
        if event["what"] == "going":
            going.setdefault(event["who"], event["at"])
        elif event["what"] == "made":
            going.pop(event["who"], None)
        elif event["what"] == "holder" and event["held"] in going and event["who"] in leases:
            yield event, going[event["held"]]


def going_before(event, seen):
    """Whether the roll saw the pod going at a look before the one that saw
    its take: the take is then after its deletion began."""
    return seen <= event.get("after", event["at"]) < event["at"]


def kept(roll, event):
    """How the roll saw a pod keep the Lease it took at `event` past that
    look: still holding at a later look, or gone with the Lease naming it;
    nothing where the Lease had another holder by the next look."""
    began = roll["first"]["at"]
    after = next((e for e in roll["events"] if e["what"] == "holder" and e["who"] == event["who"]
                  and e["at"] > event["at"]), None)
    until = after["at"] if after else float("inf")
    gone = next((e["at"] for e in roll["events"] if e["what"] == "gone" and e["who"] == event["held"]
                 and event["at"] < e["at"] < until), None)
    if gone is not None:
        return f"gone +{round(gone - began)}s, the Lease still naming it"
    later = after["after"] if after else (roll.get("last") or {}).get("at", event["at"])
    return f"still held it +{round(later - began)}s" if later > event["at"] else ""


def taken_while_going(roll, leased, ours, full):
    """`(faults, unsure)`: each take of a leased store's Lease by a pod on
    this checkout's image (`ours`) that the roll had seen going at a look
    before, and that kept it (`kept`); and each it gave up by the next look,
    or that the roll saw going and holding in one look, which it cannot
    order."""
    began, faults, unsure = roll["first"]["at"], [], []
    for event, seen in taken_going(roll, {f"{full}-{component}" for component in leased}):
        if ours not in roll["pods"].get(event["held"], {}).get("images", []):
            continue
        store = event["who"].removeprefix(f"{full}-")
        took = (f"{event['held']} took the {store}'s Lease between +{round(event['after'] - began)}s and "
                f"+{round(event['at'] - began)}s, seen going +{round(seen - began)}s")
        if going_before(event, seen) and kept(roll, event):
            faults.append(f"{took}, and {kept(roll, event)}")
        elif going_before(event, seen):
            unsure.append(f"{took}, and gave it up by the next look: a take in flight when the stop landed")
        else:
            unsure.append(f"{event['held']} was seen going and holding the {store}'s Lease in one look, "
                          f"+{round(event['at'] - began)}s: which came first is not seen")
    return faults, unsure


class Rolls(rolls.Rolls):
    """rolls.py's `Rolls`, each roll's end held to this rule too."""

    def end(self, s, what, **how):
        roll = super().end(s, what, **how)
        faults, unsure = taken_while_going(roll, self.leased, self.ours, self.full)
        s.check(not faults, f"{what}: no pod of this checkout's release took a Lease once the watch saw it going"
                + (f" ({'; '.join(faults)})" if faults else ""))
        for line in unsure:
            s.note(f"{what}: {line}; not judged")
        return roll
