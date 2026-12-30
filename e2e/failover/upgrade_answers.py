"""How long four components went unanswered in the ha upgrade: asked in turn
from the roll's start to its end, one ask a second at most, and kept with the
run's figures, never a check and never printed. An ask that fails or raises is kept as one not answered."""

import collections
import itertools
import threading
import time

import rolls

# One ask: when it was asked and when it ended (seconds since 1970), the pod
# that answered where it is known, and what was said where none did.
Ask = collections.namedtuple("Ask", "asked told component answered pod said")
# A component's first answer: seconds after the broker began to roll, good to
# `within` seconds, by `pod`.
First = collections.namedtuple("First", "seconds within pod")

# What each component is asked, in the notes' words.
ASKED = {"instrument": "instrument", "dashboard": "dashboard (a sign-in)",
         "launcher": "launcher (writer and ready, no request asked)"}


class Asking:
    """`asks`, each `{component: ask}`, asked in turn on a thread of its own
    until `stop`; an ask answers `(answered, pod, said)`."""

    def __init__(self, asks, every=1.0, clock=time.time):
        self.asks, self.every, self.clock, self.kept = asks, every, clock, []
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.follow, daemon=True)

    def follow(self):
        for component in itertools.cycle(self.asks):
            if self.done.is_set():
                return
            began, asked = time.monotonic(), self.clock()
            try:
                answered, pod, said = self.asks[component]()
            except (Exception, SystemExit) as error:  # noqa: BLE001  (an ask never ends the run)
                answered, pod, said = False, "", repr(error)
            self.kept.append(Ask(asked, self.clock(), component, answered, pod, said))
            self.done.wait(max(0.0, self.every - (time.monotonic() - began)))

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        """What was kept; the ask under way is waited for, none is begun."""
        self.done.set()
        if self.thread.is_alive():
            self.thread.join(timeout=60)
        return self.kept


def own_image(component, runtime, named):
    """The image this checkout's `component` runs: analytics' own among those
    the run was handed (`named`, NODE_IMAGES), and `runtime`, which every
    other component runs, or where none is named."""
    own = [image for image in named if image.rsplit("/", 1)[-1].split(":")[0].split("@")[0] == "meridian-analytics"]
    return own[0] if own and component.startswith("analytics") else runtime


def broker_began(roll):
    """When the watch first saw a server of the broker roll; None where it
    saw none."""
    return next((e["at"] for e in roll["events"] if e["what"] in ("going", "gone", "made", "image", "not ready")
                 and roll["pods"].get(e["who"], {}).get("component") == rolls.BROKER), None)


def first_answer(kept, component, began, ours):
    """The component's first answer to an ask made after `began`, by a pod
    in `ours` where the pod is known; None where there was none."""
    before = began
    for ask in kept:
        if ask.component != component or ask.asked < began:
            continue
        if ask.answered and (not ask.pod or ask.pod in ours):
            return First(ask.told - began, ask.told - before, ask.pod)
        before = ask.asked
    return None


def first_held(lines, began, holder, ours):
    """The standing job's first hold after `began` by a pod in `ours`, from
    the driver's `(job, ms)` lines. The driver's own pod is replaced too and
    its lines begin again with it, so the time is an upper limit."""
    for job, at in lines:
        if at / 1000 >= began:
            pod = holder(job)
            if pod in ours:
                return First(at / 1000 - began, None, pod)
    return None


def told(kept, roll, rolled, lines, holder, ours):
    """The notes: when the broker rolled, and each component's first answer."""
    began = broker_began(roll)
    if began is None:
        return ["how long each component went unanswered: not known, the watch saw no server of the broker roll"]
    said = ["the broker's roll: " + ("never seen done" if rolled is None else f"{rolled - began:.0f} s from its first "
            "server to its last one ready") + "; the times below are from its start, by a pod of this release"]
    for component, words in ASKED.items():
        first = first_answer(kept, component, began, ours)
        asks = [a for a in kept if a.component == component and a.asked >= began]
        failed = [a for a in asks if not a.answered and (first is None or a.told <= began + first.seconds)]
        last = f", the last said: {failed[-1].said[-300:] or 'nothing'}" if failed else ""
        if first is None:
            said.append(f"{words}: not answered while asked ({len(asks)} asks{last})")
        else:
            said.append(f"{words}: from the broker's roll to its first answer: {first.seconds:.0f} s, measured, good to "
                        f"about {max(1, first.within):.0f} s ({first.pod or 'its pod not known'}; {len(failed)} asks before it not answered{last})")
    held = first_held(lines, began, holder, ours)
    said.append("analytics (its standing job held under a new ID): " + (
        "not seen held while watched" if held is None else
        f"from the broker's roll: {held.seconds:.0f} s, measured, an upper limit ({held.pod})"))
    return said
