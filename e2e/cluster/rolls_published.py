"""The published release's restarts a watched roll allows, by name.

An ha upgrade run rolls from the published release to this checkout's, back
and again, so in each roll some pods are the published release's. Those lack
what this checkout's have: a writer whose database connection is cut while a
pod of the database's set is replaced ends, where this checkout's stands
by; and its three start-up Jobs find no grant after a rollback, where this
checkout's hooks make one (CI run 51541545223). Nothing in the checkout
under test can mend a published image, so these are allowed, and only these
(the decisions log, 2026-12-24):

- by version: the published chart is LACKING or older. A newer one is red
  here until this file is deleted or LACKING raised, by a person who has
  checked that the release lacks the fix. A version not known is red;
- a store's writer, each restart proved from its own last lines: exit 1
  after it said it holds the Lease, on a line of the database's connection
  cut or refused (CUT); or exit 75 after it took its own seat, saying it was
  fenced (FENCED);
- where the watch saw a pod of the database's set replaced in that roll, and
  no more a store than those;
- a start-up Job (GRANTED), where its own lines say 403.

Nothing of this checkout's image is asked here. rolls.py holds each other
restart to its rules, and prints each allowed one with its line.
"""

import re

# INTERIM(v32): restarts of the published release are allowed in the ha upgrade run, to chart 0.1.988, whose release lacks the fixes; red by itself once a newer chart is the published one, and this file goes then
# The last published chart whose release lacks them. A chart's version is its
# CI run's number (.github/workflows/publish.yaml).
LACKING = "0.1.988"
HOLDS = "this member holds the lease"
CUT = re.compile(r"57P01|57P03|the connect to |error connecting to server")
SEATED = "took the seat through the ownership record"
FENCED = re.compile(r"stepping down: .*why=\"(another member .*holds the lease|the store's epoch is \d+, past|"
                    r".*was fenced)")
GRANTED = ("first-run", "settings-key", "dashboard-key")
REFUSED = " -> 403 "


def numbers(version):
    """A chart version as numbers, or none for one that is not three."""
    return tuple(int(part) for part in version.split(".")) if re.fullmatch(r"\d+\.\d+\.\d+", version) else None


def lapsed(version):
    """Why the published release `version` is allowed nothing; or nothing."""
    if numbers(version) is None:
        return f"the published chart's version is not known ({version!r}), so nothing of it is allowed"
    if numbers(version) > numbers(LACKING):
        return (f"the published release {version} is newer than {LACKING}, the last known to lack the fix "
                f"(rolls_published.py, LACKING): delete the allowance, or raise it where {version} lacks it too")
    return ""


def after(lines, first, then):
    """The first line `then` finds after the last that holds `first`."""
    at = max((n for n, line in enumerate(lines) if first in line), default=None)
    return next((line for line in lines[at + 1:] if then.search(line)), "") if at is not None else ""


class Published:
    """One roll's allowance: `version` the published chart's, `replaced` the
    database's pods the watch saw replaced in it, `stores` the components
    whose writer it is for. `allowed` is each one allowed, for the log."""

    def __init__(self, version, replaced, stores):
        self.version, self.replaced, self.stores = version, replaced, stores
        self.allowed, self.count = [], {}

    def restart(self, component, event):
        """Why a published member's restart is a fault; nothing where allowed."""
        proof = (after(event["said"], HOLDS, CUT) if event["exit"] == 1 else
                 after(event["said"], SEATED, FENCED) if event["exit"] == 75 else "")
        had = self.count.get(component, 0)
        why = lapsed(self.version)
        if not why and component not in self.stores:
            why = "the published release's allowance is for a store's writer only"
        elif not why and event["by"] != 1:
            why = "one exit at a time is allowed of the published release: only the last one's words can be read"
        elif not why and not proof:
            why = ("its last lines do not show it cut off from the database after it took the Lease (exit 1), nor "
                   "fenced after its own seat (exit 75)")
        elif not why and not self.replaced:
            why = "the watch saw no pod of the database's set replaced in this roll"
        elif not why and had >= len(self.replaced):
            why = (f"{had} of the {component} allowed already, and {len(self.replaced)} database pod(s) were "
                   f"replaced in this roll")
        if not why:
            self.count[component] = had + 1
            self.allowed.append(f"{event['who']}/{event['container']} restarted, exit {event['exit']}, of the "
                                f"published release {self.version}, {had + 1} of at most {len(self.replaced)} of the "
                                f"{component} in this roll: {proof[:300]}")
        return why

    def job(self, who, component, lines):
        """The same of a published start-up Job's pod, by all it said."""
        proof = next((line for line in reversed(lines) if REFUSED in line), "")
        why = lapsed(self.version)
        if not why and component not in GRANTED:
            why = "the published release's allowance is for its start-up Jobs with a grant only"
        elif not why and not proof:
            why = "its log does not show a 403"
        if not why:
            self.allowed.append(f"{who}, a start-up Job of the published release {self.version} with no rights left "
                                f"after a rollback: {proof[:300]}")
        return why
