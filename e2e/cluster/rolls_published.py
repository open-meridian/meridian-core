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
- a store's writer, each restart proved from the error it ended on
  (`ended_on`), never an earlier one it recovered from: exit 1 after it said
  it holds the Lease, its binary's own last error the database's connection
  cut or refused (CUT); or exit 75 after it took its own seat, its member's
  last error that it was fenced (FENCED);
- where the watch saw a pod of the database's set replaced in that roll, and
  no more a store than those;
- a start-up Job (GRANTED), where the last error it said is a 403.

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
# As crates/first-run/src/cluster.rs words an answer: the status, then a colon.
REFUSED = " -> 403: "
# A log line's times, kubectl's and the process's own; then its level and who
# said it, as tracing prints them.
TIMES = re.compile(r"(?:\d{4}-\d\d-\d\dT\S+Z ?){1,2} *")
SAID = re.compile(r"(TRACE|DEBUG|INFO|WARN|ERROR) +(?:([\w:]+): )?")
# What the database says of an error, on lines of their own after it.
DETAIL = ("DETAIL: ", "HINT: ")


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


def ended_on(lines):
    """The last error a container said, `(what it said before, who said it,
    the error)`, the error with the database's detail of it. No error where
    its last lines can't tell: none is there, or one of no level (a panic, an
    error another way, a log that was not read) comes after it."""
    detail = []
    for at in range(len(lines) - 1, -1, -1):
        text = TIMES.sub("", lines[at], count=1).strip()
        said = SAID.match(text)
        if said is None:
            if text and not text.startswith(DETAIL):
                break
            detail = [text, *detail]
        elif said.group(1) == "ERROR":
            return lines[:at], said.group(2) or "", " ".join(filter(None, [lines[at], *detail]))
        else:
            if any(detail):
                break
            detail = []
    return [], "", ""


def proof(component, event):
    """The error that shows why a published writer ended, or none."""
    before, who, error = ended_on(event["said"])
    of, first, cause = {1: (f"meridian_{component}", HOLDS, CUT),
                        75: ("meridian_member::member", SEATED, FENCED)}.get(event["exit"], ("", "", None))
    return error if cause and who == of and cause.search(error) and any(first in line for line in before) else ""


class Published:
    """One roll's allowance: `version` the published chart's, `replaced` the
    database's pods the watch saw replaced in it, `stores` the components
    whose writer it is for. `allowed` is each one allowed, for the log."""

    def __init__(self, version, replaced, stores):
        self.version, self.replaced, self.stores = version, replaced, stores
        self.allowed, self.count = [], {}

    def restart(self, component, event):
        """Why a published member's restart is a fault; nothing where allowed."""
        shown = proof(component, event)
        had = self.count.get(component, 0)
        why = lapsed(self.version)
        if not why and component not in self.stores:
            why = "the published release's allowance is for a store's writer only"
        elif not why and event["by"] != 1:
            why = "one exit at a time is allowed of the published release: only the last one's words can be read"
        elif not why and not shown:
            why = ("the error it ended on is not shown to be the database cutting it off after it took the Lease "
                   "(exit 1), nor its being fenced after its own seat (exit 75)")
        elif not why and not self.replaced:
            why = "the watch saw no pod of the database's set replaced in this roll"
        elif not why and had >= len(self.replaced):
            why = (f"{had} of the {component} allowed already, and {len(self.replaced)} database pod(s) were "
                   f"replaced in this roll")
        if not why:
            self.count[component] = had + 1
            self.allowed.append(f"{event['who']}/{event['container']} restarted, exit {event['exit']}, of the "
                                f"published release {self.version}, {had + 1} of at most {len(self.replaced)} of the "
                                f"{component} in this roll: {shown[:300]}")
        return why

    def job(self, who, component, lines):
        """The same of a published start-up Job's pod, by the last error of
        all it said, in the order it said it."""
        error = ended_on(lines)[2]
        why = lapsed(self.version)
        if not why and component not in GRANTED:
            why = "the published release's allowance is for its start-up Jobs with a grant only"
        elif not why and REFUSED not in error:
            why = "the last error its log shows is not a 403"
        if not why:
            self.allowed.append(f"{who}, a start-up Job of the published release {self.version} with no rights left "
                                f"after a rollback: {error[:300]}")
        return why
