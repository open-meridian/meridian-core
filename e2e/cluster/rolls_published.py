"""The published release's restarts a watched roll allows, by name.

An ha upgrade run rolls from the published release to this checkout's, back
and again, so in each roll some pods are the published release's. Those lack
what this checkout's have: a writer whose database connection is cut while a
pod of the database's set is replaced ends, where this checkout's stands
by; its lake makes its write-ahead stream's connection once, after its take,
and ends where a broker server is away for its roll, where this checkout's
waits for it before it asks for the Lease (CI run 51675426015); its
three start-up Jobs find no grant after a rollback, where this checkout's
hooks make one (CI run 51541545223); and a writer renews no Lease while its
seat take runs, so one a change of the database's primary holds past the
Lease's duration is refused its seat by the standby that took the Lease as
lapsed, and ends, where this checkout's renews from its take (69be7063; CI
run 52049036432). Four fixes the release lacks. Nothing in the checkout
under test can mend a published image, so these are allowed, and only these
(the decisions log, 2026-12-24, and 2026-12-26, "CONSENSUS 1226x"; a
further end of the published release goes to a proposal, not to a term
here):

- by version: the published chart is LACKING or older. A newer one is red
  here until this file is deleted or LACKING raised, by a person who has
  checked that the release lacks each of the four fixes. A version not
  known is red;
- a store's writer, each restart proved from the error it ended on
  (`ended_on`), never an earlier one it recovered from: exit 1 after it said
  it holds the Lease, its binary's own last error the database's connection
  cut or refused (CUT), or, at its take alone, its own refusal that its
  store's database is not reached, the database not answering (UNREACHED;
  CI runs 52250208980 and 52539617371); or exit 75 after it took its own
  seat, its member's last error that it was fenced (FENCED); where the watch
  saw a pod of the database's set replaced in that roll, and no more a store
  than those;
- a store's writer whose Lease lapsed under its seat take (`Published.lapsed`),
  counted with those: exit 1, its binary's own last error the record's
  refusal of its seat for another member's since its read (DEPOSED); after
  its last word that it holds the Lease, no seat of its own; its word that
  it gives its Lease back a Lease's duration or more after that one, and
  between the two the database's connection cut or a new timeline; the
  member named another pod of its store, which the look that saw the restart
  sees holding the Lease, and whose own word that it holds the Lease, where
  read, is a Lease's duration or more after this one's -- under it is two
  holders inside one Lease, a fault; not read, the allowed line says so;
- the lake's writer, proved the same way: exit 1 after it said it holds the
  Lease, its binary's own last error its write-ahead stream's broker
  (STREAM); where the watch saw a server of the broker replaced in that
  roll, and no more than those, counted apart from the database's; said
  while the watch saw a server gone or not ready (rolls.py, `away_when`);
  and never where the broker refused its credential (CREDENTIAL). Where the
  log cut the error before its cause, the allowed line says so;
- a start-up Job (GRANTED), where the last error it said is a 403;
- a Lease still naming a pod that is gone, at the check after the upgrade
  (broker_logins.py, `Logins._seated`; `gone_holder` here): the release's
  launcher listens for a stop only once it serves, so its standby, told to
  stop, looks on through its termination grace, takes the Lease its writer
  let go and is ended holding it, where this checkout's hears the stop and
  takes nothing (merge queue run 52657159698). A fifth lack. Allowed where
  the pod is gone, was on the published release's image, and the watch of
  that roll saw it going at a look before the one that saw it hold the
  launcher's Lease, no other component's: the check then waits until the
  Lease's own renewTime and leaseDurationSeconds and two looks have passed
  -- a standby counts the lapse from when it saw the last renewal, a look
  late at most, and finds it at a look (lease.rs) -- and judges once, a pod
  of this checkout's holding it then or a fault. Past that moment and still
  naming the pod, it is a fault at once, and so is any other holder.

Nothing of this checkout's image is asked here. rolls.py holds each other
restart to its rules, and prints each allowed one with its line.
"""

import calendar
import re

# INTERIM(v32): restarts of the published release are allowed in the ha upgrade run, to chart 0.1.1048, whose release lacks the four fixes; red by itself once a newer chart is the published one, and this file goes then
# The last published chart whose release lacks them. A chart's version is its
# CI run's number (.github/workflows/publish.yaml).
LACKING = "0.1.1048"
HOLDS = "this member holds the lease"
CUT = re.compile(r"57P01|57P03|the connect to |error connecting to server")
# The first fix's lack too, in the words its release has for a database that
# does not answer (main's crates/member/src/member.rs, `seated_once_reached`).
UNREACHED = re.compile(r"took nothing: its store's database is not reached, and a seat is taken only while it is: "
                       r".*does not answer: ask again")
SEATED = "took the seat through the ownership record"
# Its seat take refused for another's since its read, as the record words it
# (crates/config/migrations/0044: "now, not the <holder>@<epoch> this take
# read"), never a re-take's refusal (crates/changes/src/seat.rs, "not this
# member's"); then its member's word of it, and its store's of a timeline.
DEPOSED = re.compile(r"took nothing: its seat (\S+) was not taken through the ownership record: seat take refused: "
                     r"the seat \1 is ([^\s_]+)_[0-9a-f]+@\d+ now, not the \S+@\d+ this take read; another took it")
GAVE_BACK = "its seat take was refused: giving its lease back"
TIMELINE = "reached the database on a new timeline"
# A Lease's duration, in seconds, as the chart sets it (deploy/chart/values.yaml).
LASTS = 6.0
# A standby's look at a Lease it waits for: twice a renewal (crates/member/src/lease.rs,
# `look_every`), the chart's leases.renewSeconds being 2 (deploy/chart/values.yaml).
LOOK = 2 / 2
# The one component whose gone holder is waited out (`gone_holder`).
LAUNCHER = "-launcher"
FENCED = re.compile(r"stepping down: .*why=\"(another member .*holds the lease|the store's epoch is \d+, past|"
                    r".*was fenced)")
# The lake's own words, then what the bus says of a client not made: the
# addresses, and after ADDRESSES the client library's cause (crates/bus/src/
# backend.rs, HandlerFailed). A refused credential, as async-nats 0.47.0 words
# it (ConnectErrorKind: AuthorizationViolation, Authentication).
STREAM = re.compile(r"ERROR +meridian_lake: the write-ahead stream's broker: ")
ADDRESSES = "` failed: "
CREDENTIAL = re.compile(r"authorization|authentication|failed signing nonce", re.IGNORECASE)
GRANTED = ("first-run", "settings-key", "dashboard-key")
# As crates/first-run/src/cluster.rs words an answer: the status, then a colon.
REFUSED = " -> 403: "
# A log line's times, kubectl's and the process's own; then its level and who
# said it, as tracing prints them.
TIMES = re.compile(r"(?:\d{4}-\d\d-\d\dT\S+Z ?){1,2} *")
SAID = re.compile(r"(TRACE|DEBUG|INFO|WARN|ERROR) +(?:([\w:]+): )?")
# What the database says of an error, on lines of their own after it.
DETAIL = ("DETAIL: ", "HINT: ")


def when(line):
    """When a log line was said, by the time kubectl puts before it, in
    seconds as the watch's clock counts them; none where it has none."""
    stamp = re.match(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(\.\d+)?Z ", line)
    return stamp and calendar.timegm(tuple(int(part) for part in stamp.groups()[:6])) + float(stamp.group(7) or 0)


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


def gone_holder(version, lease, spec, gone, images, theirs, took, now):
    """A Lease (`lease`, `spec`) named for a pod that is not this checkout's, at the
    check after the upgrade: `(why it is a fault at once, when to judge it
    again)`, the second where the first is empty. `gone` is whether the pod
    is no longer there, `images` what the roll's watch kept of it, `theirs`
    the published release's images, `took` the take the watch saw it make
    after a look saw it going (rolls_going.py, `going_before`), `now` the
    clock's seconds, read before the Lease was. Every time is the Lease's
    own, and the look the product's."""
    late = lapsed(version)
    renewed, lasts = when(f"{spec.get('renewTime') or ''} "), spec.get("leaseDurationSeconds")
    why = ("no Lease of the launcher's" if not lease.endswith(LAUNCHER)
           else "its holder is still there" if not gone
           else "the watch of the roll was not handed over, or saw it going at no look before its take" if took is None
           else "its holder was not on the published release's image" if not set(images) & set(theirs)
           else late if late
           else "the Lease says no renewTime and duration of its own"
           if renewed is None or not isinstance(lasts, (int, float)) or lasts <= 0
           else f"{now - renewed - lasts:.1f}s past its own renewTime and duration, more than two looks, and still naming it"
           if now > renewed + lasts + 2 * LOOK else "")
    return why, None if why else renewed + lasts + 2 * LOOK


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


def earlier(said, whole):
    """Of an ended container's log, the lines before the last `said` the
    watch keeps of it (rolls.BEFORE) that a proof looks for: its word that
    it holds the Lease, and that it took its seat, in the order said. A
    writer says each once, at its take, and may write on for longer than the
    kept lines reach (the ha upgrade run of 2026-12-30 on this checkout at
    6aa7246f: the published lake, fenced 5 minutes 52 s after its take, its
    400 kept lines beginning 3 minutes 53 s before, was refused, and the
    conductor fenced the same way with 218 lines was allowed). `whole`
    reads the log again with no cut, as much as the kubelet has of it, a
    file it rotates at its size: asked once, at the restart, and only where
    the kept lines may not be all of it. A read that does not end with the
    kept lines is of another container, or none, and gives nothing."""
    lines = whole()
    cut = len(lines) - len(said)
    return [line for line in lines[:cut] if HOLDS in line or SEATED in line] if cut > 0 and lines[cut:] == said else []


def proof(component, event):
    """`(whose, the error)`: the error that shows why a published writer
    ended, and the set whose pod's replacement it came of. No error where
    none shows it. Its word that it holds the Lease, and of its seat, are
    looked for in its whole log (`earlier`); the error in its last lines."""
    before, who, error = ended_on(event["said"])
    before = [*event.get("earlier", ()), *before]
    whose, cause = ("broker", STREAM) if STREAM.search(error) else ("database", CUT)
    of, first, cause = {1: (f"meridian_{component}", HOLDS, cause),
                        75: ("meridian_member::member", SEATED, FENCED)}.get(event["exit"], ("", "", None))
    shown = cause and who == of and cause.search(error) and any(first in line for line in before)
    if not shown and event["exit"] == 1 and who == of and UNREACHED.search(error):
        held = max((at for at, line in enumerate(before) if HOLDS in line), default=None)
        shown = held is not None and not any(SEATED in line for line in before[held + 1:])
    return (whose, error) if shown else ("", "")


class Published:
    """One roll's allowance: `version` the published chart's, `replaced` the
    pods the watch saw replaced in it, of the database's set and of the
    broker's, `stores` the components whose writer it is for, `away` whether
    the watch saw a server of the broker gone or not ready when a log line
    was said. `seen` is what the watch saw of the roll's other pods, for a
    Lease lapsed under a seat take: `(pods, said, held)`, the roll's record
    of each pod by name, a pod's last lines, and who the look at a time saw
    hold a component's Lease. `allowed` is each one allowed, for the log."""

    def __init__(self, version, replaced, stores, away, seen=None):
        self.version, self.replaced, self.stores, self.away, self.seen = version, replaced, stores, away, seen
        self.allowed, self.count = [], {}

    def lapsed(self, component, event):
        """`(the error, why it is a fault, what is said of it)` of a
        published writer that ended on the record's refusal of its seat for
        another member's (DEPOSED): no error where it ended another way,
        and no fault where each term holds (the module's words)."""
        before, who, error = ended_on(event["said"])
        named = DEPOSED.search(error)
        if event["exit"] != 1 or who != f"meridian_{component}" or not named:
            return "", "", ""
        held = max((at for at, line in enumerate(before) if HOLDS in line), default=None)
        after = before[held + 1:] if held is not None else []
        gave = next((at for at, line in enumerate(after) if GAVE_BACK in line), None)
        if held is None or gave is None or any(SEATED in line for line in after):
            return error, "it did not say it held the Lease, then took no seat and gave its Lease back, before it", ""
        took, back, ended = when(before[held]), when(after[gave]), when(event["said"][len(before)])
        if None in (took, back, ended):
            return error, "its lines carry no time, so its Lease is not shown to have lapsed", ""
        if back - took < LASTS:
            return error, (f"it was refused {back - took:.1f}s after it took the Lease, inside the Lease's {LASTS:.0f}s: "
                           "two holders in one Lease"), ""
        if not any(CUT.search(line) or TIMELINE in line for line in after[:gave]):
            return error, "between its take and the refusal it said nothing of the database cut or on a new timeline", ""
        other = named.group(2)
        pods, said, holder = self.seen or ({}, None, None)
        if other == event["who"] or pods.get(other, {}).get("component") != component:
            return error, f"{other}, the member the record named, is not another pod of the {component}", ""
        if holder is None or event["at"] < ended:
            return error, "no look after it ended saw who held the Lease", ""
        if holder(component, event["at"]) != other:
            return error, (f"the look that saw it restarted saw {holder(component, event['at']) or 'nobody'} hold the "
                           f"Lease, not {other}, the member the record named"), ""
        theirs = [when(line) for line in said(other) if HOLDS in line]
        theirs = [at for at in theirs if at is not None and took < at <= ended]
        if theirs and theirs[0] - took < LASTS:
            return error, (f"{other} said it held the Lease {theirs[0] - took:.1f}s after this one did, inside the "
                           f"Lease's {LASTS:.0f}s: two holders in one Lease"), ""
        return error, "", (f"; its Lease lapsed unrenewed under its seat take: refused {back - took:.1f}s after it took "
                           f"it, " + (f"{other} saying it held the Lease {theirs[0] - took:.1f}s after" if theirs
                                      else f"{other}'s own word that it held the Lease not read"))

    def restart(self, component, event):
        """Why a published member's restart is a fault; nothing where allowed."""
        whose, shown = proof(component, event)
        error, lapse, said = ("", "", "") if shown else self.lapsed(component, event)
        if error and not lapse:
            whose, shown = "database", error
        had, most = self.count.get((component, whose), 0), len(self.replaced.get(whose, ()))
        detail = shown.partition(ADDRESSES)[2] if whose == "broker" else ""
        why = lapsed(self.version)
        if not why and component not in self.stores:
            why = "the published release's allowance is for a store's writer only"
        elif not why and event["by"] != 1:
            why = "one exit at a time is allowed of the published release: only the last one's words can be read"
        elif not why and lapse:
            why = f"its seat take was refused for another member's, and its Lease is not shown to have lapsed under it: {lapse}"
        elif not why and not shown:
            why = ("the error it ended on is not shown to be the database cutting it off after it took the Lease "
                   "(exit 1), nor its being fenced after its own seat (exit 75), nor the lake's write-ahead stream's "
                   "broker not reached after it took the Lease (exit 1), nor the record's refusal of its seat for "
                   "another member's since its read (exit 1)")
        elif not why and not most:
            why = f"the watch saw no pod of the {whose}'s set replaced in this roll"
        elif not why and had >= most:
            why = f"{had} of the {component} allowed already, and {most} {whose} pod(s) were replaced in this roll"
        elif not why and CREDENTIAL.search(detail):
            why = f"the broker refused its credential: {detail[:300]}"
        elif not why and whose == "broker" and not self.away(shown):
            why = "the watch saw no broker server gone or not ready when it ended"
        if not why:
            self.count[component, whose] = had + 1
            told = said
            if whose == "broker":
                told = f"; its cause: {detail[:300]}" if detail else (
                    "; its cause is cut in the log, so a refused credential would read the same")
            self.allowed.append(f"{event['who']}/{event['container']} restarted, exit {event['exit']}, of the "
                                f"published release {self.version}, {had + 1} of at most {most} of the "
                                f"{component} in this roll for the {whose}'s: {shown[:300]}{told}")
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
