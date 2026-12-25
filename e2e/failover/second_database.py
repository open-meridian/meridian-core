"""The second database of a store lost (e2e/failover/run.py, the ha run that
holds `rebalance`): once every move has settled at two writer groups and two
databases, the primary of the book's second database is cut off and killed
under the driver's writes, a standby promoted, and the member let back; then
the lake's the same.

A kill of the first database changes the ownership record's own timeline
too, and the generation raised for that (ownership-is-one-record 6.4) covers
what this asks. Only a store's second database leaves the record as it was
and gives one store database a new identity, which the seat must be taken
again for (4.6): a token is good in a database only on the identity it was
made good on.

What was read is judged by plain functions, each answering its faults, none
where it holds (`..._faults`): self_test_second_database.py plants one fault
for each. The reads are SQL built here, and `lost_each` makes them, with
`h`, the harness (run.py's module), for the cluster.
"""

from __future__ import annotations

import os
import re
import time

# The cause a store records a take with that its database's new timeline
# made (crates/changes/src/timeline.rs, DATABASE_TIMELINE), and the reason
# its WriterTookOver record then names
# (TAKEOVER_REASON_DATABASE_TIMELINE, by number; fields 5 and 6 are the
# record's epoch and reason).
TIMELINE_CAUSE = "the writer's database is on a new timeline"
TIMELINE_REASON = 4
TOOK_OVER = "meridian.v1.WriterTookOver"

# Each store: its component, as the ownership record names it; the change
# logs of a database of it (run.py's CHANGE_LOGS); the driver's kinds it
# holds; the driver's own item in its first database, which goes on being
# written while the second is lost, and the longest it may pause.
STORES = {
    "book": {"component": "bor", "logs": ("book",), "kinds": ("order", "placement")},
    "lake": {"component": "lake", "logs": ("lake", "lake control"), "kinds": ("price",)},
}
KILLED, OTHER = 1, 0
FLOOD_ITEM = "drive-flood:drive"
# The driver's writes acknowledged in the second database before it is
# killed, at least, and how long they may take.
WRITTEN_AT_LEAST = 5
WRITTEN_WITHIN_S = 60
# The lake's pause, the one assertion of the class not held yet: a write to
# the surviving database waits for the silent one until A2. Not asserted
# while the register keeps the gap's row, which names it in these words
# (tools/interims.tsv, generated from the marker in the file named); a run
# that keeps the bound beside the row did not meet the gap, and says so.
INTERIMS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "tools", "interims.tsv")
PAUSE_GAP = ("crates/lake/src/write_ahead.rs", "the cluster check's pause of the lake")
# In the words of every refusal of a writer whose token was passed
# (crates/changes/src/lib.rs, FENCED).
FENCED = "fenced"
# What the seat's take leaves stands once the driver is acknowledged there;
# asked again for this long, as each part of it is read on its own.
STANDS_WITHIN_S = 30


# ── The reads ──────────────────────────────────────────────────────────────

def placed_sql():
    """Every item the ownership record holds: `store|item|group|database|state`."""
    return ("select store || '|' || item || '|' || writer_group || '|' || coalesce(database::text, '') || '|' || state "
            "from ownership_assignment order by store, item")


def moved_in_sql(store, d):
    """Each item of a store a move brought into its database `d`, with the
    sequence its source closed at there (`closed_sequence`, migration 0045):
    `sequence|item`."""
    return ("select closed_sequence || '|' || item from ownership_assignment "
            f"where store = '{STORES[store]['component']}' and database = {int(d)} and closed_sequence is not null")


def seats_sql(store):
    """The record's seats of a store, and its feed's last sequence, in one
    statement: `feed|sequence` and `seat|group|generation|epoch`."""
    return ("select 'feed|' || last_sequence from ownership_change_head union all "
            "select 'seat|' || s.writer_group || '|' || g.generation || '|' || s.epoch "
            f"from ownership_seat s, ownership_generation g where s.store = '{STORES[store]['component']}'")


def takes_sql(store, after, generation):
    """The takes of a store's seats the record made past sequence `after`:
    `group|generation|epoch|cause`, in its order. `generation` is run.py's
    SEAT_GENERATION, the generation a change `c` was made under."""
    return (f"select substring(c.what from '/([0-9]+)$') || '|' || {generation} || '|' || "
            "substring(c.became from '@([0-9]+)$') || '|' || c.cause from ownership_change c "
            f"where c.what like 'seat:{STORES[store]['component']}/%' and c.cause <> 'seed' "
            f"and c.sequence > {int(after)} order by c.sequence")


def rows_sql(store, d, identity):
    """Each writer group's own row in database `d` of a store, and the
    database's identity now (`identity`, rollout.IDENTITY_SQL), in one
    statement: `now|identity` and `group|generation|epoch|identity it was
    made good on`. Group 0's is the book's `control` head, and the lake's in
    its first database alone (crates/lake/src/postgres/look.rs, own_row)."""
    head = {"book": "book_partition_head", "lake": "lake_change_head"}[store]
    control = (f"union all select '0|' || generation || '|' || epoch || '|' || database_identity from {head} "
               "where partition = 'control' " if store == "book" or d == 0 else "")
    return (f"select 'now|' || ({identity}) {control}"
            "union all select writer_group || '|' || generation || '|' || epoch || '|' || database_identity "
            f"from {store}_writer_group")


def heads_sql(store):
    """Every head of a store's database, and where the server stands, in one
    statement: `server|in recovery|its replay is at all it received|its
    replay's place` and `head|sequence|epoch|state|item`. Read on a standby
    whose primary is gone, once it has replayed all it received, it is
    exactly what the next timeline begins from."""
    heads = ("select 'head|' || sequence || '|' || epoch || '|' || state || '|' || partition from book_partition_head"
             if store == "book" else
             "select 'head|' || head || '|' || epoch || '|' || state || '|' || dataset from lake_partition "
             "where closed_at is null union all "
             "select 'head|' || sequence || '|' || epoch || '|open|control' from lake_change_head")
    return ("select 'server|' || pg_is_in_recovery() || '|' || "
            "coalesce(pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn(), false) || '|' || "
            f"coalesce(pg_last_wal_replay_lsn()::text, '') union all {heads}")


# The kinds of the lake's control log that name the item they are about, and
# the field that does (proto/meridian/v1/lake.proto).
CONTROL_NAMES = {"meridian.v1.PartitionSplit": 1, "meridian.v1.PartitionMoved": 2, "meridian.v1.DatasetGap": 2}


def control_sql(after):
    """A lake database's own control entries past sequence `after`:
    `sequence|kind|its bytes in hex`."""
    return (f"select sequence || '|' || kind || '|' || encode(body, 'hex') from lake_control_change "
            f"where sequence > {int(after)} order by sequence")


def past_sql(log, cut, aside=()):
    """What a change log (a row of run.py's CHANGE_LOGS) holds past `cut`,
    `{item: sequence}`, an item it does not name from its beginning:
    `the first sequence|its epoch|how many|every epoch, in order|item`.

    A takeover's own record in the lake's control log is left out: it is
    written in the raise's own transaction, before the raise sets that head
    (crates/lake/src/postgres/look.rs, raise_here), so it bears the epoch
    before it. `aside` is the sequences left out by name
    (`stamped_aside`)."""
    _, table, partition, first, _, _ = log
    values = ", ".join("('" + item.replace("'", "''") + f"', {int(at)}::bigint)" for item, at in sorted(cut.items()))
    cuts = f"(values {values})" if values else "(select null::text, null::bigint where false)"
    own = (f" where not (kind = '{TOOK_OVER}' and exists (select 1 from lake_writer_took_over t "
           "where t.at_ns = committed_at_ns))" if table == "lake_control_change" else "")
    if aside:
        own += f"{' and' if own else ' where'} not ({first} in ({', '.join(str(int(at)) for at in sorted(aside))}))"
    return (f"with cut(p, at) as {cuts}, d as (select distinct {partition} as p, {first} as f, epoch from {table}{own}) "
            "select min(d.f) || '|' || (array_agg(d.epoch order by d.f, d.epoch))[1] || '|' || count(*) || '|' || "
            "string_agg(distinct lpad(d.epoch::text, 20, '0'), ',') || '|' || d.p "
            "from d left join cut on cut.p = d.p where d.f > coalesce(cut.at, 0) group by d.p order by d.p")


def recorded_sql(store):
    """A store database's own takeovers: `generation|epoch|member|why`."""
    return f"select generation || '|' || epoch || '|' || member || '|' || why from {store}_writer_took_over order by at_ns"


def logged_sql():
    """The lake's WriterTookOver records in a database's control log, each
    its bytes in hex."""
    return f"select encode(body, 'hex') from lake_control_change where kind = '{TOOK_OVER}' order by sequence"


def written_sql(store):
    """The driver's writes a store's database holds: `kind|item|key`."""
    if store == "book":
        return ("select 'order|' || partition || '|' || order_id from book_order where account_id like 'ACC-DRIVE-%' "
                "union all select 'placement|' || partition || '|' || placement_id from book_placement "
                "where account_id like 'ACC-DRIVE-%'")
    return ("select 'price|' || coalesce(nullif(partition, ''), dataset) || '|' || row_key from lake_row "
            "where dataset in ('drive-data:drive', 'drive-data:unsplit')")


def begun_sql(store):
    """Where each open range of a split begins in a store's database: the
    sequence its parent closed at, which its head numbers on from
    (`split_partition`): `sequence|item`. The book splits nothing."""
    if store == "book":
        return "select '' where false"
    return ("select p.closed_at || '|' || c.dataset from lake_partition c join lake_partition p on p.dataset = c.parent "
            "where c.closed_at is null and p.closed_at is not null")


def standby_sql(member):
    """On a primary: whether `member` streams from it."""
    return (f"select count(*) from pg_stat_replication where application_name = '{member}' and state = 'streaming'")


# ── What was read, from its lines ──────────────────────────────────────────

def placed_read(said):
    """`placed_sql`'s lines: `[(store, item, group, database, state)]`."""
    rows = []
    for line in filter(None, said.splitlines()):
        store, item, group, database, state = line.split("|")
        rows.append((store, item, int(group), int(database) if database else None, state))
    return rows


def seats_read(said):
    """`seats_sql`'s lines: the feed's last sequence, and `{group: (generation, epoch)}`."""
    feed, seats = 0, {}
    for line in filter(None, said.splitlines()):
        what, *rest = line.split("|")
        if what == "feed":
            feed = int(rest[0])
        else:
            seats[int(rest[0])] = (int(rest[1]), int(rest[2]))
    return feed, seats


def takes_read(said):
    """`takes_sql`'s lines: `{group: [((generation, epoch), cause)]}`."""
    takes = {}
    for line in filter(None, said.splitlines()):
        group, generation, epoch, cause = line.split("|", 3)
        takes.setdefault(int(group), []).append(((int(generation), int(epoch)), cause))
    return takes


def rows_read(said):
    """`rows_sql`'s lines: the database's identity, and `{group:
    ((generation, epoch), the identity its token was made good on)}`."""
    now, rows = "", {}
    for line in filter(None, said.splitlines()):
        what, *rest = line.split("|")
        if what == "now":
            now = rest[0]
        else:
            rows[int(what)] = ((int(rest[0]), int(rest[1])), rest[2])
    return now, rows


def heads_read(said):
    """`heads_sql`'s lines: `(in recovery, caught up, its place)` and
    `{item: (sequence, epoch, state)}`."""
    server, heads = (False, False, ""), {}
    for line in filter(None, said.splitlines()):
        what, rest = line.split("|", 1)
        if what == "server":
            recovering, caught_up, at = rest.split("|")
            server = (recovering == "true", caught_up == "true", at)
        else:
            sequence, epoch, state, item = rest.split("|", 3)
            heads[item] = (int(sequence), int(epoch), state)
    return server, heads


def past_read(said):
    """`past_sql`'s lines: `{item: (first sequence, its epoch, how many, every epoch)}`."""
    past = {}
    for line in filter(None, said.splitlines()):
        first, epoch, many, every, item = line.split("|", 4)
        past[item] = (int(first), int(epoch), int(many), [int(e) for e in every.split(",")])
    return past


def moved_in_read(said):
    """`moved_in_sql`'s lines: `{item: the sequence its source closed at}`."""
    return {item: int(closed) for closed, item in (line.split("|", 1) for line in filter(None, said.splitlines()))}


def text_in(record, number):
    """A protobuf message's text field, by number: the first, or ''."""
    at = 0

    def varint():
        nonlocal at
        shift = value = 0
        while True:
            byte = record[at]
            at += 1
            value |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return value
            shift += 7
    while at < len(record):
        key = varint()
        if key & 7 == 0:
            varint()
            continue
        size = {1: 8, 5: 4}.get(key & 7) or varint()
        if key == number << 3 | 2:
            return record[at:at + size].decode()
        at += size
    return ""


def stamped_aside(said, groups, leader):
    """5: the control entries of a lake database another writer group leads
    that are not its leader's (`control_sql`'s lines): `{sequence: its
    name}`. Such a log is no item of the record's (M2 2.2): a group that
    does not lead the database stamps its entries with the epoch it finds
    on the log's head, the leader's from before its raise (the review of
    PR 257, finding 6), and is fenced by its own row. Only an entry naming
    an item the record gives another group than `leader` is one (`groups`,
    `{item: group}`); of any other kind, or an item not known, it is judged."""
    aside = {}
    for line in filter(None, said.splitlines()):
        sequence, kind, body = line.split("|")
        item = text_in(bytes.fromhex(body), CONTROL_NAMES[kind]) if kind in CONTROL_NAMES else ""
        if groups.get(item, leader) != leader:
            aside[int(sequence)] = f"{kind.rsplit('.', 1)[-1]} of {item}, writer group {groups[item]}'s"
    return aside


def recorded_read(said):
    """`recorded_sql`'s lines: `[((generation, epoch), member, why)]`."""
    return [((int(generation), int(epoch)), member, why) for generation, epoch, member, why in
            (line.split("|", 3) for line in filter(None, said.splitlines()))]


def written_read(said):
    """`written_sql`'s lines: `{(kind, key): item}`."""
    return {(kind, key): item for kind, item, key in (line.split("|", 2) for line in filter(None, said.splitlines()))}


class Cut:
    """What a standby holds once its primary is gone: its heads, taken only
    where two reads in turn say the same with all it received replayed, and
    given up where a later one does not."""

    def __init__(self):
        self.last, self.heads = None, None

    def read(self, server, heads):
        recovering, caught_up, _ = server
        if not recovering:
            return
        self.heads = heads if caught_up and self.last == (server, heads) else None
        self.last = (server, heads)


# ── What was read, judged ──────────────────────────────────────────────────

def token(held):
    return f"epoch {held[1]} of generation {held[0]}" if held else "none"


def named(items, most=5):
    items = sorted(items)
    return ", ".join(map(str, items[:most])) + (f" and {len(items) - most} more" if len(items) > most else "") or "none"


def moving_faults(placed):
    """1: every move has settled: no item's row is `moving`."""
    moving = [f"{store}'s {item}" for store, item, _, _, state in placed if state == "moving"]
    return [f"wanted no assignment row moving, read {named(moving)}"] if moving else []


def home_of(group, databases):
    """A writer group's home database of `databases` (crates/changes/src/databases.rs)."""
    return group % max(databases, 1)


def written_there(heads, begun, at, item):
    """Whether `item` was written in database `at`: its head there is past
    where it began, a split's range at its parent's close (`begun`,
    `{d: moved_in_read's of begun_sql}`) and any other at 0."""
    return heads.get(at, {}).get(item, (0, 0, ""))[0] > (begun or {}).get(at, {}).get(item, 0)


def away_faults(store, placed, heads, begun=None):
    """1: no item of the store sits written away from its owner's home.
    `heads` is each database's heads, `{d: heads_read's}`. One that does is
    due to move home: a kill would find its move, and its copy, in the
    database it reads (run 51484592394). One never written where the record
    places it has nothing to move, and the desk's account is never put in it
    (`desk_in_the_first`)."""
    away = [f"{item} (writer group {group}'s, home {home_of(group, len(heads))}) in database {at}"
            for of, item, group, at, _ in placed
            if of == STORES[store]["component"] and item != "control" and at != home_of(group, len(heads))
            and written_there(heads, begun, at, item)]
    return [f"wanted every written item of the {store} in its owner's home database, read {named(away)}"] if away else []


def copies_past(cut, moved_in, there=()):
    """5: where check 5 judges each item from. `cut` is the heads the
    promoted standby held, `moved_in` each item a move brought into this
    database, with the sequence its source closed at (`moved_in_read`),
    `there` the items the record placed in it before the kill. Up to that
    sequence the database holds the move's copy of what was committed
    elsewhere, under the epochs it was committed at there: no commit on
    this timeline. Its own commits begin past it. Only an item brought in
    since the kill is excused so: one already `there` was moved in before
    it, the row keeps its close for good, and it is judged from the cut
    (`close_faults`)."""
    since = {item: closed for item, closed in moved_in.items() if item not in there}
    past = {item: (max(at, since.get(item, 0)), epoch, state) for item, (at, epoch, state) in cut.items()}
    past.update({item: (closed, 0, "open") for item, closed in since.items() if item not in cut})
    return past


def close_faults(cut, moved_in, there):
    """5: an item the record placed in the killed database before the kill
    (`there`) whose move closed past the head the promoted standby held for
    it (`cut`). The standby lost the end of the copy: the item is unserved
    until it is copied again (M2 4.2 step 5), and anything committed for it
    past the cut is a commit on the new timeline, judged by `commit_faults`."""
    return [f"wanted {item}, in this database before the kill, held to its move's close, sequence {closed}, read "
            f"the promoted standby's head at {cut.get(item, (0,))[0]}: the end of its copy is lost"
            for item, closed in sorted(moved_in.items())
            if item in there and closed > cut.get(item, (0,))[0]]


def work_faults(store, placed, written, rows, seats, d=KILLED):
    """1: the database to be killed holds work. `written` is how many of the
    driver's writes acknowledged since the class before ended it holds, by
    item; `rows` its writer groups' own rows, `seats` the record's."""
    component = STORES[store]["component"]
    here = {item: group for of, item, group, at, state in placed if of == component and at == d and state == "open"}
    faults = []
    if sum(written.values()) < WRITTEN_AT_LEAST:
        faults.append(f"wanted {WRITTEN_AT_LEAST} of the driver's writes acknowledged since and held in database {d}, "
                      f"read {sum(written.values())}")
    if not set(written) & set(here):
        faults.append(f"wanted an open item the record places in database {d} among those the driver writes there "
                      f"({named(written)}), read {named(here)} placed there")
    for group in sorted(set(here.values())):
        if group not in rows:
            faults.append(f"wanted writer group {group}'s own row in database {d}, read none")
        if group not in seats:
            faults.append(f"wanted writer group {group}'s seat in the record, read none")
    return faults


def promotion_faults(victim, primary, before, after):
    """2: a standby was promoted, never the killed primary started again:
    another pod, on another timeline of the same system."""
    faults = []
    if not primary or primary == victim:
        faults.append(f"wanted another member than {victim} promoted, read {primary or 'none'}")
    if not before or not after or before == after:
        faults.append(f"wanted another identity than {before or 'one not read'}, read {after or 'none'}")
    elif before.split("/")[0] != after.split("/")[0] or int(after.split("/")[1], 16) <= int(before.split("/")[1], 16):
        faults.append(f"wanted a later timeline of {before}'s system, read {after}")
    return faults


def take_faults(groups, seats, takes):
    """3: the seat of each writer group with an item there was taken again
    through the record after the kill, above the token it held."""
    faults = []
    for group in sorted(groups):
        made = [taken for taken, _ in takes.get(group, [])]
        if not made or max(made) <= seats.get(group, (0, 0)):
            faults.append(f"wanted a take of writer group {group}'s seat in the record after the kill, above "
                          f"{token(seats.get(group))}, read {', '.join(map(token, made)) or 'none'}")
    return faults


def raise_faults(groups, takes, rows, identity, recorded, logged=None):
    """4: the take reached the killed database: each group's own row there
    at the token of its newest take, made good on the identity the database
    has now, and that takeover recorded there once, for the timeline.
    `logged`, where the store logs takeovers in the database's control log
    (the lake): `[(epoch, reason)]`."""
    faults = []
    for group in sorted(groups):
        made = max((taken for taken, _ in takes.get(group, [])), default=None)
        held, good_on = rows.get(group, (None, ""))
        if made is None or held != made:
            faults.append(f"wanted writer group {group}'s own row there at its take, {token(made)}, read {token(held)}")
        if not identity or good_on != identity:
            faults.append(f"wanted writer group {group}'s token there made good on {identity or 'an identity, none read'}"
                          f", read {good_on or 'none'}")
        whys = [why for at, _, why in recorded if at == made]
        if whys != [TIMELINE_CAUSE]:
            faults.append(f"wanted one takeover recorded there at {token(made)}, for \"{TIMELINE_CAUSE}\", read "
                          f"{'; '.join(whys) or 'none'}")
        if logged is not None and made is not None:
            reasons = [reason for epoch, reason in logged if epoch == made[1]]
            if reasons != [TIMELINE_REASON]:
                faults.append(f"wanted one WriterTookOver in the control log there at epoch {made[1]}, its reason "
                              f"{TIMELINE_REASON} (the database's timeline), read {reasons or 'none'}")
    return faults


def commit_faults(cut, past, group_of, takes, read=None):
    """5: nothing was committed on the new timeline under the old token. `cut`
    is the heads the promoted standby held as its timeline began (`Cut`),
    `past` each change log's commits after them (`past_read`), the first
    under the token of a take made since the kill. A head the record places
    with no group (the database's `control`) may bear any group's. `read`
    is each change log's own gaps and steps down, by its name."""
    faults = []
    if cut is None:
        return ["wanted the heads the promoted standby held as its timeline began, read none: not read twice the same, "
                "all it received replayed, before it was promoted"]
    if not past:
        faults.append("wanted a commit past those heads, read none")
    every = {taken[1] for made in takes.values() for taken, _ in made}
    for item, (first, epoch, many, _) in sorted(past.items()):
        good = {taken[1] for taken, _ in takes.get(group_of[item], [])} if item in group_of else every
        if epoch not in good:
            faults.append(f"wanted {item}'s first commit on the new timeline, sequence {first}, at the epoch its seat was "
                          f"taken again at ({named(good)}), read epoch {epoch}")
    for log, (gaps, back) in sorted((read or {}).items()):
        if back:
            faults.append(f"wanted the {log}'s epochs only rising along each head there, read {int(back)} step(s) "
                          f"down{back.named() if hasattr(back, 'named') else ''}")
        if gaps:
            faults.append(f"wanted each sequence of the {log} once there, read {gaps} missing or taken twice")
    return faults


def idle_as_before(before, past, heads, group_of, takes, begun=None):
    """The items of the database not killed whose seat was taken again and
    whose head is not at that take, and need not be: never written (its head
    where it began, `begun` as `written_there` reads it), nothing committed
    since the kill, and open exactly as before it, the same sequence and the
    same epoch. A re-take is handed to the seat's other databases, each
    raised at its own next look (M2 4.6): an idle head there waits for the
    first to connect, and nothing commits under the old token meanwhile."""
    idle = []
    for name, group in sorted(group_of.items()):
        made = [taken[1] for taken, _ in takes.get(group, [])]
        now = heads.get(name)
        if (made and now is not None and now[2] == "open" and now[1] < max(made) and now == before.get(name)
                and not past.get(name, (0, 0, 0))[2] and not written_there({0: heads}, {0: begun or {}}, 0, name)):
            idle.append(name)
    return idle


def other_faults(item, before, past, heads, group_of, takes, read=None, begun=None):
    """7: the database not killed goes on. `item` is the driver's there;
    `before` and `heads` its heads before the kill and now, `past` its
    commits since. Each commit is under the token its head had or a take of
    its seat since; where its seat was taken again, its head is at that take
    or above, and every epoch it admitted reaches it in order. One never
    written and not written since may stand as it did (`idle_as_before`,
    `begun` where each split's range there began)."""
    faults, idle = [], idle_as_before(before, past, heads, group_of, takes, begun)
    if not past.get(item, (0, 0, 0))[2]:
        faults.append(f"wanted the driver's writes to {item} committed there since the kill, read none")
    for name, group in sorted(group_of.items()):
        made = [taken[1] for taken, _ in takes.get(group, [])]
        _, held, state = heads.get(name, (0, 0, "none"))
        if made and (state != "open" or held < max(made)) and name not in idle:
            faults.append(f"wanted {name}'s head there open at its seat's take, epoch {max(made)}, or above, read "
                          f"{state} at epoch {held}")
        _, _, _, epochs = past.get(name, (0, 0, 0, []))
        good = {before.get(name, (0, 0, ""))[1], held, *made}
        if set(epochs) - good:
            faults.append(f"wanted {name}'s commits there since the kill at the epochs its head or its seat held "
                          f"({named(good)}), read {named(set(epochs) - good)} too")
    for log, (gaps, back) in sorted((read or {}).items()):
        if gaps or back:
            faults.append(f"wanted the {log} there whole and its epochs rising, read {gaps} sequence(s) missing or taken "
                          f"twice and {int(back)} step(s) down")
    return faults


def pause_faults(item, times, began_ms, ended_ms, bound):
    """7: the longest pause between the acknowledgements of the driver's
    writes to `item`, in the database not killed, while the other was lost."""
    edges = [began_ms] + sorted(at for at in times if began_ms <= at <= ended_ms) + [ended_ms]
    longest = max(b - a for a, b in zip(edges, edges[1:])) / 1000
    if longest > bound:
        return [f"wanted the driver's writes to {item} acknowledged on, no pause over {bound} s, read one of "
                f"{longest:.1f} s ({len(edges) - 2} acknowledged in {(ended_ms - began_ms) / 1000:.0f} s)"]
    return []


def pause_gap(path=INTERIMS):
    """The register's row for the lake's pause; none where it is gone, or
    the register is not there to read."""
    try:
        with open(path, encoding="utf-8") as held:
            rows = [line.rstrip("\n") for line in held if not line.startswith("#")]
    except OSError:
        return ""
    place, words = PAUSE_GAP
    return next((row for row in rows if row.split("\t")[1:2] == [place] and words in row), "")


def pause_as_registered(store, faults, row, bound):
    """7, the lake: its pause while the other database is silent is a known
    gap for as long as its row stands, so the pause is not a fault of the
    run. Nor is the bound kept beside the row: the gap is a write waiting
    behind one to the silent database in its own group's stream, which a
    run whose surviving item and killed database are different groups'
    does not meet (PR 257, run 51527790962; `gap_said` says so, and never
    that the gap is closed). With no row, and for the book always, the
    pause is a fault as any other. Nothing but `pause_faults`' answer is
    excused here."""
    if store != "lake" or not row:
        return faults
    return []


def gap_said(store, faults, row):
    """7, the lake: what its register row left unasserted in this run, in
    words for the run's output; nothing where no gap is registered. A run
    that kept the bound did not meet the gap: its row and its marker stand
    until the gap's own test is green, and the bound kept here closes
    nothing."""
    if store != "lake" or not row:
        return ""
    if faults:
        return f"a known gap until A2, not asserted: {said_by(faults)}"
    return ("the registered gap was not met here: no pause past the bound, and the gap is not closed by it -- its "
            f"row in tools/interims.tsv stands until its marker's test is green ({PAUSE_GAP[0]})")


def refusals_read(said):
    """The driver's writes to the surviving item not acknowledged:
    `[(began, refused, both unix ms, id, its words)]` (driver.py's
    `refused`)."""
    rows = []
    for line in said.splitlines():
        parts = line.split(maxsplit=5)
        if len(parts) >= 5 and parts[:2] == ["REFUSED", "pulse"] and parts[3].isdigit() and parts[4].isdigit():
            rows.append((int(parts[3]) - int(parts[4]), int(parts[3]), parts[2], parts[5] if len(parts) > 5 else ""))
    return rows


def resumed_faults(item, times, promoted_ms, read_ms, bound):
    """7, the lake, beside its gap: acknowledged again within `bound` of the
    promotion, and on from there to when it was read."""
    since = sorted(at for at in times if promoted_ms <= at <= read_ms)
    if not since:
        return [f"wanted the driver's writes to {item} acknowledged again within {bound} s of the promotion, read none "
                f"in the {(read_ms - promoted_ms) / 1000:.0f} s since"]
    first = (since[0] - promoted_ms) / 1000
    if first > bound:
        return [f"wanted the driver's writes to {item} acknowledged again within {bound} s of the promotion, read the "
                f"first {first:.1f} s after it"]
    return [f"{fault}, since the promotion" for fault in pause_faults(item, since, promoted_ms, read_ms, bound)]


def fenced_faults(item, refusals, since_ms):
    """7, the lake, beside its gap: no write to the surviving item refused
    as fenced, at any time in the class: its database lost nothing."""
    fenced = [key for _, at, key, words in refusals if at >= since_ms and FENCED in words]
    return [f"wanted no write to {item} refused as fenced, read {len(fenced)}: {named(fenced)}"] if fenced else []


def retryable(words):
    """Whether a write's refusal says to send it again: no answer in its
    time, UNAVAILABLE, or for load with a retry-after of its own. Read from
    the head of its words alone, never from the detail it quotes."""
    said = re.match(r"retry_after=(\d+) (?:status=(\w+)|(TimeoutError))\b", words)
    if not said:
        return False
    after, status, unanswered = said.groups()
    return bool(unanswered) or status in ("DEADLINE_EXCEEDED", "UNAVAILABLE") or (
        status == "RESOURCE_EXHAUSTED" and int(after) > 0)


def final_faults(item, refusals, began_ms, ended_ms):
    """7, the lake, beside its gap: a write to the surviving item not
    acknowledged in the silence timed out, or was refused to be sent again:
    never a final refusal, of a write that may be recorded."""
    final = [f"{key} ({words})" for began, at, key, words in refusals
             if at >= began_ms and began <= ended_ms and not retryable(words)]
    return [f"wanted every write to {item} not acknowledged in the silence timed out or refused to be sent again, read "
            f"{len(final)} refused for good: {named(final, 3)}"] if final else []


def timed_out(said, began_ms, ended_ms):
    """How many of a reader's reads timed out, and how many failed
    otherwise, between the two: `<what> <unix ms> failed <TIMEOUT or its
    status>` (driver.py)."""
    rows = [line.split() for line in said.splitlines()]
    failed = [p[3] for p in rows if len(p) >= 4 and p[1].isdigit() and p[2] == "failed"
              and began_ms <= int(p[1]) <= ended_ms]
    late = sum(why in ("TIMEOUT", "DEADLINE_EXCEEDED") for why in failed)
    return late, len(failed) - late


def unwritten_away(store, placed, heads, begun=None):
    """The items of the store placed away from their owner's home and never
    written there: not asserted (`away_faults`), so said by name."""
    return [f"{item} (writer group {group}'s, home {home_of(group, len(heads))}) in database {at}"
            for of, item, group, at, _ in placed
            if of == STORES[store]["component"] and item != "control" and at != home_of(group, len(heads))
            and not written_there(heads, begun, at, item)]


def kept_faults(acked, each, counted_once):
    """8: every write acknowledged is in one of the store's databases, and
    in one alone. `acked` is `{kind: ids}`, `each` `{kind: [the ids each
    database holds at home]}`; `counted_once` is run.py's."""
    faults = []
    for kind, ids in sorted(acked.items()):
        once, _, twice = counted_once([{key: 1 for key in ids if key in held} for held in each[kind]])
        if once < len(ids):
            gone = [key for key in ids if not any(key in held for held in each[kind])]
            faults.append(f"wanted each {kind} acknowledged held, read {len(gone)} of {len(ids)} in no database: "
                          f"{named(gone)}")
        if twice:
            faults.append(f"wanted each {kind} acknowledged at home in one database, read {len(twice)} in more than one: "
                          f"{named(twice)}")
    return faults


def stream_faults(before, now):
    """8, the lake: its write-ahead stream taken on from, by the killed
    database's own place in it."""
    return [] if now > before else [
        f"wanted the killed database's own place in the write-ahead stream past {before}, read {now}"]


def served_faults(acked, written, promoted_ms):
    """9: the killed database serves again: a write acknowledged since the
    promotion is held there. `acked` is `{(kind, id): unix ms}`, `written`
    what that database holds."""
    since = {key for key, at in acked.items() if at >= promoted_ms}
    if since & set(written):
        return []
    return [f"wanted a write acknowledged since the promotion held in the killed database, read none of {len(since)} "
            "acknowledged since"]


def standby_faults(victim, primary, roles, wanted, recovering, streaming):
    """10: the killed member is back as a standby. `roles` is each ready
    member's role, as Patroni labels it."""
    faults = []
    if len(roles) != wanted:
        faults.append(f"wanted {wanted} members ready, read {len(roles)} ({named(roles)})")
    leading = sorted(member for member, role in roles.items() if role == "primary")
    if leading != [primary]:
        faults.append(f"wanted {primary} the one primary, read {named(leading)}")
    if not recovering or not streaming:
        faults.append(f"wanted {victim} a standby streaming from {primary}, read it "
                      f"{'in recovery' if recovering else 'not in recovery'} and "
                      f"{'streaming' if streaming else 'not streaming'}")
    return faults


# ── The class ──────────────────────────────────────────────────────────────

def said_by(faults):
    """A check's faults as its words say them."""
    return "; ".join(faults) or "held"


def of_component(placed, store, d):
    """The open items the record places in a store's database `d`: `{item: group}`."""
    return {item: group for of, item, group, at, state in placed
            if of == STORES[store]["component"] and at == d and state == "open"}


def acked_of(h, store):
    """The driver's writes a store acknowledged: `{(kind, id): unix ms}`."""
    every = h.driver_acked()
    return {(kind, key): at for kind in STORES[store]["kinds"] for key, at in every.get(kind, {}).items()}


def changes_past(h, store, heads, pod, groups=None):
    """What each change log of a store's database holds past `heads`
    (`heads_read`), and each log's own gaps and steps down there. `groups`,
    for the killed database: each item's writer group, by which its control
    log's entries of a group that does not lead it are set aside, each said
    (`stamped_aside`)."""
    past, read = {}, {}
    for log in (log for log in h.CHANGE_LOGS if log[0] in STORES[store]["logs"]):
        control = log[0] == "lake control"
        cut = {item: at for item, (at, _, _) in heads.items() if (item == "control") == control or store == "book"}
        aside = {}
        if control and groups is not None:
            aside = stamped_aside(h.psql(control_sql(cut.get("control", 0)), pod=pod), groups, KILLED)
            for sequence, name in sorted(aside.items()):
                print(f"    set aside, its database led by another writer group: control sequence {sequence}, {name}",
                      flush=True)
        past.update(past_read(h.psql(past_sql(log, cut, aside), pod=pod)))
        name, table, partition, first, last, took = log
        held = h.HEADS[STORES[store]["component"]] if name == store else None
        gaps, back, _, _ = h.change_log_read(table, partition, first, last, took, held, pod)
        read[name] = (gaps, back)
    return past, read


def holds_work(h, store, since_ms):
    """Assertion 1's reads, and its faults: the record's items, seats and
    feed, the killed database's own rows and identity, and its primary."""
    victim = h.database_pod(store, KILLED)
    placed = placed_read(h.psql(placed_sql()))
    feed, seats = seats_read(h.psql(seats_sql(store)))
    identity, rows = rows_read(h.psql(rows_sql(store, KILLED, h.rollout.IDENTITY_SQL), pod=victim))
    acked = {key for key, at in acked_of(h, store).items() if at >= since_ms}
    written = {}
    for key, item in written_read(h.psql(written_sql(store), pod=victim)).items():
        if key in acked:
            written[item] = written.get(item, 0) + 1
    heads = {d: heads_read(h.psql(heads_sql(store), pod=pod))[1] for d, pod in h.store_databases(store)}
    begun = {d: moved_in_read(h.psql(begun_sql(store), pod=pod)) for d, pod in h.store_databases(store)}
    faults = moving_faults(placed) + away_faults(store, placed, heads, begun)
    faults += work_faults(store, placed, written, rows, seats)
    return {"victim": victim, "placed": placed, "feed": feed, "seats": seats, "identity": identity, "rows": rows,
            "written": written, "unwritten_away": unwritten_away(store, placed, heads, begun)}, faults


def killed(h, store, victim, others, served):
    """The primary `victim` cut off and killed, as `db_primary` does it, and
    kept so until `served` says its store writes to the member promoted, or
    acks_again's time is up: `(when it was killed, the member promoted, when
    it was first seen out of recovery, both unix ms, each standby's Cut)`."""
    cuts, found = {pod: Cut() for pod in others}, {}
    began_ms = int(time.time() * 1000)
    h.isolate(victim, "-I")
    try:
        h.crash(victim, "postgres")

        def back():
            for pod in others if not found else ():
                try:
                    server, heads = heads_read(h.psql(heads_sql(store), pod=pod, quiet=True))
                except SystemExit:
                    continue
                cuts[pod].read(server, heads)
                if not server[0]:
                    found.update(pod=pod, at=int(time.time() * 1000))
                    break
            return bool(found) and served(found["pod"], found["at"])
        h.happens(back, 90, every=0.5)
    finally:
        h.isolate(victim, "-D")
    return began_ms, found.get("pod", ""), found.get("at", 0), cuts


def pause_said(s, h, what, store, item, began_ms, ended_ms):
    """7: the surviving item's longest pause while the other database was
    lost: its faults, the lake's as its register row has them. A gap seen
    is said, never silent."""
    name, times = item
    bound, row = h.HA[STORES[store]["component"]], pause_gap()
    faults = pause_faults(name, times(), began_ms, ended_ms, bound)
    judged = pause_as_registered(store, faults, row, bound)
    known = gap_said(store, faults, row)
    if known:
        s.note(f"{what} first database: {known}")
    return judged


def beside_the_gap(s, h, what, item, since_ms, began_ms, promoted_ms, ended_ms):
    """7, the lake: what holds while its pause is a known gap, read at the
    class's end, each a check of its own."""
    name, times = item
    acked, refusals = times(), refusals_read(h.driver_file(name.split(":")[0], "/tmp/refused"))
    read_ms = int(time.time() * 1000)
    faults = resumed_faults(name, acked, promoted_ms, read_ms, h.HA["lake"])
    s.check(not faults, f"{what} first database, not killed, acknowledges again once the other is back "
            f"({said_by(faults)})")
    faults = fenced_faults(name, refusals, since_ms)
    s.check(not faults, f"{what} first database, not killed, is never written as by a fenced writer ({said_by(faults)})")
    faults = final_faults(name, refusals, began_ms, ended_ms)
    s.check(not faults, f"{what} first database, not killed, refuses no write for good ({said_by(faults)})")


# Whose reads each store's loss is read from: the desk's of its own orders,
# and the page's of the driver's price (driver.py).
READERS = {"book": ("drive-desk", "/tmp/reads"), "lake": ("drive-data", "/tmp/page.log")}


def lose(s, h, store, item):
    """A store's second database's primary lost under the driver's writes,
    and held to each of the ten. `item` is the driver's own item in the
    store's first database: `(its name, times() its acknowledgements)`."""
    what = f"second database: the {store}'s"
    component = f"{STORES[store]['component']}-database-{KILLED}"
    print(f"R: {what} primary cut off and killed, under the driver's writes", flush=True)
    since_ms, held = int(time.time() * 1000), {}

    def ready():
        held["was"], held["faults"] = holds_work(h, store, since_ms)
        return not held["faults"]
    h.happens(ready, WRITTEN_WITHIN_S)
    if held.get("faults", ["wanted its items and rows, read nothing"]):
        s.check(False, f"{what} database holds the driver's work before it is killed "
                f"({said_by(held.get('faults', ['nothing read']))})")
        return
    was = held["was"]
    s.check(True, f"{what} database holds the driver's work before it is killed")
    print(f"    {what} items never written, away from their owner's home, not asserted: "
          f"{named(was['unwritten_away'], len(was['unwritten_away']))}", flush=True)
    victim, groups = was["victim"], set(of_component(was["placed"], store, KILLED).values())
    members = [p["metadata"]["name"] for p in h.pods(component)]
    first = h.database_pod(store, OTHER)
    _, first_heads = heads_read(h.psql(heads_sql(store), pod=first))
    stream_before = h.write_ahead_position(victim) if store == "lake" else None
    restarts_before = h.writers_restarts()

    def served(pod, at_ms):
        acked = acked_of(h, store)
        return not served_faults(acked, written_read(h.psql(written_sql(store), pod=pod, quiet=True)), at_ms)
    began_ms, promoted, promoted_ms, cuts = killed(h, store, victim, [m for m in members if m != victim], served)
    ended_ms = int(time.time() * 1000)
    late, other = timed_out(h.driver_file(*READERS[store]), began_ms, ended_ms)
    print(f"    {what} reads while it was away: {late} timed out, {other} failed otherwise", flush=True)
    if not promoted:
        s.check(False, f"{what} database: a standby promoted (wanted one of {named(cuts)} out of recovery, read none)")
        return

    # 9, and then what the seat's take left, which stands by then.
    faults = served_faults(acked_of(h, store), written_read(h.psql(written_sql(store), pod=promoted)), promoted_ms)
    s.check(not faults, f"{what} database serves the driver again ({said_by(faults)})")
    read = {}

    def stands():
        read["identity"], read["rows"] = rows_read(h.psql(rows_sql(store, KILLED, h.rollout.IDENTITY_SQL), pod=promoted))
        read["takes"] = takes_read(h.psql(takes_sql(store, was["feed"], h.SEAT_GENERATION)))
        recorded = recorded_read(h.psql(recorded_sql(store), pod=promoted))
        logged = [(h.varint_field(bytes.fromhex(body), 5), h.varint_field(bytes.fromhex(body), 6))
                  for body in h.psql(logged_sql(), pod=promoted).split()] if store == "lake" else None
        read["taken"] = take_faults(groups, was["seats"], read["takes"])
        read["raised"] = raise_faults(groups, read["takes"], read["rows"], read["identity"], recorded, logged)
        return not read["taken"] and not read["raised"]
    h.happens(stands, STANDS_WITHIN_S)
    if "raised" not in read:
        s.check(False, f"{what} database: the seat's take read after the kill (wanted the record's takes and the group's row, read nothing)")
        return
    faults = promotion_faults(victim, promoted, was["identity"], read["identity"])
    s.check(not faults, f"{what} database: a standby promoted, never the primary started again ({said_by(faults)})")
    s.check(not read["taken"], f"{what} seat taken again through the record ({said_by(read['taken'])})")
    s.check(not read["raised"], f"{what} take reached the killed database, on its new identity ({said_by(read['raised'])})")

    # 5 and 7: each database's change log past what it held.
    cut = cuts[promoted].heads
    moved_in = moved_in_read(h.psql(moved_in_sql(store, KILLED)))
    there = of_component(was["placed"], store, KILLED)
    owners = {name: group for of, name, group, _, _ in was["placed"] if of == STORES[store]["component"]}
    past, logs = (changes_past(h, store, copies_past(cut, moved_in, there), promoted, owners) if cut is not None
                  else ({}, {}))
    faults = commit_faults(cut, past, there, read["takes"], logs)
    faults += close_faults(cut, moved_in, there) if cut is not None else []
    s.check(not faults, f"{what} database: nothing committed on the new timeline under the old token ({said_by(faults)})")
    name = item[0]
    past, logs = changes_past(h, store, first_heads, first)
    _, now = heads_read(h.psql(heads_sql(store), pod=first))
    others, begun = of_component(was["placed"], store, OTHER), moved_in_read(h.psql(begun_sql(store), pod=first))
    print(f"    {what} first database: items never written, their heads as before the kill and not at their seat's "
          f"take: {named(idle_as_before(first_heads, past, now, others, read['takes'], begun), len(others))}", flush=True)
    faults = other_faults(name, first_heads, past, now, others, read["takes"], logs, begun)
    faults += pause_said(s, h, what, store, item, began_ms, ended_ms)
    s.check(not faults, f"{what} first database, not killed, goes on ({said_by(faults)})")

    # 10, the member back; 8, read once every database has its primary's
    # label again; and 6, last, once the writers' runs have settled.
    back = {}

    def said(sql, pod):
        try:
            return h.psql(sql, pod=pod, quiet=True)
        except SystemExit:
            return ""

    def standby():
        roles = {p["metadata"]["name"]: p["metadata"]["labels"].get("meridian.dev/database-role", "none")
                 for p in h.pods(component) if h.ready(p)}
        back["faults"] = standby_faults(
            victim, promoted, {m: "primary" if role in ("primary", "master") else role for m, role in roles.items()},
            len(members), said("select pg_is_in_recovery()", victim) == "t", said(standby_sql(victim), promoted) == "1")
        return not back["faults"]
    h.happens(standby, 300)
    faults = back.get("faults", ["wanted its members, read nothing"])
    s.check(not faults, f"{what} killed member back as a standby ({said_by(faults)})")

    def kept():
        acked = {}
        for kind, key in acked_of(h, store):
            acked.setdefault(kind, set()).add(key)
        back["kept"] = kept_faults(acked, h.driver_kept_each(), h.counted_once)
        if stream_before is not None:
            back["kept"] += stream_faults(stream_before, h.write_ahead_position(promoted))
        return not back["kept"]
    h.happens(kept, 60)
    faults = back.get("kept", ["wanted the stores' rows, read nothing"])
    s.check(not faults, f"{what} acknowledged writes each held once, in one database ({said_by(faults)})")
    if store == "lake":
        beside_the_gap(s, h, what, item, since_ms, began_ms, promoted_ms, ended_ms)
    h.none_restarted(s, f"the {store}'s lost", restarts_before, of="second database", under="its loss")
    h.figure(f"{what} primary lost", promoted_s=round((promoted_ms - began_ms) / 1000, 1),
             served_s=round((ended_ms - began_ms) / 1000, 1))


def desk_in_the_first(s, h, dash):
    """The desk's account, written by a loop of its own, in the book's first
    database, so the driver writes there while the second is lost: the item
    it is in, None where it could not be placed there. An item whose owner's
    home is that database: one away from home is due to move back, and its
    owner's seat is the killed database's."""
    databases = h.store_databases("book")
    where = {d: h.psql(f"select partition from book_account where account_id = '{h.DESK_ACCOUNT}'", pod=pod)
             for d, pod in databases}
    mine = {item: group for item, group in of_component(placed_read(h.psql(placed_sql())), "book", OTHER).items()
            if home_of(group, len(databases)) == OTHER}
    if where.get(OTHER) in mine:
        return where[OTHER]
    target = next(iter(sorted(item for item in mine if item != "control")), None)
    if target and h.a_move(s, dash, "book", "account", h.DESK_ACCOUNT, target, (KILLED, OTHER)):
        return target
    s.check(False, f"second database: the desk's account in the book's first database (wanted a partition the record "
            f"places there, its owner's home, read {named(mine)}; the account in {where})")
    return None


def lost_each(s, h):
    """The class: the book's second database lost, then the lake's."""
    began = time.time()
    brought = {(store, d) for store, d, _, _ in h.extra_databases()}
    missing = {(of["component"], KILLED) for of in STORES.values()} - brought
    if missing:
        s.check(False, f"second database: wanted the book's and the lake's second databases, read none for "
                f"{named(store for store, _ in missing)}")
        return
    dash = h.Dashboard()
    try:
        dash.connect()
        dash.sign_in()
        desk = desk_in_the_first(s, h, dash)
    finally:
        dash.close()
    if desk:
        lose(s, h, "book", (desk, lambda: sorted(
            int(line.split()[3]) for line in h.driver_file("drive-desk", "/tmp/acked").splitlines()
            if line.startswith("ACKED ") and len(line.split()) == 4)))
    h.flood_set("pulse")
    try:
        pulses = lambda: sorted(h.driver_acked().get("pulse", {}).values())  # noqa: E731
        s.check(h.happens(lambda: len(pulses()) >= WRITTEN_AT_LEAST, WRITTEN_WITHIN_S),
                f"second database: the driver's writes to {FLOOD_ITEM} acknowledged (wanted {WRITTEN_AT_LEAST}, "
                f"read {len(pulses())})")
        lose(s, h, "lake", (FLOOD_ITEM, pulses))
    finally:
        h.flood_set("idle")
    for asked in (h.driver_rpo_held, h.properties):
        asked(s, "the second databases")
    h.figure("second database: the class, start to end", took_s=round(time.time() - began))
