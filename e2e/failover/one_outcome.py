"""Every write sent while a move ran ends in one outcome, and what the stores
hold of it is what was answered (M5 T8's cluster half; e2e/failover/run.py's
rebalance, window by window).

The driver keeps each write as it sends it and as it ends (driver.py, `SENT`
and `ENDED`), and each is named in the store by a key of its own: a price by
its row key, an order by its idempotency key's entry and by its order's row.
So a window's writes are counted by kind as sent, by outcome, and by the rows
found for each at home across the store's databases, whatever the answer was.

And the book's key across a move (M5 5.5, decision 16): one order recorded
before its account moves to the other database, sent again by the driver
under the same key after the move, as an asker whose answer was lost would,
and again after the destination's database lost its primary
(second_database.py): the first act's answer each time, and one entry.

What was read is judged by plain functions, each answering its faults, none
where it holds: self_test_one_outcome.py plants one for each. `h` is the
harness (run.py's module), as second_database.py has it.
"""

from __future__ import annotations

import time
from collections import Counter

# How a write ended, as the driver says it. `unknown` is an answer that never
# came, or one that doesn't say whether the write took effect: it is no
# outcome until its re-send settles it, and the driver sends none unasked.
RECORDED, REFUSED, UNKNOWN = "recorded", "refused", "unknown"
# The order driver's idempotency key, for its number (driver.py, order_of).
KEY = "drive-{}"
# The driver's bound for a call (driver.py, CALL_SECONDS): how long before a
# fault a write still in flight at it may have been sent.
CALL_S = 10
# How often, and how many times, a window's last writes are waited for: with
# window_held's own wait, past the driver's 10 s for a call.
READ_EVERY_S, READ_TIMES = 2, 5
# How long the driver has to carry out what it was asked for the keyed act:
# its poll, a call, and the call held through a take-over's.
KEYED_WITHIN_S = 60
KEYED_ASK, KEYED_SAID = "/tmp/keyed-ask", "/tmp/keyed"
# The keyed act of this run: (number, account, order id), once recorded.
KEYED = []


def sent_between(lines, began_ms, until_ms):
    """The writes sent in a window, by (kind, id): `SENT <kind> <id> <ms>`."""
    return {(p[1], p[2]) for p in lines
            if len(p) == 4 and p[0] == "SENT" and p[3].isdigit() and began_ms <= int(p[3]) <= until_ms}


def ended(lines):
    """Each write's outcomes as answered, by (kind, id), in turn: `ENDED
    <kind> <id> <outcome> <the store's id for it, or ->`; for one not known,
    `<status>:retry-after=<s>` where its refusal carried a figure."""
    said = {}
    for p in lines:
        if len(p) == 5 and p[0] == "ENDED":
            said.setdefault((p[1], p[2]), []).append((p[3], p[4]))
    return said


def at_home(reads):
    """How many rows each key has at home, over every database's read of a
    `<key>|home` or `<key>|left` a line: a copy a move left is not counted,
    and a key held twice in one database or once in each of two is two."""
    return Counter(line.rsplit("|", 1)[0] for said in reads for line in said.splitlines()
                   if line.endswith("|home"))


def copies(reads):
    """Each key's rows, over every database's read of a `<key>|<the row's own
    identity>|home` or `...|left` a line: the identities at home and left."""
    found = {}
    for said in reads:
        for line in said.splitlines():
            if line.count("|") >= 2:
                key, identity, where = line.rsplit("|", 2)
                found.setdefault(key, {"home": [], "left": []})[where].append(identity)
    return found


def copies_of(held, kind, ident):
    """A write's own of `copies`: its price's row, or its order's entry."""
    table, key = ("price", ident) if kind == "price" else ("entry", KEY.format(ident))
    return held.get("copies", {}).get(table, {}).get(key, {"home": [], "left": []})


def outcome_faults(sent, answers, held, kinds=("price", "order")):
    """The faults of a window's writes: each ends once, recorded or refused;
    a recorded one has one row (an order one entry too), a refused one none.
    `held` is held_now's; `kinds` those the window is of, each sent in it. A
    copy a move left is the row at home as it was copied: one that is not
    was recorded where the source no longer owned it."""
    faults = []
    for kind in kinds:
        if not any(k == kind for k, _ in sent):
            faults.append(f"no {kind} was sent in it: wanted one or more, read 0")
    for kind, ident in sorted(sent):
        said, kept = answers.get((kind, ident), []), copies_of(held, kind, ident)
        strays = [identity for identity in kept["left"] if identity not in kept["home"]]
        if strays:
            faults.append(f"{kind} {ident}: wanted what a move left to be what is at home, "
                          f"{' '.join(kept['home']) or 'none'}; read {' '.join(strays)} left")
        if len(said) != 1:
            faults.append(f"{kind} {ident}: wanted one ending, read {len(said)}")
            continue
        outcome, stored = said[0]
        if kind == "price":
            rows = {"row": held["price"][ident]}
        else:
            rows = {"entry": held["entry"][KEY.format(ident)]}
            if outcome == RECORDED:
                rows["order row"] = held["order"][stored]
        words = ", ".join(f"{n} of its {what}" for what, n in rows.items())
        if outcome not in (RECORDED, REFUSED):
            faults.append(f"{kind} {ident}: wanted recorded or refused, read {outcome} ({words})")
            continue
        wanted = 1 if outcome == RECORDED else 0
        if any(n != wanted for n in rows.values()):
            faults.append(f"{kind} {ident}: {outcome}, so wanted {wanted}, read {words}")
    return faults


def promised(sent, answers):
    """The writes not known whose refusal carried a retry-after figure, and
    the refusal. A price and an order are one commit each, so it promises
    that nothing of them was recorded. Not the lake's overload of a price: an
    answer that can't account for its row says so too, and the row may be
    committed yet (crates/lake/src/write_ahead.rs, `unaccounted`)."""
    found = {}
    for key in sent:
        for outcome, said in answers.get(key, [])[:1]:
            if outcome == UNKNOWN and said != "-" and (key[0], said.split(":")[0]) != ("price", "RESOURCE_EXHAUSTED"):
                found[key] = said
    return found


def promise_faults(promises, held):
    """The faults of `promised`'s, by what is held before any is sent again."""
    faults = []
    for (kind, ident), said in sorted(promises.items()):
        what, n = ("row", held["price"][ident]) if kind == "price" else ("entry", held["entry"][KEY.format(ident)])
        n += len(copies_of(held, kind, ident)["left"])
        if n:
            faults.append(f"{kind} {ident}: refused {said}, so wanted 0, read {n} of its {what}")
    return faults


def counted(sent, answers, kinds=("price", "order")):
    """The window's writes by kind and outcome, as words."""
    said = []
    for kind in kinds:
        mine = [key for key in sent if key[0] == kind]
        by = Counter(outcome for key in mine for outcome, _ in answers.get(key, []))
        said.append(f"{kind}: {len(mine)} sent, " + ", ".join(f"{by[o]} {o}" for o in (RECORDED, REFUSED, UNKNOWN)))
    return "; ".join(said)


def held_now(h):
    """The rows at home of each table a write leaves, in every database, by
    count; and `copies`, of the two a move copies as they are: a price by its
    sequence and version, an order's entry by its ID and sequence."""
    def read(store, sql):
        return [h.read_kept(store, d, sql) for d, _ in h.store_databases(store)]
    each = {"price": copies(read("lake", h.kept_price_sql("row_key || '|' || r.sequence || ':' || r.version"))),
            "entry": copies(read("book", h.kept_book_sql(
                "book_entry", "idempotency_key || '|' || r.entry_id || ':' || r.first_sequence")))}
    return {**{table: Counter({key: len(kept["home"]) for key, kept in rows.items() if kept["home"]})
               for table, rows in each.items()},
            "order": at_home(read("book", h.KEPT_SQL["order"][1])), "copies": each}


def window(s, h, what, began_ms, until_ms):
    """One move's window, held to T8. Read again while it has a fault, as a
    loss is (run.py, kept_read_again): the last writes may not have ended,
    and an item between two databases' reads is at home in neither."""
    faults, sent, answers = [], set(), {}
    for attempt in range(READ_TIMES):
        if attempt:
            time.sleep(READ_EVERY_S)
        sent = sent_between(h.driver_lines("/tmp/sent"), began_ms, until_ms)
        if not sent:
            faults = ["wanted the driver's writes, read none sent"]
            continue
        answers = ended(h.driver_lines("/tmp/ended"))
        faults = outcome_faults(sent, answers, held_now(h))
        if not faults:
            break
    s.check(not faults, f"rebalance: {what}: every write sent while it moved ended once, and the rows and entries "
            f"held are those acknowledged, none twice ({counted(sent, answers)}"
            f"{'; ' + str(len(faults)) + ' at fault: ' + '; '.join(faults[:5]) if faults else ''})")


def keyed_line(lines, number):
    """The driver's last `KEYED <number> <account> <order id, or - and why>`
    of `number`."""
    found = [p for p in lines if len(p) >= 4 and p[:2] == ["KEYED", number]]
    return found[-1] if found else None


def newest_in(lines, orders):
    """The last order the driver had acknowledged that is one of `orders`:
    (number, order id), None where none is."""
    found = [(p[2], p[4]) for p in lines if len(p) == 5 and p[:2] == ["ENDED", "order"] and p[4] in orders]
    return found[-1] if found else None


def again_faults(first, said, entries, rows):
    """The faults of a key sent again: `first` the order it recorded, `said`
    the driver's line, `entries` and `rows` at home by database."""
    if said is None:
        return [f"wanted the first act's answer, order {first}; read no answer"]
    faults = []
    if said[3] != first:
        faults.append(f"wanted the first act's answer, order {first}; read {' '.join(said[3:])}")
    for what, each in (("entry", entries), ("order row", rows)):
        if each != [0, 1]:
            faults.append(f"wanted one {what}, at the destination, database 1; read {each} by database")
    return faults


def keyed_sent(s, h, account):
    """The order whose key is sent again: the last one the driver had
    acknowledged in `account`, before the account moves."""
    KEYED.clear()
    orders = set(h.psql(f"select order_id from book_order where account_id = '{account}'").split())
    found = newest_in(h.driver_lines("/tmp/ended"), orders)
    s.check(found is not None, f"rebalance: an order acknowledged in {account} under a key, to be sent again once "
            f"it has moved ({found} of {len(orders)})")
    if found:
        KEYED.append((found[0], account, found[1]))


def keyed_again(s, h, after):
    """That key sent again, `after` what: its account in database 1 now."""
    for number, account, first in KEYED:
        before = len(h.driver_lines(KEYED_SAID))
        h.kubectl("exec", h.driver_pod("drive-oms"), "-c", "plugin", "--", "sh", "-c",
                  f"echo '{number} {account}' > {KEYED_ASK}.new && mv {KEYED_ASK}.new {KEYED_ASK}")
        h.happens(lambda: keyed_line(h.driver_lines(KEYED_SAID)[before:], number), KEYED_WITHIN_S)
        said = keyed_line(h.driver_lines(KEYED_SAID)[before:], number)

        def each(table, key, ident):
            sql = h.kept_book_sql(table, key)
            return [at_home([h.read_kept("book", d, sql)])[ident] for d, _ in h.store_databases("book")]
        faults = again_faults(first, said, each("book_entry", "idempotency_key", KEY.format(number)),
                              each("book_order", "order_id", first))
        s.check(not faults, f"{after}: the key of an order recorded before its account moved, sent again, is "
                f"answered as the first was, one entry kept ({account}, order {first}"
                f"{'; ' + '; '.join(faults) if faults else ''})")
