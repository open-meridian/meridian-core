"""The failover harness's own tests of the takeovers' order and of what a move
leaves in the stores: its token, its close, a split's children, and a log
corrupted on purpose; no cluster. Run with the rest by self_test.py (`make e2e-harness-check`)."""

import json
import os
import re
import sqlite3
import types
import unittest
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402


class ATakeBackPointIsNoGroupsPlace(unittest.TestCase):
    """`lake_write_ahead` holds two kinds of row in one table: a writer
    group's place, and the point a move between databases left for its
    target's open (the lake's `take_back.rs`)."""

    KEY = "LAKE_WRITE_AHEAD.1798084038345680000"
    SAID = (f"{KEY}|40\n"
            f"{KEY}.group-1|38\n"
            f"{KEY} takes back coinbase-1:trades|7\n"
            f"{KEY}.group-1 takes back coinbase-1:trades.v1|12\n"
            f"{KEY}.group-1 takes back kraken-1:trades|-1\n")

    def test_the_places_are_the_groups_alone(self):
        with mock.patch.object(run, "psql", lambda sql, **given: self.SAID):
            self.assertEqual(run.write_ahead_places(), {"1798084038345680000": 38})

    def test_the_points_are_named_apart_and_one_that_takes_nothing_back_is_none(self):
        with mock.patch.object(run, "psql", lambda sql, **given: self.SAID):
            self.assertEqual(run.write_ahead_points(), {"1798084038345680000": 7})


class TakeoversAreOrderedByWhatTheirStampsShow(unittest.TestCase):
    """PR CI 49168594006, reconfigure, the second move to ha: the ha
    member won its lease while the database was still switching, and its
    takeover is stamped there (`at_ns` is when a take began); its take
    through the record and its store's raise waited for the database. The
    tolerant member still running reached the new timeline inside that
    wait and raised its own epoch, one past its head. The store recorded
    (3, 16) and then (5, 44); by their stamps they read the other way
    round: "the takeover at epoch 16 of generation 3 after one at epoch 44
    of generation 5"."""

    # The config store's rows of that run: generation, epoch, at_ns, member.
    SEATS = [(0, 3, 15, True), (0, 5, 44, False)]
    TOOK = {0: [(3, 15, 674_970, "c-tolerant-a"), (5, 44, 888_196, "c-ha"), (3, 16, 889_750, "c-tolerant-b")]}

    def test_a_sole_raise_stamped_after_a_take_began_is_not_after_it(self):
        self.assertEqual(run.takeover_faults(self.TOOK, self.SEATS, lone=lambda at_ns: True), [])

    def test_and_the_other_way_round(self):
        """A sole member's raise stamped first and held up, recorded after
        the seat's take, one past it: stamped before the take, and above it."""
        took = {0: [(5, 45, 100, "c-tolerant"), (5, 44, 200, "c-ha")]}
        self.assertEqual(run.takeover_faults(took, [(0, 5, 44, False)], lone=lambda at_ns: True), [])

    def test_a_sole_raise_must_still_be_one_past_and_hold_no_lease(self):
        """Nothing else is let through: the raise that is not one past the
        takeover before it, or made where members held leases, is named."""
        took = {0: [(3, 15, 100, "c-a"), (5, 44, 200, "c-ha"), (3, 18, 300, "c-b")]}
        self.assertEqual(run.takeover_faults(took, self.SEATS, lone=lambda at_ns: True),
                         ["the takeover at epoch 18 of generation 3 is no seat taken in the ownership record"])
        self.assertEqual(run.takeover_faults(self.TOOK, self.SEATS, lone=lambda at_ns: False),
                         ["the takeover at epoch 16 of generation 3 is no seat taken in the ownership record"])

    # The same rows as the store's control log orders them (`recorded`):
    # the sole raise at sequence 31, the seat's take at 32.
    LOGGED = {0: [(3, 15, 674_970, "c-tolerant-a", 30), (5, 44, 888_196, "c-ha", 32),
                  (3, 16, 889_750, "c-tolerant-b", 31)]}

    def test_by_the_control_log_that_runs_pair_is_in_order(self):
        self.assertEqual(run.takeover_faults(self.LOGGED, self.SEATS, lone=lambda at_ns: True), [])

    def test_by_the_control_log_a_sole_raise_recorded_below_a_take_before_it_is_named(self):
        """The pair the stamps cannot order, recorded the wrong way round:
        named where the store's log says so, whatever the stamps say."""
        for stamps in ((888_196, 889_750), (889_750, 888_196)):
            took = {0: [(3, 15, 674_970, "c-tolerant-a", 30), (5, 44, stamps[0], "c-ha", 31),
                        (3, 16, stamps[1], "c-tolerant-b", 32)]}
            self.assertEqual(run.takeover_faults(took, self.SEATS, lone=lambda at_ns: True),
                             ["database 0 records c-tolerant-b's takeover at epoch 16 of generation 3 "
                              "after one at epoch 44 of generation 5"])

    def test_by_the_control_log_stamps_decide_nothing(self):
        """Seat takes stamped one way and recorded the other are held to
        the order recorded."""
        seats = [(0, 5, 44, False), (0, 5, 47, False)]
        took = {0: [(5, 47, 100, "c-b", 8), (5, 44, 200, "c-a", 7)]}
        self.assertEqual(run.takeover_faults(took, seats), [])
        took = {0: [(5, 44, 100, "c-a", 8), (5, 47, 200, "c-b", 7)]}
        self.assertEqual(run.takeover_faults(took, seats),
                         ["database 0 records c-a's takeover at epoch 44 of generation 5 "
                          "after one at epoch 47 of generation 5"])

    def test_the_books_takeovers_hold_no_record_and_keep_the_stamp_order(self):
        """The book logs no record in its raise: its rows read `recorded`
        None, and are ordered as rows given without one."""
        book = {0: [(generation, epoch, at_ns, member, None) for generation, epoch, at_ns, member in self.TOOK[0]]}
        self.assertEqual(run.takeover_faults(book, self.SEATS, lone=lambda at_ns: True), [])
        seats = [(0, 5, 44, False), (0, 5, 47, False)]
        took = {0: [(5, 47, 100, "b-b", None), (5, 44, 200, "b-a", None)]}
        self.assertEqual(run.takeover_faults(took, seats),
                         ["database 0 records b-a's takeover at epoch 44 of generation 5 "
                          "after one at epoch 47 of generation 5"])

    def test_the_read_orders_by_the_control_log_where_the_store_keeps_one(self):
        for store, table in (("config", "config_change"), ("street", "street_change"),
                             ("instrument", "instrument_change"), ("lake", "lake_control_change")):
            sql = run.takeovers_recorded_sql(store)
            self.assertIn(f"from {table} c where", sql, store)
            self.assertIn("c.kind = 'meridian.v1.WriterTookOver' and c.committed_at_ns = t.at_ns", sql, store)
        self.assertIn("c.partition = 'control' and ", run.takeovers_recorded_sql("config"))
        self.assertNotIn("partition", run.takeovers_recorded_sql("lake"))
        self.assertIn("null::bigint as recorded", run.takeovers_recorded_sql("book"))

    def test_seat_takes_stay_ordered_by_their_stamps(self):
        seats = [(0, 5, 44, False), (0, 5, 47, False)]
        took = {0: [(5, 47, 100, "c-b"), (5, 44, 200, "c-a")]}
        self.assertEqual(run.takeover_faults(took, seats),
                         ["database 0 records c-a's takeover at epoch 44 of generation 5 "
                          "after one at epoch 47 of generation 5"])

    def test_sole_raises_stay_ordered_by_their_stamps(self):
        seats = [(0, 3, 14, True)]
        took = {0: [(3, 16, 100, "c-b"), (3, 15, 200, "c-a")]}
        self.assertIn("database 0 records c-a's takeover at epoch 15 of generation 3 "
                      "after one at epoch 16 of generation 3",
                      run.takeover_faults(took, seats, lone=lambda at_ns: True))


class ATakeBegunBeforeAnotherAndMadeAfterIt(unittest.TestCase):
    """PR CI 51223450425, reconfigure, tolerant to ha: "book: database 0
    records fo-meridian-runtime-bor-68c8974668-2qgtv's takeover at epoch 112
    of generation 7 after one at epoch 113 of generation 7". Two members
    with no lease, one seat. f4k8r started and stamped its takeover
    (02:21:13.001); the record refused its take until the generation was
    raised on the control database's new timeline (02:21:13.9), and a
    writer with no lease asks again two seconds later, under the stamp it
    began with. 2qgtv, the seat's holder, met the store database's new
    timeline, stamped (02:21:14.989) and took the seat again at once, at
    112; f4k8r's second try then took it at 113. The record made 112 and
    then 113, the book holds no commit at 112, and by their stamps the two
    read the other way round. A stamp is when a take began, never when it
    was made; the record's own clock at each take says what a stamp can."""

    BEFORE = (6, 102, 1797992409125696223, "fo-meridian-runtime-bor-68c8974668-2qgtv")
    WAITED = (7, 113, 1797992473001166108, "fo-meridian-runtime-bor-68c8974668-f4k8r")
    RETOOK = (7, 112, 1797992474989175298, "fo-meridian-runtime-bor-68c8974668-2qgtv")
    FEED = [("bor", 0, 6, 102, False), ("bor", 0, 7, 112, False), ("bor", 0, 7, 113, False)]
    # The record's clock at each take, in microseconds. That run kept none:
    # these are where its stamps and the two-second wait put them.
    AT = {102: 1797992409130000, 112: 1797992474995000, 113: 1797992475004000}
    NAMED = ("book: database 0 records fo-meridian-runtime-bor-68c8974668-2qgtv's takeover at epoch 112 of generation 7 "
             "after one at epoch 113 of generation 7")

    def fault(self, rows, at=None):
        """`properties` over the book's `rows` and the record's takes made
        at `at`: its fault, "" where it holds."""
        at, said = self.AT if at is None else at, Checks()

        def psql(sql, **_):
            if "'log|'" in sql:
                return "log|0|0"
            if "extract(epoch from c.at)" in sql:
                return ";".join(f"{store}/{group}|{generation}|{epoch}|{at[epoch]}"
                                for store, group, generation, epoch, _ in self.FEED if epoch in at)
            if "from book_writer_took_over t" in sql and "string_agg(g ||" in sql:
                return ";".join(f"{generation}|{epoch}|{at_ns}||{member}"
                                for generation, epoch, at_ns, member in sorted(rows, key=lambda row: row[2]))
            return ""
        with mock.patch.object(run, "psql", psql), mock.patch.object(run, "store_databases", lambda store: [(0, "db-0")]), \
                mock.patch.object(run, "seat_feed", lambda: self.FEED), \
                mock.patch.object(run, "held_no_lease", lambda at_ns: False), \
                mock.patch.object(run, "properties_broken", lambda _: None), mock.patch("builtins.print"):
            run.properties(said, "reconfigure to ha")
        (ok, what), = said.said
        return "" if ok else what.partition("held before it: ")[2]

    def test_that_runs_pair_is_no_fault(self):
        self.assertEqual(self.fault([self.BEFORE, self.WAITED, self.RETOOK]), "")

    def test_a_take_begun_after_the_record_made_a_higher_one_is_named(self):
        """Nothing a stamp can show is let through: the lower take stamped
        after the record had made the higher one began under a token the
        record had already passed."""
        late = (*self.RETOOK[:2], self.AT[113] * 1000 + 1000, self.RETOOK[3])
        self.assertEqual(self.fault([self.BEFORE, self.WAITED, late]),
                         self.NAMED + ", which the record had made before this one began")
        within = (*self.RETOOK[:2], self.AT[113] * 1000 + 999, self.RETOOK[3])
        self.assertEqual(self.fault([self.BEFORE, self.WAITED, within]), "", "in the record's own microsecond")

    def test_where_the_record_holds_no_time_for_the_higher_take_the_stamps_decide(self):
        self.assertEqual(self.fault([self.BEFORE, self.WAITED, self.RETOOK], at={102: self.AT[102], 112: self.AT[112]}),
                         self.NAMED)
        self.assertEqual(self.fault([self.BEFORE, self.WAITED, self.RETOOK], at={}), self.NAMED)

    def test_every_higher_take_stamped_before_it_is_asked_not_the_greatest_alone(self):
        """115 began first and was made last; 113 was made before 112
        began. The greatest stamped before it excuses nothing of 113."""
        seats = [(0, 7, 112, False), (0, 7, 113, False), (0, 7, 115, False)]
        took = {0: [(7, 115, 100, "b-c", None), (7, 113, 200, "b-b", None), (7, 112, 300, "b-a", None)]}
        self.assertEqual(run.takeover_faults(took, seats, taken_at={(7, 112): 310, (7, 113): 250, (7, 115): 400}),
                         ["database 0 records b-a's takeover at epoch 112 of generation 7 after one at epoch 113 of "
                          "generation 7, which the record had made before this one began"])
        self.assertEqual(run.takeover_faults(took, seats, taken_at={(7, 112): 310, (7, 113): 320, (7, 115): 400}), [])

    def test_a_store_that_logs_its_takeovers_is_held_to_its_log_whatever_the_record_timed(self):
        seats = [(0, 7, 112, False), (0, 7, 113, False)]
        took = {0: [(7, 113, 100, "c-b", 7), (7, 112, 200, "c-a", 8)]}
        self.assertEqual(run.takeover_faults(took, seats, taken_at={(7, 112): 210, (7, 113): 220}),
                         ["database 0 records c-a's takeover at epoch 112 of generation 7 after one at epoch 113 of "
                          "generation 7"])

    def test_sole_raises_hold_no_take_and_keep_the_stamp_order(self):
        seats = [(0, 3, 14, True)]
        took = {0: [(3, 16, 100, "c-b"), (3, 15, 200, "c-a")]}
        self.assertIn("database 0 records c-a's takeover at epoch 15 of generation 3 after one at epoch 16 of generation 3",
                      run.takeover_faults(took, seats, lone=lambda at_ns: True, taken_at={(3, 16): 500}))

    def test_the_records_clock_is_read_per_take_and_a_seed_holds_none(self):
        sql = run.seat_takes_at_sql()
        self.assertIn("(extract(epoch from c.at) * 1000000)::bigint", sql)
        self.assertIn("from ownership_change c where c.what like 'seat:%' and c.cause <> 'seed'", sql)
        self.assertIn(run.SEAT_GENERATION, sql)
        with mock.patch.object(run, "psql", lambda sql, **_: "bor/0|7|112|1797992474995000;lake/1|7|114|5"):
            self.assertEqual(run.seat_takes_at(), {"bor": {(7, 112): 1797992474995000999}, "lake": {(7, 114): 5999}})
        with mock.patch.object(run, "psql", lambda sql, **_: ""):
            self.assertEqual(run.seat_takes_at(), {})


def no_split(after):
    """What `properties` prints where the lake holds no range split from another."""
    return (f"      properties after {after}: not judged: the lake's splits: no range split from another was read "
            f"(split_faults)")


class Recorded:
    """The stores' change logs, their takeovers and the ownership record's
    feed as `properties` reads them, its own statements run over them in
    SQLite: each log whole, its commits at epochs a takeover recorded. The
    record is PR CI 50963125803's (reconfigure, two writer groups): the
    book's two seats taken at 94 and 95, then P0 moved to group 1, its
    switch minting 96, and group 1's seat taken again at 100. `closes` is
    where the members' logs say each move closed."""

    LOGS = {"config": "config_change", "street": "street_change", "instrument": "instrument_change"}

    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.asked, self.printed, self.record = [], [], True
        self.closes, self.opens = {("bor", "P0", 96): 5}, {}
        self.second, self.logs, self.running, self.unnamed = None, ([], []), [], []
        for table in self.LOGS.values():
            self.db.execute(f"create table {table} (partition text, sequence integer, epoch integer)")
        for store in (*self.LOGS, "lake", "book"):
            self.db.execute(f"create table {store}_writer_took_over (epoch integer)")
        self.db.executescript(
            "create table lake_row (dataset text, partition text, sequence integer, epoch integer);"
            "create table lake_partition (dataset text primary key, parent text, head integer, closed_at integer,"
            " kept_from integer, state text default 'open');"
            "create table book_partition_head (partition text, sequence integer, state text);"
            "create table lake_control_change (sequence integer, epoch integer);"
            "create table book_entry (partition text, first_sequence integer, last_sequence integer, epoch integer);"
            "create table ownership_change (sequence integer, what text, was text, became text, cause text);")
        self.took("book", 90, 94, 95, 100)
        self.took("lake", 92, 99)
        self.moved("bor/P0", "0/0@4", "1/0", 96)
        self.wrote("P0", 90, 5)
        self.wrote("P1", 90, 5)
        self.wrote("P1", 94, 3)

    def took(self, store, *epochs):
        self.db.executemany(f"insert into {store}_writer_took_over values (?)", [(epoch,) for epoch in epochs])

    def changed(self, what, was, became, cause):
        self.db.execute("insert into ownership_change select count(*) + 1, ?, ?, ?, ? from ownership_change",
                        (f"assignment:{what}", was, became, cause))

    def moved(self, item, was, to, epoch):
        """`item`'s move as the record keeps it: its intent, which mints
        nothing, and its switch at `epoch`, with the sequence its source
        closed at (0043, 0045)."""
        self.changed(item, was, f"{was} moving to {to}", "count-changed")
        self.changed(item, f"{was} moving to {to}", f"{to}@{epoch} closed at 7", "PartitionMoved")

    def wrote(self, partition, epoch, many):
        """`many` entries of the book's `partition`, on from its last."""
        for _ in range(many):
            self.db.execute("insert into book_entry select ?, coalesce(max(last_sequence), 0) + 1, "
                            "coalesce(max(last_sequence), 0) + 1, ? from book_entry where partition = ?",
                            (partition, epoch, partition))

    def priced(self, name, epoch, many, after=0):
        """`many` rows of the lake's range `name`, on from its last or, its
        first, from its parent's close, `after`; a full range's rows kept
        from before ranges name none (0019). Its head is raised with them."""
        self.db.execute("insert or ignore into lake_partition values (?, null, 0, null, 1, 'open')", (name,))
        for _ in range(many):
            self.db.execute("insert into lake_row select ?, ?, coalesce(max(sequence), ?) + 1, ? from lake_row "
                            "where coalesce(partition, dataset) = ?",
                            (name.split("/")[0], name if "/" in name else None, after, epoch, name))
        self.db.execute("update lake_partition set head = (select max(sequence) from lake_row where "
                        "coalesce(partition, dataset) = ?) where dataset = ?", (name, name))

    def split(self, parent, *children):
        """`parent` closed at its head, each child opened naming it, its
        head there and its log reaching from the next (`split_partition`)."""
        self.db.execute("update lake_partition set closed_at = head where dataset = ?", (parent,))
        self.db.executemany("insert into lake_partition select ?, dataset, head, null, head + 1, 'open' from lake_partition "
                            "where dataset = ?", [(child, parent) for child in children])

    def dropped(self, name, to):
        """Retention removed `name`'s rows up to sequence `to`."""
        self.db.execute("delete from lake_row where coalesce(partition, dataset) = ? and sequence <= ?", (name, to))
        self.db.execute("update lake_partition set kept_from = max(kept_from, ?) where dataset = ?", (to + 1, name))

    def psql(self, sql, database="meridian", quiet=False, pod=None):
        self.asked.append(sql)
        if "to_regclass" in sql:
            return "t" if self.record else "f"
        db = self.second.db if pod == "db-1" else self.db
        return "\n".join("|".join("" if value is None else str(value) for value in row)
                         for row in db.execute(sql).fetchall())

    def two(self):
        """A second database of the book and the lake, holding nothing; the
        first's own heads, each partition's at its last entry, open."""
        self.second = Recorded()
        for table in ("book_entry", "book_writer_took_over", "lake_writer_took_over"):
            self.second.db.execute(f"delete from {table}")
        self.db.execute("insert into book_partition_head select partition, max(last_sequence), 'open' from book_entry "
                        "group by partition")
        self.second.db.execute("insert into book_partition_head select distinct partition, 0, 'open' from "
                               "(select 'P0' as partition union select 'P1')")
        return self.second

    def across(self, partition, epoch, more):
        """`partition` of the book moved to the second database at `epoch`:
        its entries copied, its head here let go at the last, opened there,
        and `more` written there."""
        last, = self.db.execute("select max(last_sequence) from book_entry where partition = ?", (partition,)).fetchone()
        self.second.db.executemany("insert into book_entry values (?, ?, ?, ?)", self.db.execute(
            "select * from book_entry where partition = ?", (partition,)).fetchall())
        self.db.execute("update book_partition_head set state = 'let-go', sequence = ? where partition = ?", (last, partition))
        self.moved(f"bor/{partition}", "1/0@96" if partition == "P0" else "0/0@4", "1/1", epoch)
        self.second.wrote(partition, epoch, more)
        self.second.db.execute("update book_partition_head set sequence = ? where partition = ?", (last + more, partition))
        return last

    def broken(self):
        """What `properties` says is broken over it, "" where it holds."""
        said = Checks()
        with mock.patch.object(run, "psql", self.psql), mock.patch.object(run, "properties_broken", lambda _: None), \
                mock.patch.object(run, "takeovers_then_seats", lambda: ({}, None)), \
                mock.patch.object(run, "closes_said", lambda: (self.closes, self.opens, *self.logs)), \
                mock.patch.object(run, "movers_running", lambda moves: (self.running, self.unnamed)), \
                mock.patch.object(run, "store_databases", lambda store: [(0, "db-0")] + (
                    [(1, "db-1")] if self.second and store in ("book", "lake") else [])), \
                mock.patch("builtins.print", lambda line, **_: self.printed.append(line)):
            run.properties(said, "two groups rolled")
        (ok, what), = said.said
        return "" if ok else what.partition("held before it: ")[2]


class ACommitAtAMovesTokenIsItsItemsAlone(unittest.TestCase):
    """PR CI 50963125803, reconfigure: "book: 12 commit(s) at an epoch no
    takeover recorded", of epoch 96, the token the record's switch gave P0
    as it moved to group 1 (M2 3.2: an assignment's epoch is raised by the
    mover's compare-and-set; 4.2 steps 4 and 5). Ruled 2026-12-21: a
    commit's epoch is a recorded takeover's, or the one a move gave the
    item it is a commit of, a range's on the range or a child split from it;
    a move's token on anything else is a fault."""

    HALF, OTHER = "drive-data:drive/8000-ffff", "drive-data:drive/0000-7fff"

    def setUp(self):
        self.kept = Recorded()

    def ranged(self):
        """The driver's dataset split at 10, its upper half moved at 97."""
        self.kept.priced("drive-data:drive", 92, 10)
        self.kept.split("drive-data:drive", self.OTHER, self.HALF)
        self.kept.priced(self.HALF, 92, 2, after=10)
        self.kept.priced(self.OTHER, 92, 4, after=10)
        self.kept.moved(f"lake/{self.HALF}", "1/0@0", "0/0", 97)
        self.kept.closes["lake", self.HALF, 97] = 12

    def test_that_no_split_range_was_read_is_said(self):
        """The review of 2026-12-22, F: the split's check held over nothing."""
        said = no_split("two groups rolled")
        self.assertEqual(self.kept.broken(), "")
        self.assertIn(said, self.kept.printed)
        self.kept.printed.clear()
        self.kept.priced("drive:x", 92, 4)
        self.kept.split("drive:x", "drive:x/0", "drive:x/8")
        self.kept.broken()
        self.assertNotIn(said, self.kept.printed)

    def test_its_own_partitions_commits_hold_and_are_said(self):
        self.kept.wrote("P0", 96, 12)
        self.kept.wrote("P0", 100, 4)
        self.assertEqual(self.kept.broken(), "")
        self.assertEqual(self.kept.printed, [no_split("two groups rolled"),
                                             "      properties after two groups rolled: book's commits at a move's token: "
                                             "12 on P0 at epoch 96, given to bor's P0"])

    def test_two_closes_said_at_its_token_are_a_fault(self):
        """The lower one said replaced the other, unseen."""
        self.kept.wrote("P0", 96, 12)
        line = 'a partition moved to another writer group partition="P0" from=0 target=1 closing={} epoch=96'
        with mock.patch.object(run, "MOVES_SAID", {"closes": {}, "opens": {}}):
            run.closes_in("bor", "\n".join(map(line.format, (5, 3))), run.MOVES_SAID)
            self.assertEqual(self.kept.broken(), "book: P0's move at epoch 96 closed at 3 and at 5, as its movers said "
                                                 "it: a token has one close")

    def test_a_commit_at_it_at_or_below_the_moves_close_is_a_fault(self):
        """P0 closed at 5: the source's last entry, its place taken at the
        move's token, leaves a log whole and in epoch order."""
        for at in (5, 4):
            self.kept = Recorded()
            self.kept.wrote("P0", 96, 12)
            self.kept.db.execute("update book_entry set epoch = 96 where partition = 'P0' and first_sequence >= ?", (at,))
            self.assertEqual(self.kept.broken(), f"book: P0 has a commit at sequence {at} at epoch 96, the token a move "
                                                 f"gave bor's P0, which closed at 5")

    def test_a_ranges_commit_at_it_at_the_close_is_a_fault(self):
        self.ranged()
        self.kept.priced(self.HALF, 97, 5)
        self.kept.db.execute("update lake_row set epoch = 97 where partition = ? and sequence = 12", (self.HALF,))
        self.assertEqual(self.kept.broken(), f"lake: {self.HALF} has a commit at sequence 12 at epoch 97, the token a "
                                             f"move gave lake's {self.HALF}, which closed at 12")

    def test_a_move_whose_close_no_log_says_is_named_and_not_held(self):
        self.kept.closes = {("bor", "P0", 90): 2, ("lake", "P0", 96): 9}
        self.kept.wrote("P0", 96, 12)
        self.assertEqual(self.kept.broken(), "")
        self.assertIn("      properties after two groups rolled: not judged: book: P0's first commit at epoch 96, at "
                      "sequence 6, against the close of bor's P0: no mover's log kept says it", self.kept.printed)

    def test_a_target_that_opened_below_its_sources_close_is_a_fault(self):
        """The review of 2026-12-22, B: the opener's line names the sequence
        its own database held. One that lost the source's last two opened
        at 3, commits on from 4, and was judged by its own 3."""
        self.kept.opens["bor", "P0", 96] = 3
        opened = "book: P0 was opened at sequence 3 at epoch 96, and its source closed at 5: 2 sequence(s) lost"
        self.assertEqual(self.kept.broken(), opened)
        self.kept.db.execute("delete from book_entry where partition = 'P0' and first_sequence > 3")
        self.kept.wrote("P0", 96, 4)
        self.assertEqual(self.kept.broken(), f"{opened}; book: P0 has a commit at sequence 4 at epoch 96, the token a "
                                             f"move gave bor's P0, which closed at 5")

    def test_a_target_opened_at_its_sources_close_or_again_past_it_holds(self):
        for opened in (5, 9):
            self.kept.opens["bor", "P0", 96] = opened
            self.assertEqual(self.kept.broken(), "")

    def test_a_live_pods_unread_log_is_a_fault_of_its_own(self):
        self.kept.logs = ["bor-0 runs, ready, and its log could not be read: timed out"], ["bor-1's log: gone"]
        self.assertEqual(self.kept.broken(), "the moves' closes: bor-0 runs, ready, and its log could not be read: timed out")
        self.assertIn("      properties after two groups rolled: not judged: the moves' closes: bor-1's log: gone",
                      self.kept.printed)

    def test_no_close_judged_at_all_with_the_mover_still_running_is_a_fault(self):
        self.kept.closes = {}
        self.assertEqual(self.kept.broken(), "", "its mover was replaced")
        self.assertIn("      properties after two groups rolled: not judged: the moves' closes: none of 1 move(s)' is known, "
                      "and no mover runs still", self.kept.printed)
        self.kept.running = [("bor", "P0", 96, "bor-0")]
        self.assertEqual(self.kept.broken(), "the moves' closes: none of 1 move(s)' is judged, and bor-0, which moved "
                                             "bor's P0 at epoch 96, runs still: its log was read and holds none, or has "
                                             "rotated past it (kubectl reads the newest file alone)")
        self.kept.running, self.kept.unnamed = [], [("bor", "P0", 96)]
        self.assertEqual(self.kept.broken(), "")
        self.assertIn("      properties after two groups rolled: not judged: the moves' closes: none of 1 move(s)' is known, "
                      "and the mover of bor's P0 at epoch 96 is not named", self.kept.printed)
        self.kept.closes = {("lake", "drive", 98): 3}
        self.kept.moved("lake/drive", "0/0@92", "1/0", 98)
        self.assertEqual(self.kept.broken(), "", "one is judged: the other is said")

    def test_where_no_mover_says_the_close_its_target_is_no_judge_of_itself(self):
        self.kept.closes, self.kept.opens = {}, {("bor", "P0", 96): 5}
        self.kept.wrote("P0", 96, 2)
        self.assertEqual(self.kept.broken(), "")
        self.assertIn("      properties after two groups rolled: not judged: book: P0's first commit at epoch 96, at "
                      "sequence 6, against the close of bor's P0: no mover's log kept says it (its target opened it at 5)",
                      self.kept.printed)
        self.kept.db.execute("update book_entry set epoch = 96 where partition = 'P0' and first_sequence = 5")
        self.assertEqual(self.kept.broken(), "book: P0 has a commit at sequence 5 at epoch 96, the token a move gave "
                                             "bor's P0, which its target opened at 5")

    def test_another_partitions_commits_at_it_are_a_fault_named(self):
        self.kept.wrote("P0", 96, 12)
        self.kept.wrote("P1", 96, 3)
        self.assertEqual(self.kept.broken(), "book: 3 commit(s) on P1 at epoch 96, the token a move gave bor's P0")
        self.assertIn("12 on P0 at epoch 96, given to bor's P0; 3 on P1 at epoch 96, given to bor's P0",
                      "".join(self.kept.printed))

    def test_an_epoch_in_neither_list_is_a_fault(self):
        self.kept.wrote("P0", 96, 12)
        self.kept.wrote("P0", 98, 2)
        self.assertEqual(self.kept.broken(), "book: 2 commit(s) on P0 at epoch 98, which no takeover recorded and no "
                                             "move gave it")

    def test_only_a_switch_gives_a_token(self):
        """Not a seed's row (the epoch a head was found at), an intent's or
        an abort's (the token unchanged, M2 4.2), nor an assignment's."""
        for was, became, cause in ((None, "0/0@97", "seed"),
                                   ("0/0@97", "0/0@97 moving to 1/0", "PartitionMoved"),
                                   ("0/0@97", "0/0@97 moving to 1/0", "count-changed"),
                                   ("0/0@97 moving to 1/0", "0/0@97", "PartitionMoveAborted"),
                                   (None, "0/0@97", "ItemAssigned")):
            self.kept = Recorded()
            self.kept.changed("bor/P1", was, became, cause)
            self.kept.wrote("P1", 97, 1)
            self.assertIn("1 commit(s) on P1 at epoch 97, which no takeover recorded", self.kept.broken(), cause)

    def test_a_commit_at_it_kept_after_its_successors_is_still_a_fault(self):
        self.kept.wrote("P0", 100, 1)
        self.kept.wrote("P0", 96, 1)
        self.assertEqual(self.kept.broken(), "book: 1 commit(s) at an epoch below one before it: "
                                             "P0 sequence 7 at epoch 96 after 100")

    def test_each_step_down_is_named_by_partition_sequence_and_both_epochs_the_first_of_many(self):
        """PR CI 51017592445 said "lake: 2 commit(s) at an epoch below one
        before it" and named neither: the range, the sequence and the two
        epochs were read from the cluster by hand."""
        for at in range(run.STEPS_NAMED + 2):
            self.kept.wrote("P1", 100, 1)
            self.kept.wrote("P1", 96, 1)
        said = self.kept.broken()
        self.assertTrue(said.startswith(f"book: {run.STEPS_NAMED + 2} commit(s) at an epoch below one before it: "
                                        "P1 sequence "), said)
        self.assertEqual(said.count(" at epoch 96 after 100"), run.STEPS_NAMED, said)
        self.assertIn("after 100; and 2 more; book: ", said)

    def test_a_ranges_token_holds_on_it_and_on_a_child_split_from_it(self):
        self.ranged()
        self.kept.priced(self.HALF, 97, 5)
        self.assertEqual(self.kept.broken(), "")
        self.kept.split(self.HALF, "drive-data:drive/8000-bfff", "drive-data:drive/c000-ffff")
        self.kept.priced("drive-data:drive/8000-bfff", 97, 2, after=17)
        self.kept.priced("drive-data:drive/c000-ffff", 97, 3, after=17)
        self.assertEqual(self.kept.broken(), "")

    def descended(self):
        """The moved half split twice more, and its sibling once."""
        self.ranged()
        self.kept.split(self.HALF, "drive-data:drive/8000-bfff", "drive-data:drive/c000-ffff")
        self.kept.split("drive-data:drive/8000-bfff", "drive-data:drive/8000-9fff", "drive-data:drive/a000-bfff")
        self.kept.split(self.OTHER, "drive-data:drive/0000-3fff", "drive-data:drive/4000-7fff")

    def test_a_ranges_token_holds_on_a_child_of_its_child(self):
        """However many splits down its line (ruled 2026-12-21)."""
        self.descended()
        self.kept.priced("drive-data:drive/8000-9fff", 97, 2, after=12)
        self.kept.priced("drive-data:drive/a000-bfff", 97, 2, after=12)
        self.assertEqual(self.kept.broken(), "")

    def test_a_ranges_token_on_its_sibling_its_siblings_child_or_its_parent_is_a_fault(self):
        for name, after in ((self.OTHER, 14), ("drive-data:drive/0000-3fff", 14), ("drive-data:drive/4000-7fff", 14),
                            ("drive-data:drive", 10)):
            self.setUp()
            self.descended()
            self.kept.priced(name, 97, 1, after=after)
            self.assertIn(f"lake: 1 commit(s) on {name} at epoch 97, the token a move gave lake's {self.HALF}",
                          self.kept.broken())

    def test_no_other_stores_commit_is_at_it(self):
        """A store that moves no item, the lake's control partition, and an
        item of the same name in the other store that moves some."""
        self.kept.moved("conductor/P2", "0/0@4", "1/0", 97)
        self.kept.db.execute("insert into config_change values ('P0', 1, 96), ('P2', 1, 97)")
        self.kept.db.execute("insert into lake_control_change values (1, 96)")
        self.kept.priced("P0", 96, 1)
        said = self.kept.broken()
        for store, partition in (("config", "P0"), ("lake", "P0"), ("lake control", "control")):
            self.assertIn(f"{store}: 1 commit(s) on {partition} at epoch 96, the token a move gave bor's P0", said)
        self.assertIn("config: 1 commit(s) on P2 at epoch 97, the token a move gave conductor's P2", said)

    def test_the_record_is_read_after_the_change_logs(self):
        """A switch is made before any commit at its token, so the record
        read after them holds the move of every commit they show."""
        self.kept.wrote("P0", 96, 1)
        self.kept.broken()
        logs = [n for n, sql in enumerate(self.kept.asked) if "_writer_took_over" in sql]
        record = [n for n, sql in enumerate(self.kept.asked) if "ownership_change" in sql]
        self.assertTrue(logs and record and max(logs) < min(record), self.kept.asked)

    def test_where_there_is_no_record_no_move_excuses_a_commit(self):
        self.kept.record = False
        self.kept.wrote("P0", 96, 12)
        self.assertEqual(self.kept.broken(), "book: 12 commit(s) on P0 at epoch 96, which no takeover recorded and no "
                                             "move gave it")


class AMoveBetweenDatabasesIsReadInBoth(unittest.TestCase):
    """The review of 2026-12-22, C: the change logs' own properties were
    read from the first database alone, so what a move to another lost or
    replaced there was seen by nothing."""

    def setUp(self):
        self.kept = Recorded()
        self.kept.wrote("P0", 96, 3)
        self.second = self.kept.two()

    def test_a_move_between_databases_holds_and_its_close_is_the_let_go_heads(self):
        self.assertEqual(self.kept.across("P0", 101, 4), 8)
        self.assertEqual(self.kept.broken(), "")
        self.assertEqual([line for line in self.kept.printed if "not judged" in line], [no_split("two groups rolled")])

    def test_a_sequence_missing_there_is_a_fault(self):
        self.kept.across("P0", 101, 4)
        self.second.db.execute("delete from book_entry where partition = 'P0' and first_sequence = 10")
        self.assertEqual(self.kept.broken(), "book: database 1: 1 sequence(s) missing or taken twice")

    def test_a_stale_commit_kept_there_is_a_fault(self):
        self.kept.across("P0", 101, 4)
        self.second.db.execute("update book_entry set epoch = 95 where partition = 'P0' and first_sequence = 11")
        self.assertEqual(self.kept.broken(), "book: database 1: 1 commit(s) at an epoch below one before it: "
                         "P0 sequence 11 at epoch 95 after 101")

    def test_a_commit_there_in_the_place_of_the_sources_last_is_a_fault_with_no_log_kept(self):
        self.kept.across("P0", 101, 4)
        self.second.db.execute("update book_entry set epoch = 101 where partition = 'P0' and first_sequence >= 7")
        self.assertEqual(self.kept.broken(), "book: database 1: P0 has a commit at sequence 7 at epoch 101, the token a "
                                             "move gave bor's P0, which closed at 8")

    def test_a_let_go_head_is_no_close_where_a_later_move_named_its_database(self):
        """An injected abort leaves the target's row let go where the copy
        stood: no close of the move that went the other way before it."""
        self.kept.across("P0", 101, 4)
        self.kept.changed("bor/P0", "1/1@101", "1/1@101 moving to 0/0", "count-changed")
        self.kept.changed("bor/P0", "1/1@101 moving to 0/0", "1/1@101", "PartitionMoveAborted")
        self.kept.db.execute("update book_partition_head set sequence = 11 where partition = 'P0'")
        self.assertEqual(self.kept.broken(), "")
        self.assertIn("      properties after two groups rolled: not judged: book: database 1: P0's first commit at epoch "
                      "101, at sequence 9, against the close of bor's P0: no mover's log kept says it", self.kept.printed)

    def test_an_epoch_only_the_other_database_recorded_holds_on_what_moved_alone(self):
        self.kept.across("P0", 101, 4)
        self.second.db.execute("update book_partition_head set sequence = 1 where partition = 'P1'")
        self.second.wrote("P1", 90, 1)
        self.assertEqual(self.kept.broken(), "book: database 1: 1 commit(s) on P1 at epoch 90, which database 0's "
                                             "takeovers recorded, and no move between databases took P1")

    def test_copies_an_accounts_move_brought_are_said_and_not_held_whole(self):
        """An account's move copies its own entries of a partition whose
        home is elsewhere, with those of other accounts missing between."""
        for sequence in (2, 5, 7):
            self.second.db.execute("insert into book_entry values ('P1', ?, ?, 90)", (sequence, sequence))
        self.assertEqual(self.kept.broken(), "")
        self.assertIn("      properties after two groups rolled: not judged: book: database 1: P1's 2 step(s) between "
                      "entries: its home is another database, so they are copies", self.kept.printed)

    def test_but_a_partition_whose_home_is_there_is_held_whole(self):
        self.kept.changed("bor/P1", None, "1/1@0", "ItemAssigned")
        for sequence in (2, 5):
            self.second.db.execute("insert into book_entry values ('P1', ?, ?, 90)", (sequence, sequence))
        self.assertIn("book: database 1: 1 step(s) over missing entries of P1, whose home it is", self.kept.broken())

    def test_one_sequence_twice_is_a_fault_among_copies_too(self):
        for epoch in (90, 94):
            self.second.db.execute("insert into book_entry values ('P1', 5, 5, ?)", (epoch,))
        self.assertEqual(self.kept.broken(), "book: database 1: 1 sequence(s) missing or taken twice")

    def test_a_move_there_undone_on_purpose_is_no_loss(self):
        """The rebalance class's injected abort: no token minted, the
        target's copy without a hole, its row let go there."""
        self.kept.changed("bor/P1", "0/0@4", "0/0@4 moving to 1/1", "count-changed")
        self.kept.changed("bor/P1", "0/0@4 moving to 1/1", "0/0@4", "PartitionMoveAborted")
        self.second.db.execute("update book_partition_head set state = 'let-go', sequence = 6 where partition = 'P1'")
        self.second.wrote("P1", 90, 5)
        self.second.wrote("P1", 94, 1)
        self.assertEqual(self.kept.broken(), "")

    def test_past_its_let_go_head_a_partitions_rows_are_copies_and_below_it_they_are_held(self):
        self.kept.across("P0", 101, 4)
        self.kept.db.execute("insert into book_entry values ('P0', 11, 11, 101)")
        self.assertEqual(self.kept.broken(), "")
        self.kept.db.execute("delete from book_entry where partition = 'P0' and first_sequence = 8")
        self.assertEqual(self.kept.broken(), "book: 1 sequence(s) missing or taken twice")

    def test_a_range_of_the_lake_moved_there_is_held_too(self):
        self.kept.priced("drive:x", 92, 4)
        self.second.priced("drive:x", 92, 4)
        self.kept.db.execute("update lake_partition set state = 'let-go'")
        self.kept.moved("lake/drive:x", "0/0@92", "1/1", 102)
        self.second.priced("drive:x", 102, 3)
        self.assertEqual(self.kept.broken(), "")
        self.second.db.execute("delete from lake_row where sequence = 6")
        self.assertEqual(self.kept.broken(), "lake: database 1: 1 sequence(s) missing or taken twice")

    def test_the_other_databases_control_log_is_held_to_its_own_takeovers(self):
        self.second.db.execute("insert into lake_control_change values (1, 99)")
        self.assertEqual(self.kept.broken(), "lake control: database 1: 1 commit(s) on control at epoch 99, which no "
                                             "takeover recorded and no move gave it")

    def test_the_classes_after_the_failures_are_read_too(self):
        """`writer_groups` and `rebalance` make the moves, after the last
        class the properties followed."""
        with open(run.__file__, encoding="utf-8") as source:
            text = source.read()
        for asked in ('properties(s, "writer groups")', 'properties(s, "rebalance")', 'driver_rpo_held(s, "rebalance")'):
            self.assertIn(asked, text[text.index("def main("):])


class AMovesCloseIsWhatItsMembersSaid(unittest.TestCase):
    """The lines are the runs' own, of PR CI 50963125803: colours in, the
    mover's, the opener's and one of a mover stopped before its open."""

    MOVED = ('\x1b[2m2026-12-22T04:01:09.517711Z\x1b[0m \x1b[32m INFO\x1b[0m \x1b[2mmeridian_bor::partition_moves\x1b[0m'
             '\x1b[2m:\x1b[0m a partition moved to another writer group \x1b[3mpartition\x1b[0m\x1b[2m=\x1b[0m"P0" '
             '\x1b[3mfrom\x1b[0m\x1b[2m=\x1b[0m0 \x1b[3mtarget\x1b[0m\x1b[2m=\x1b[0m1 '
             '\x1b[3mclosing\x1b[0m\x1b[2m=\x1b[0m12102 \x1b[3mepoch\x1b[0m\x1b[2m=\x1b[0m58')
    OPENED = ('INFO meridian_bor::postgres::placing: a partition moved into this writer group is opened by its writer '
              'from the record partition="P0" group=1 database=1 closing={} epoch=58')
    FINISHED = ('INFO meridian_bor::partition_moves: a move its mover stopped in after its source let go is finished '
                'from the record partition="P7" from=1 target=1 closing=1089 epoch=39')
    RANGE = ('INFO meridian_lake::partition_moves: a range moved to another writer group '
             'partition="drive-data:drive/8000-ffff" from=1 target=1 closing=1334 epoch=32')
    SPLIT = ('INFO meridian_lake::service: a range was split: its children number on from its close '
             'parent="drive-data:drive" closing_sequence=800')

    @staticmethod
    def pod(component, restarts=0, ready=True, uid="1", began="2026-12-22T03:00:00Z", going=False):
        return {"metadata": {"name": f"{component}-pod", "uid": uid, "labels": {"meridian.dev/component": component},
                             **({"deletionTimestamp": began} if going else {})},
                "spec": {"containers": [{"name": component}]},
                "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": str(ready)}], "containerStatuses": [
                    {"name": component, "restartCount": restarts, "state": {"running": {"startedAt": began}}}]}}

    def read(self, logs, refused=(), pods=None, again=None, kept=None, answers_after=10**6):
        """`closes_said` over pods' `{(component, previous): lines}`, those
        `refused` not answered; `again` the pods as listed a second time,
        `kept` what the run read before; those refused answer after
        `answers_after` reads."""
        self.reads = []

        def kubectl(*args, **_):
            asked = args[1].removesuffix("-pod"), "--previous" in args
            self.reads.append(asked)
            if self.reads.count(asked) > answers_after:
                return types.SimpleNamespace(stdout="\n".join(logs.get(asked, [])).encode(), returncode=0, stderr=b"")
            return types.SimpleNamespace(stdout="\n".join(logs.get(asked, [])).encode(), returncode=int(asked in refused),
                                         stderr=b"the kubelet did not answer")
        pods = pods or [self.pod(component, int((component, True) in {*logs, *refused}))
                        for component in sorted({c for c, _ in (*logs, *refused)})]
        lists, clock = [pods], [0]

        def slept(seconds):
            clock[0] += seconds
        with mock.patch.object(run, "out", lambda *_, **__: json.dumps(
                {"items": lists.pop() if lists else pods if again is None else again})), \
                mock.patch.object(run, "time", types.SimpleNamespace(time=lambda: clock[0], sleep=slept)), \
                mock.patch.object(run, "kubectl", kubectl), \
                mock.patch.object(run, "MOVES_SAID", {"closes": {}, "opens": {}} if kept is None else kept):
            return run.closes_said()

    def said(self, logs):
        closes, opens, unread, gone = self.read(logs)
        self.assertEqual((unread, gone), ([], []))
        return closes, opens

    def test_a_close_read_once_is_kept_for_the_run(self):
        """The review of 2026-12-22, D: a mover's close went with its pod."""
        kept = {"closes": {}, "opens": {}}
        self.read({("bor", False): [self.MOVED]}, kept=kept)
        self.assertEqual(self.read({("bor", False): ["a line"]}, kept=kept)[0], {("bor", "P0", 58): 12102})

    def test_the_logs_are_read_before_an_upgrade_replaces_their_pods(self):
        order = []
        with mock.patch.object(run, "closes_said", lambda: order.append("read") or ({}, {}, [], [])), \
                mock.patch.object(run, "pins_held", lambda *_, **__: order.append("upgraded")), \
                mock.patch.object(run, "helm_takes_counts", lambda: []):
            run.upgrade("bor.writerGroups=2")
        self.assertEqual(order, ["read", "upgraded"])

        def refused():
            raise SystemExit("no answer")
        with mock.patch.object(run, "closes_said", refused), mock.patch.object(run, "pins_held", lambda *_, **__: "upgraded"), \
                mock.patch.object(run, "helm_takes_counts", lambda: []), mock.patch("builtins.print") as printed:
            self.assertEqual(run.upgrade("bor.writerGroups=2"), "upgraded")
        self.assertIn("no answer", str(printed.call_args_list))

    def test_a_live_pod_whose_log_does_not_read_is_named(self):
        refused = {("bor", False)}
        self.assertEqual(self.read({}, refused)[2:],
                         (["bor-pod runs, ready, and its log could not be read: the kubelet did not answer"], []))
        for what, given in {"gone since": dict(again=[]), "replaced since": dict(again=[self.pod("bor", uid="2")]),
                            "not ready": dict(pods=[self.pod("bor", ready=False)]),
                            "going": dict(pods=[self.pod("bor", going=True)])}.items():
            _, _, unread, gone = self.read({}, refused, **given)
            self.assertEqual(unread, [], what)
            self.assertEqual(gone, ["bor-pod's log: the kubelet did not answer"], what)

    def test_a_live_pods_log_is_read_again_before_it_is_named(self):
        """The second review of 2026-12-22, 8: one failed read of a ready
        pod's log was a fault, and nothing had been lost."""
        closes, _, unread, gone = self.read({("bor", False): [self.MOVED]}, {("bor", False)}, answers_after=1)
        self.assertEqual((closes, unread, gone), ({("bor", "P0", 58): 12102}, [], []))
        self.assertEqual(len(self.read({}, {("bor", False)})[2]), 1)
        self.assertEqual(len(self.reads), 1 + 10, "asked again every 2s within STORE_LOGS_TIMEOUT, 20s")

    def test_a_live_pods_log_that_answers_nothing_is_said(self):
        """Every member says something as it starts, so nothing at all is
        a log just rotated, not one that says no close."""
        _, _, unread, gone = self.read({("bor", False): []})
        self.assertEqual((unread, gone), ([], ["bor-pod's log: read, and empty"]))

    def test_a_run_befores_log_that_does_not_read_is_said_alone(self):
        _, _, unread, gone = self.read({("bor", False): ["a line"]}, {("bor", True)})
        self.assertEqual((unread, gone), ([], ["bor-pod's log of its run before: the kubelet did not answer"]))

    def test_a_mover_runs_still_where_its_container_began_before_its_switch(self):
        """The mover is the holder of its store's group-0 seat: the member
        of the last such takeover before the switch."""
        def psql(sql, **_):
            if "assignment:" in sql:
                return "96|1797911370.5|bor/P0"
            return "5|bor-pod" if "from book_writer_took_over" in sql else ""
        feed = [("bor", 0, 1, 5, False), ("bor", 1, 1, 7, False), ("bor", 0, 1, 97, False)]
        for began, going, want in (("2026-12-22T03:00:00Z", False, [("bor", "P0", 96, "bor-pod")]),
                                   ("2026-12-22T04:00:00Z", False, []), ("2026-12-22T03:00:00Z", True, [])):
            pods = {"items": [self.pod("bor", began=began, going=going)]}
            with mock.patch.object(run, "psql", psql), mock.patch.object(run, "seat_feed", lambda: feed), \
                    mock.patch.object(run, "out", lambda *_, **__: json.dumps(pods)):
                self.assertEqual(run.movers_running({("bor", "P0", 96)}), (want, []))
                self.assertEqual(run.movers_running({("bor", "P1", 98)}), ([], [("bor", "P1", 98)]))

    def test_each_line_that_says_a_close_is_read(self):
        self.assertEqual(self.said({("bor", False): [self.MOVED, "a line of nothing"], ("bor-group-1", True): [self.FINISHED],
                                    ("bor-group-1", False): ["started"],
                                    ("lake", False): [self.RANGE, self.SPLIT], ("street", False): [self.MOVED]}),
                         ({("bor", "P0", 58): 12102, ("bor", "P7", 39): 1089,
                           ("lake", "drive-data:drive/8000-ffff", 32): 1334}, {}))

    def test_the_movers_line_is_the_close_and_the_openers_its_open(self):
        """An opener that lost a tail says a lower sequence, and one that
        opens the item again after a later move was undone a higher one."""
        for at, opened in ((12100, 12100), (13000, 13000)):
            for lines in ([self.OPENED.format(at), self.MOVED], [self.MOVED, self.OPENED.format(at)]):
                self.assertEqual(self.said({("bor", False): lines}),
                                 ({("bor", "P0", 58): 12102}, {("bor", "P0", 58): opened}))
        self.assertEqual(self.said({("bor", False): [self.OPENED.format(13000)], ("bor-group-1", False): [
            self.OPENED.format(12102)]}), ({}, {("bor", "P0", 58): 12102}))

    def test_two_closes_at_one_token_are_a_fault(self):
        """One switch gives one token, at one close: a second said at it, by
        this log or another's, is a fault and never replaces the first."""
        other = self.MOVED.replace("12102", "12090")
        for logs in ({("bor", False): [self.MOVED, other]}, {("bor", False): [other], ("bor-group-1", False): [self.MOVED]}):
            kept = {"closes": {}, "opens": {}}
            self.read(logs, kept=kept)
            self.assertEqual(run.closes_differ(kept), [("bor", "P0's move at epoch 58 closed at 12090 and at 12102, "
                                                               "as its movers said it: a token has one close")])
        kept = {"closes": {}, "opens": {}}
        self.read({("bor", False): [self.MOVED, self.MOVED, self.OPENED.format(13000), self.OPENED.format(12102)],
                   ("bor-group-1", False): [self.MOVED]}, kept=kept)
        self.assertEqual(run.closes_differ(kept), [], "one close said again, and opens, are none")

    def test_the_words_are_the_products_own(self):
        source = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "crates")
        text = ""
        for path in ("bor/src/partition_moves.rs", "bor/src/postgres/placing.rs", "lake/src/partition_moves.rs"):
            with open(os.path.join(source, path), encoding="utf-8") as held:
                text += re.sub(r"\\\n\s*", "", held.read())
        for words in (*run.CLOSED_WORDS, run.OPENED_WORDS):
            self.assertIn(f'"{words}"', text)


class AChildFollowsItsParentsClose(unittest.TestCase):
    """A split closes a range at N and opens two children, each numbering
    from N + 1 at the parent's token (the lake's `split_partition`). Read by
    range, a change log says nothing of the step between them, where a split
    could lose rows: ruled 2026-12-21, each child's first sequence follows
    its parent's close, its first epoch not below the parent's last, and
    what cannot be told is said by name."""

    WHOLE, CHILDREN = "drive-data:drive", ("drive-data:drive/0000-7fff", "drive-data:drive/8000-ffff")

    def split(self, wrong=None, after=10, epoch=92):
        """The dataset split at 10, its rows to epoch 92, each child holding
        rows from 11; `wrong` its rows from past `after` at `epoch`."""
        self.kept = Recorded()
        self.kept.took("lake", 87)
        self.kept.priced(self.WHOLE, 87, 4)
        self.kept.priced(self.WHOLE, 92, 6)
        self.kept.split(self.WHOLE, *self.CHILDREN)
        for child in self.CHILDREN:
            self.kept.priced(child, *((epoch, 3, after) if child == wrong else (92, 3, 10)))

    def test_children_that_follow_it_hold(self):
        self.split()
        self.assertEqual((self.kept.broken(), self.kept.printed), ("", []))

    def test_a_gap_an_overlap_and_a_lower_epoch_are_faults_on_either_child(self):
        for child in self.CHILDREN:
            for wrong, said in ((dict(after=12), f"{child} begins at sequence 13, and {self.WHOLE} closed at 10: "
                                                 f"2 sequence(s) missing between them"),
                                (dict(after=8), f"{child} begins at sequence 9, and {self.WHOLE} closed at 10: "
                                                f"2 sequence(s) taken twice"),
                                (dict(epoch=87), f"{child} begins at epoch 87, below 92, the last of {self.WHOLE}")):
                self.split(child, **wrong)
                self.assertEqual(self.kept.broken(), f"lake: {said}")

    def test_a_parents_rows_short_of_its_close_or_past_it_are_faults(self):
        self.split()
        self.kept.db.execute("delete from lake_row where partition is null and sequence = 10")
        self.assertEqual(self.kept.broken(), f"lake: {self.WHOLE} closed at 10, and its rows end at 9")
        self.split()
        self.kept.priced(self.WHOLE, 92, 1)
        self.assertEqual(self.kept.broken(), f"lake: {self.WHOLE} closed at 10, and its rows end at 11")

    def test_a_childs_rows_lost_whole_are_a_fault(self):
        for child in self.CHILDREN:
            self.split()
            self.kept.db.execute("delete from lake_row where partition = ?", (child,))
            self.assertEqual(self.kept.broken(), f"lake: {child} is at sequence 13, and none of its rows from 11 is kept")

    def test_a_child_with_no_rows_yet_is_said_by_name(self):
        self.split()
        self.kept.split(self.CHILDREN[1], "drive-data:drive/8000-bfff", "drive-data:drive/c000-ffff")
        self.assertEqual(self.kept.broken(), "")
        self.assertEqual(self.kept.printed, [
            f"      properties after two groups rolled: not judged: {child} has no row yet, after "
            f"{self.CHILDREN[1]}'s close at 13" for child in ("drive-data:drive/8000-bfff", "drive-data:drive/c000-ffff")])

    def test_a_parent_that_wrote_none_is_judged_by_the_one_before_it(self):
        self.split()
        self.kept.split(self.CHILDREN[1], "drive-data:drive/8000-bfff", "drive-data:drive/c000-ffff")
        self.kept.split("drive-data:drive/8000-bfff", "drive-data:drive/8000-9fff", "drive-data:drive/a000-bfff")
        self.kept.priced("drive-data:drive/c000-ffff", 92, 1, after=13)
        self.kept.priced("drive-data:drive/8000-9fff", 92, 1, after=13)
        self.kept.priced("drive-data:drive/a000-bfff", 87, 1, after=13)
        self.assertEqual(self.kept.broken(), "lake: drive-data:drive/a000-bfff begins at epoch 87, below 92, the last "
                                             "of drive-data:drive/8000-ffff")

    def test_rows_retention_dropped_are_said_and_the_rest_still_judged(self):
        self.split()
        self.kept.dropped(self.WHOLE, 10)
        self.assertEqual(self.kept.broken(), "")
        self.assertEqual(self.kept.printed, [
            f"      properties after two groups rolled: not judged: {child}'s first epoch, 92, against {self.WHOLE}'s "
            f"last: retention dropped the rows it closed with" for child in self.CHILDREN])
        for child in self.CHILDREN:
            self.split(child, after=12)
            self.kept.dropped(self.WHOLE, 10)
            self.assertIn(f"{child} begins at sequence 13", self.kept.broken())
            self.split()
            self.kept.dropped(child, 11)
            self.assertEqual(self.kept.broken(), "")
            self.assertIn(f"not judged: {child}'s first sequence: retention dropped its rows to 11",
                          "".join(self.kept.printed))
            self.kept.db.execute("delete from lake_row where partition = ? and sequence = 12", (child,))
            self.assertIn(f"{child} begins at sequence 13", self.kept.broken())
            self.split()
            self.kept.dropped(child, 13)
            self.assertEqual(self.kept.broken(), "")
            self.assertIn(f"not judged: {child}'s first sequence: retention dropped its rows to 13",
                          "".join(self.kept.printed))

    def test_a_parent_with_no_close_recorded_is_said(self):
        self.split()
        self.kept.db.execute("update lake_partition set closed_at = null")
        self.assertEqual(self.kept.broken(), "")
        self.assertEqual(self.kept.printed, [f"      properties after two groups rolled: not judged: {child} was split "
                                             f"from {self.WHOLE}, which holds no close" for child in self.CHILDREN])


class ALogCorruptedOnPurposeIsLeftOutAlone(unittest.TestCase):
    """PR CI 50963125803, tolerant: bit-rot flipped a page of config_change
    on purpose, and after it and the five classes that followed,
    "properties after ...: the change logs could not be read". Each store's
    takeovers are read with the order its control log recorded them in, and
    config's is that table. Ruled 2026-12-21: that order alone is left out,
    said, and all else of the store, and every other store, still asked."""

    # Each store's one seat, seeded at 1 and taken at 5 and 9: generation 1.
    ROWS = [(1, 5, 100, "a", 1), (1, 9, 200, "b", 2)]

    def said(self, corrupted=("config_change",), unread=("config_change",), rows=None, seats=None):
        """`properties` with `corrupted` flipped on purpose and any read of
        a table in `unread` refused: `(its fault, "" where it holds, what it
        printed)`. `rows` and `seats` are the stores' own where given."""
        printed, said = [], Checks()

        def psql(sql, **_):
            if any(table in sql for table in unread):
                raise SystemExit("kubectl exec failed (3)")
            if "'log|'" in sql:
                return "log|0|0"
            store = next((store for store in ("book", "lake", "config", "street", "instrument")
                          if f"from {store}_writer_took_over t" in sql), None)
            if store is None or "string_agg(g ||" not in sql:
                return ""
            return ";".join(f"{g}|{e}|{at}|{n if store != 'book' and 'c.sequence' in sql else ''}|{member}"
                            for g, e, at, member, n in (rows or {}).get(store, self.ROWS))
        feed = [(store, 0, 1, epoch, epoch == 1) for epoch in (1, 5, 9)
                for store in ("bor", "lake", "conductor", "street", "instrument")]
        with mock.patch.object(run, "CORRUPTED", set(corrupted)), mock.patch.object(run, "psql", psql), \
                mock.patch.object(run, "store_databases", lambda store: [(0, "db-0")]), \
                mock.patch.object(run, "seat_feed", lambda: feed if seats is None else seats), \
                mock.patch.object(run, "mint_faults", lambda _: []), \
                mock.patch.object(run, "held_no_lease", lambda at_ns: False), \
                mock.patch.object(run, "properties_broken", lambda _: None), \
                mock.patch("builtins.print", lambda line, **_: printed.append(line)):
            run.properties(said, "bit-rot")
        (ok, what), = said.said
        return "" if ok else what.partition("held before it: ")[2], printed

    def test_the_corrupted_log_is_not_read_and_its_order_is_said_left_out(self):
        fault, printed = self.said()
        self.assertEqual(fault, "")
        self.assertEqual(printed, [no_split("bit-rot"), "      properties after bit-rot: config's takeovers not held to the order "
                                   "config_change recorded them in: this run corrupted that table on purpose (bit-rot); "
                                   "held to their stamps' order, as the book's are"])

    def test_nothing_is_said_or_left_out_where_nothing_was_corrupted(self):
        """But that no split range was read."""
        self.assertEqual(self.said(corrupted=(), unread=()), ("", [no_split("bit-rot")]))

    def test_a_log_not_read_and_not_corrupted_on_purpose_is_still_a_fault(self):
        for corrupted, unread in (((), "config_change"), (("config_change",), "street_change"),
                                  (("config_change",), "config_writer_took_over")):
            with self.assertRaises(SystemExit):
                self.said(corrupted=corrupted, unread=(unread,))

    def test_all_else_of_its_takeovers_is_still_asked(self):
        for rows, wanted in (
                (self.ROWS + [(1, 9, 300, "c", 3)], "config: database 0 records two takeovers at epoch 9 of generation 1"),
                (self.ROWS + [(1, 12, 300, "c", 3)],
                 "config: the takeover at epoch 12 of generation 1 is no seat taken in the ownership record"),
                ([(1, 9, 100, "b", 1), (1, 5, 200, "a", 2)],
                 "config: database 0 records a's takeover at epoch 5 of generation 1 after one at epoch 9 of "
                 "generation 1")):
            self.assertEqual(self.said(rows={"config": rows})[0], wanted)
        seats = [("conductor", 0, 1, 9, False), ("conductor", 0, 1, 5, False)]
        self.assertIn("config: writer group 0's seat went from epoch 9 of generation 1 to epoch 5 of generation 1 in "
                      "the record", self.said(seats=seats)[0])

    def test_every_other_store_is_asked_in_full(self):
        """By its own log's order, which its stamps do not show."""
        rows = [(1, 5, 100, "a", 2), (1, 9, 200, "b", 1)]
        for store in ("lake", "street", "instrument"):
            self.assertEqual(self.said(rows={store: rows})[0],
                             f"{store}: database 0 records a's takeover at epoch 5 of generation 1 after one at epoch 9 "
                             f"of generation 1")

    def test_a_sole_raise_stamped_across_a_take_is_no_fault_without_the_log(self):
        """What is left out: PR CI 49168594006's pair, whose stamps read the
        other way round, holds by its log and holds with that log gone."""
        logged = TakeoversAreOrderedByWhatTheirStampsShow.LOGGED
        without = {0: [(*row[:4], None) for row in logged[0]]}
        for took in (logged, without):
            self.assertEqual(run.takeover_faults(took, TakeoversAreOrderedByWhatTheirStampsShow.SEATS,
                                                 lone=lambda at_ns: True), [])


class Moved:
    """The stores as the rebalance class's `moves` drives them, two writer
    groups' over one database and then two, in SQLite in memory: each
    database's heads, rows and accounts, `psql` answering by its pod (none
    is the first). A move is made of an item the ownership record holds, by
    the group and from the database it is in, and by no other; a split
    makes its children's rows there in place of their parent's (rows PR 1b).
    The databases' count raised, each of group 1's items goes home to
    database 1, its head in the first let go, but a split dataset's ranges:
    those stay, and one asked by hand to another database is refused (the
    hold, ruled 2026-12-23). `also` is another range of group 1's, as the ha
    run's flood leaves; `held` False, a lake without the hold."""

    WHOLE = "drive-data:drive"
    HALVES = (f"{WHOLE}/0000-7fff", f"{WHOLE}/8000-ffff")

    def __init__(self, also=(), held=True):
        self.asked, self.aborts, self.tools, self.held = [], [], [], held
        self.lowered = []
        self.said = Checks()
        self.dbs = {None: sqlite3.connect(":memory:"), 1: sqlite3.connect(":memory:")}
        for db in self.dbs.values():
            db.executescript(
                "create table lake_partition (dataset text primary key, writer_group integer, closed_at integer,"
                " state text);"
                "create table lake_row (dataset text, partition text, sequence integer, recorded_at_ns integer);"
                "create table book_partition_head (partition text primary key, writer_group integer, state text);"
                "create table book_account (account_id text, partition text);"
                "create table book_entry (account_id text);")
        first = self.dbs[None]
        # The driver goes on writing: its newest row is ever after a check began.
        first.execute("insert into lake_row values (?, ?, 800, ?)", (self.WHOLE, self.WHOLE, 2**62))
        first.execute("insert into lake_row values (?, ?, 1, ?)", (run.UNSPLIT, run.UNSPLIT, 2**62))
        first.executemany("insert into lake_partition values (?, 1, null, 'open')",
                          [(self.WHOLE,), (run.UNSPLIT,), *zip(also)])
        first.executemany("insert into book_partition_head values (?, ?, 'open')",
                          [(p, run.rendezvous(p)) for p in run.book_partitions()])
        first.executemany("insert into book_account values (?, 'P0')", [(a,) for a in run.DRIVER_ACCOUNTS])
        self.record = {self.WHOLE, run.UNSPLIT, *also, *run.book_partitions()}

    def psql(self, sql, database="meridian", quiet=False, pod=None):
        return "\n".join("|".join("" if value is None else str(value) for value in row)
                         for row in self.dbs[pod].execute(sql).fetchall())

    def call(self, tool, arguments, again=None):
        self.tools.append(tool)
        if tool == "dashboard__move_partition":
            name, target = arguments["partition"], arguments["target_group"]
            _, at = self.where("lake", name)
            if self.held and "/" in name and target != at:
                return {"outcome": "refused", "refusal": {"detail": f"{name} came of a split: a split dataset's "
                                                                    "range is not moved to another database"}}
            self.to("lake", name, target, target)
            return {"outcome": "made"}
        whole, first = self.WHOLE, self.dbs[None]
        first.execute("update lake_partition set closed_at = 800 where dataset = ?", (whole,))
        first.executemany("insert into lake_partition values (?, 1, null, 'open')", [(half,) for half in self.HALVES])
        first.execute("insert into lake_row values (?, ?, 801, ?)", (whole, self.HALVES[1], 2**62))
        self.record = self.record - {whole} | set(self.HALVES)
        return {"outcome": "made"}

    HEADS = {"lake": ("lake_partition", "dataset"), "book": ("book_partition_head", "partition")}

    def where(self, store, name):
        """The group and the database `name` is open in."""
        table, key = self.HEADS[store]
        return next((group, d or 0) for d, db in self.dbs.items() for group, in db.execute(
            f"select writer_group from {table} where {key} = ? and state = 'open'", (name,)))

    def to(self, store, name, group, d):
        """`name` open in database `d` under `group`, let go elsewhere."""
        table, key = self.HEADS[store]
        for of, db in self.dbs.items():
            db.execute(f"update {table} set state = 'let-go', writer_group = ? where {key} = ?", (group, name))
            if (of or 0) == d:
                db.execute(f"insert or ignore into {table} ({key}) values (?)", (name,))
                db.execute(f"update {table} set writer_group = ?, state = 'open' where {key} = ?", (group, name))

    def a_move(self, s, dash, store, kind, name, target, where, by_dialog=False):
        self.asked.append((name, target, where))
        if kind == "account":
            self.dbs[None].execute("update book_account set partition = ? where account_id = ?", (target, name))
            return s.check(True, f"{name} to {target}")
        stood = self.where(store, name)
        made = name in self.record and stood[0] != target and stood[1] == where[0] and (
            where[0] == where[1] or not (self.held and "/" in name))
        if made:
            self.to(store, name, target, where[1])
        return s.check(made, f"{name} to group {target}, {run.where_said(where)}: switched")

    def upgraded(self, *sets):
        for store, (table, key) in self.HEADS.items():
            for name, in self.dbs[None].execute(
                    f"select {key} from {table} where writer_group = 1 and state = 'open'").fetchall():
                if not (self.held and "/" in name):
                    self.to(store, name, 1, 1)
        self.dbs[1].execute("insert into book_entry values ('ACC-DRIVE-00')")
        return types.SimpleNamespace(returncode=0)

    def moves(self):
        """The class's own moves over this, every wait asked once."""

        def nothing(*_, **__):
            return None
        stood_in = {
            "psql": self.psql, "database_pod": lambda component, d: d or None, "a_move": self.a_move,
            "an_abort": lambda s, dash, store, name, target, cause: self.aborts.append((name, target, cause)),
            "lowering_refused": lambda s, what, asked: self.lowered.extend(sets for sets, _ in asked),
            "upgrade_kept": self.upgraded, "happens": lambda ready, *_, **__: bool(ready()),
            "run": lambda *_, **__: types.SimpleNamespace(returncode=0), "all_ready": lambda: True,
            "store_databases": lambda store: [(0, None), (1, 1)], "driver_pod": lambda instance: instance,
            "lake_records": lambda *_: [],
            "driver_acked": lambda: {kind: dict.fromkeys(range(20), 2**62) for kind in ("price", "order")},
            **dict.fromkeys(("kubectl", "upgrade_rolled_out", "writers_restarts", "window_held", "refused_between",
                             "none_restarted"), nothing)}
        # The keyed act (one_outcome.py) goes round the account's move to the
        # other database: sent before it, sent again after it.
        turns = []
        stood_in["a_move"] = lambda s, dash, store, kind, name, target, where, by_dialog=False: (
            turns.append((name, where)), self.a_move(s, dash, store, kind, name, target, where, by_dialog))[1]
        with mock.patch.multiple(run, **stood_in), \
                mock.patch.object(run.one_outcome, "keyed_sent", lambda s, h, account: turns.append(account)), \
                mock.patch.object(run.one_outcome, "keyed_again", lambda s, h, after: turns.append("again")):
            run.moves(self.said, types.SimpleNamespace(call=self.call, forwarded=lambda: True))
        at = turns.index("again") if "again" in turns else 0
        self.said.check(not at or turns[at - 2:at] == [turns[at - 2], (turns[at - 2], (0, 1))],
                        f"the keyed act goes round its account's move to the other database ({turns})")
        for db in self.dbs.values():
            db.close()
        return [what for ok, what in self.said.said if not ok]


class ALakeRangeIsNamedTheRecordsGroup(unittest.TestCase):
    """PR CI 51017592445, ha-2: the lake's row named drive-data:drive group
    1, by its members' count, while the ownership record placed it at group
    0; nothing read the two against each other."""

    RECORDED = {"drive-data:drive": 0, "drive-flood:drive": 0, "coinbase-1:trades": 1}

    def test_rows_that_name_the_records_groups_differ_nowhere(self):
        rows = [(0, "drive-data:drive", 0), (0, "drive-flood:drive", 0), (1, "coinbase-1:trades", 1)]
        self.assertEqual(run.lake_groups_differ(self.RECORDED, rows), [])

    def test_a_row_naming_another_group_than_the_records_is_said_by_name(self):
        rows = [(0, "drive-data:drive", 1), (0, "drive-flood:drive", 0)]
        self.assertEqual(run.lake_groups_differ(self.RECORDED, rows),
                         ["drive-data:drive in database 0: its row names writer group 1, the record's 0"])

    def test_a_splits_child_is_held_to_its_datasets_row(self):
        rows = [(1, "drive-data:drive/8000-ffff", 1), (0, "drive-data:drive/0000-7fff", 0)]
        self.assertEqual(run.lake_groups_differ(self.RECORDED, rows),
                         ["drive-data:drive/8000-ffff in database 1: its row names writer group 1, the record's 0"])

    def test_a_row_not_named_yet_and_a_range_the_record_holds_no_row_of_are_left_out(self):
        rows = [(0, "drive-data:drive", None), (0, "kraken-1:trades", 1)]
        self.assertEqual(run.lake_groups_differ(self.RECORDED, rows), [])

    def read(self, databases, table="t"):
        """The class's end over `databases`, each the lines its ranges'
        rows read as; the checks that failed."""
        said = Checks()

        def psql(sql, pod=None, **_):
            if "to_regclass" in sql:
                return table
            if "ownership_assignment" in sql:
                return "\n".join(f"{item}|{group}" for item, group in self.RECORDED.items())
            return "\n".join(databases[pod or 0])
        with mock.patch.object(run, "psql", side_effect=psql), \
                mock.patch.object(run, "store_databases", lambda _: [(d, d) for d in range(len(databases))]):
            run.lake_named_as_recorded(said)
        self.assertTrue(said.said, "nothing said")
        return [what for ok, what in said.said if not ok]

    OPEN = ["drive-data:drive|0|open", "drive-flood:drive|0|open", "coinbase-1:trades|1|open"]

    def test_a_missing_record_is_a_fault(self):
        failed = self.read([self.OPEN], table="f")
        self.assertEqual(len(failed), 1)
        self.assertIn("ownership_assignment", failed[0])

    def test_a_range_let_go_where_it_left_and_open_elsewhere_passes(self):
        self.assertEqual(self.read([[*self.OPEN[:2], "coinbase-1:trades|1|let-go"], self.OPEN[2:]]), [])

    def test_a_range_let_go_and_open_nowhere_is_said_by_name(self):
        failed = self.read([self.OPEN[:2], ["coinbase-1:trades|1|let-go"]])
        self.assertEqual(len(failed), 1)
        self.assertIn("coinbase-1:trades is let go in database 1 and open in none", failed[0])


def owner_body(partition, group, epoch):
    """A `PartitionOwner` as the lake writes it (prost: fields in number
    order, a default left out): component "lake", the partition, its group,
    no writer, its epoch."""
    name = partition.encode()
    return (b"\x0a\x04lake" + bytes([0x12, len(name)]) + name
            + (bytes([0x18, group]) if group else b"") + bytes([0x28, epoch]))


class TheLakesAssignmentIsRecordedAtItsWritersSweep(unittest.TestCase):
    """PR CI 51584223733, ha-2: group 0's writer served at 12:51:59.63 and
    recorded nothing as it started -- the record named both ranges group 0
    at the raise -- the count's sweep moved drive-data:drive and
    drive-flood:unkept to group 1 by 12:52:00.10, and the writer's next
    sweep, 15 s after its first, recorded both at 12:52:14.63. The class
    counted the control partition's `PartitionOwner`s once, at 12:52:13.63:
    "0 records". Three runs before it read 2.0 s, 2.1 s and 3.9 s after the
    record."""

    def recorded(self, bodies, at=14):
        """The class's check with the cluster stood in for: `bodies` are in
        the control partition from `at` seconds after its first read."""
        clock, asked = [0.0], []

        def psql(sql):
            asked.append(sql)
            held = bytes.fromhex(re.search(r"decode\('([0-9a-f]+)', 'hex'\) in body", sql).group(1))
            return str(sum(1 for body in bodies if held in body) if clock[0] >= at else 0)

        def sleep(seconds):
            clock[0] += seconds
        said = Checks()
        with mock.patch.object(run, "psql", psql), \
                mock.patch.object(run.time, "time", lambda: clock[0]), \
                mock.patch.object(run.time, "sleep", sleep):
            there = run.lake_owner_recorded(said, "drive-data:drive")
        self.assertEqual([ok for ok, _ in said.said], [there])
        self.assertTrue(all("kind = 'meridian.v1.PartitionOwner'" in sql for sql in asked))
        return there, said.said[0][1], clock[0]

    BOTH = [owner_body("drive-data:drive", 1, 17), owner_body("drive-flood:unkept", 1, 18)]

    def test_a_record_written_at_the_writers_next_sweep_is_waited_for(self):
        there, what, waited = self.recorded(self.BOTH, at=14)
        self.assertTrue(there, what)
        self.assertIn("1 record(s)", what)
        self.assertLessEqual(waited, 16)

    def test_the_wait_is_two_of_the_writers_sweeps_and_no_longer(self):
        self.assertEqual(run.ASSIGN_EVERY_S, 15)
        there, what, waited = self.recorded(self.BOTH, at=31)
        self.assertFalse(there)
        self.assertIn("(0 record(s); 30 s of 30)", what)
        self.assertLessEqual(waited, 32)

    def test_another_ranges_record_is_not_the_drivers_datasets(self):
        """The count alone passed on any range's record: the flood's unkept
        range's, a range's whose name only begins or ends with the
        driver's, or the driver's own back at group 0."""
        for body in (owner_body("drive-flood:unkept", 1, 18), owner_body("drive-data:drive/0000-7fff", 1, 17),
                     owner_body("x-drive-data:drive", 1, 17), owner_body("drive-data:drive", 0, 19),
                     owner_body("drive-data:drive", 2, 19)):
            self.assertFalse(self.recorded([body], at=0)[0], body)

    def test_the_record_asked_for_is_the_one_the_lake_writes(self):
        self.assertIn(run.owner_record("drive-data:drive", 1), owner_body("drive-data:drive", 1, 17))
        self.assertEqual(run.owner_record("P", 1), b"\x12\x01P\x18\x01")


class TheLakesGroupOneHoldsARangeUnderItsToken(unittest.TestCase):
    """PR 253, ha-2: the record names drive-data:drive group 0 at the raise
    to two groups, group 0's sweep moves it to group 1 under a minted token
    (15, above the seats: group 1's 13, group 0's 14 in PR CI 51017592445),
    and the class still asked that its row stand at group 1's own epoch.
    Each read is `lake_groups`': group 1's own, control, the dataset's
    epoch, the flood's, the rows since at the token, the group the row
    names, the record's epoch for it where its row names group 1."""

    def test_a_range_a_move_gave_group_one_stands_at_the_moves_token(self):
        self.assertTrue(run.lake_one_settled(("13", "14", "15", "14", "26", "1", "15")))

    def test_and_never_at_any_other_epoch(self):
        for drive in ("13", "14", "16"):
            self.assertFalse(run.lake_one_holds(("13", "14", drive, "14", "26", "1", "15")), drive)

    def test_a_range_nothing_moved_stands_at_group_ones_own(self):
        """Tolerant's, the same run: the record's row is the seed's, below
        the seat."""
        self.assertTrue(run.lake_one_settled(("43", "44", "43", "44", "9", "1", "40")))
        self.assertTrue(run.lake_one_settled(("43", "44", "43", "44", "9", "1", "")))
        self.assertFalse(run.lake_one_holds(("43", "44", "40", "44", "9", "1", "40")))

    def test_a_takeover_after_the_move_puts_it_at_group_ones_own_again(self):
        self.assertTrue(run.lake_one_settled(("17", "14", "17", "14", "3", "1", "15")))
        self.assertFalse(run.lake_one_holds(("17", "14", "15", "14", "3", "1", "15")))

    def test_a_row_that_names_another_group_or_none_is_not_group_ones(self):
        """Before the sweep's move: group 0's, at control's epoch; the record
        holds no row naming group 1."""
        self.assertFalse(run.lake_one_holds(("13", "14", "14", "14", "0", "0", "")))
        self.assertFalse(run.lake_one_holds(("13", "14", "13", "14", "5", "", "")))
        self.assertFalse(run.lake_one_holds(("", "14", "15", "14", "5", "1", "15")))

    def test_no_row_since_at_the_token_is_not_settled(self):
        self.assertFalse(run.lake_one_settled(("13", "14", "15", "14", "0", "1", "15")))

    def test_the_wait_for_the_sweep_is_one_pause_and_each_moves_two_bounds(self):
        self.assertEqual(run.sweep_moves_within(1), 60 + 2 * 30)
        self.assertEqual(run.sweep_moves_within(3), 60 + 3 * 2 * 30)
        self.assertEqual(run.sweep_moves_within(0), 120)

    def test_the_wait_ends_only_on_a_row_that_names_the_group_and_is_open(self):
        self.assertTrue(run.lake_names_open("1|open", 1))
        for said in ("0|open", "1|let-go", "|open", ""):
            self.assertFalse(run.lake_names_open(said, 1), said)

    def test_where_nothing_moves_the_wait_passes_at_its_first_read(self):
        said, slept = Checks(), []
        with mock.patch.object(run, "psql", side_effect=lambda sql, **_: "1" if "count(*)" in sql else "1|open"), \
                mock.patch.object(run.time, "sleep", side_effect=slept.append):
            self.assertTrue(run.lake_moved_by_the_count(said, "drive-data:drive"))
        self.assertEqual((slept, [ok for ok, _ in said.said]), ([], [True]))


class TheRebalanceClassMovesAHalfAndADatasetNeverSplit(unittest.TestCase):
    """A split writes its children's rows in the ownership record (rows PR
    1b), so the class halves the driver's dataset, group 1's by rendezvous,
    and moves the half the driver writes into within one database. A split
    dataset's range is not moved to another database (ruled 2026-12-23), so
    between databases it moves the driver's second dataset, never split, and
    asks for the half to be refused."""

    def test_the_drivers_datasets_are_group_1s(self):
        self.assertEqual([run.rendezvous(dataset) for dataset in (Moved.WHOLE, run.UNSPLIT)], [1, 1])

    def test_each_move_is_of_an_item_the_record_holds_from_where_it_is(self):
        for also in ((), ("drive-flood:unkept",)):
            with self.subTest(also=also):
                stores, half = Moved(also), Moved.HALVES[1]
                self.assertEqual(stores.moves(), [])
                self.assertEqual(stores.tools, ["dashboard__split_partition", "dashboard__move_partition"])
                self.assertEqual([asked for asked in stores.asked if asked[0].startswith("drive-data:")],
                                 [(half, 0, (0, 0)), (run.UNSPLIT, 0, (1, 0)), (run.UNSPLIT, 1, (0, 1))])
                self.assertEqual([(target, where) for name, target, where in stores.asked if name == "P0"],
                                 [(0, (0, 0)), (1, (0, 1))])
                self.assertEqual(stores.aborts, [(run.UNSPLIT, 0, "digest"), ("P0", 0, "lag")])
                self.assertEqual(stores.lowered, [("lake.writerGroups=1", "lake.databases=1")])

    def test_a_lake_that_moves_a_half_to_another_database_fails_the_class(self):
        said = Moved(held=False).moves()
        self.assertTrue(any("halves stay in database 0" in what for what in said), said)
        self.assertTrue(any("refused by name" in what for what in said), said)
        self.assertTrue(any("no move of it" in what for what in said), said)
