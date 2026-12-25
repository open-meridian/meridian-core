"""The failover harness's own tests of the second database's class
(second_database.py): one planted fault for each thing it asserts of a kill,
each named with what was wanted and what was read; no cluster. Run with the
rest by self_test.py (`make e2e-harness-check`)."""

import os
import re
import tempfile
import types
import unittest
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402
import second_database as second  # noqa: E402

BEFORE, AFTER = "7123/00000003", "7123/00000004"
OLD, NEW = (1, 40), (1, 52)
PLACED = [("bor", "P0", 1, 1, "open"), ("bor", "P1", 0, 0, "open"),
          ("lake", "drive-data:drive", 1, 1, "open"), ("lake", second.FLOOD_ITEM, 0, 0, "open")]
TAKES = {1: [(NEW, second.TIMELINE_CAUSE)]}
ROWS = {1: (NEW, AFTER)}
RECORDED = [(OLD, "a", "a member's start"), (NEW, "a", second.TIMELINE_CAUSE)]


class TheSecondDatabaseIsHeldToEachOfTheTen(unittest.TestCase):
    def names(self, faults, *words):
        """One fault or more, wanted and read both said, naming `words`."""
        self.assertTrue(faults)
        said = "; ".join(faults)
        for word in ("wanted", "read", *words):
            self.assertIn(word, said)

    # 1
    def test_a_move_not_settled_is_named(self):
        self.assertEqual(second.moving_faults(PLACED), [])
        self.names(second.moving_faults(PLACED + [("bor", "P3", 1, 1, "moving")]), "P3")

    def test_a_database_with_no_work_of_the_drivers_fails(self):
        rows, seats = {1: (OLD, BEFORE)}, {1: OLD, 0: (1, 41)}
        self.assertEqual(second.work_faults("book", PLACED, {"P0": 9}, rows, seats), [])
        self.names(second.work_faults("book", PLACED, {}, rows, seats), "read 0")
        elsewhere = [("bor", "P0", 0, 0, "open")]
        self.names(second.work_faults("book", elsewhere, {"P0": 9}, rows, seats), "placed there")
        self.names(second.work_faults("book", PLACED, {"P0": 9}, {}, seats), "own row")
        self.names(second.work_faults("book", PLACED, {"P0": 9}, rows, {}), "seat")

    def test_an_item_written_away_from_its_owners_home_is_named_before_the_kill(self):
        # The pair: every item at home holds; group 1's P2 written in
        # database 0, as run 51484592394 had it, is named. Never written
        # there, it has nothing to move.
        away = PLACED + [("bor", "P2", 1, 0, "open")]
        heads = {0: {"P1": (9, 41, "open"), "P2": (76, 28, "open")}, 1: {"P0": (90, 40, "open")}}
        self.assertEqual(second.away_faults("book", PLACED, heads), [])
        self.names(second.away_faults("book", away, heads), "P2", "writer group 1", "home 1", "database 0")
        self.assertEqual(second.away_faults("book", away, {0: {"P2": (0, 28, "open")}, 1: {}}), [])
        self.assertEqual(second.away_faults("lake", away, heads), [])
        self.assertEqual(second.away_faults("book", [("bor", "control", 0, 1, "open")], {0: {}, 1: {"control": (5, 1, "open")}}), [])

    def test_a_splits_range_at_its_parents_close_is_not_yet_written(self):
        # PR 261's run 51790398317: drive-data:drive closed at 843, its half
        # 0000-7fff, group 1's, held in database 0 with no row of its own.
        half = "drive-data:drive/0000-7fff"
        away, begun = PLACED + [("lake", half, 1, 0, "open")], {0: {half: 843}, 1: {}}
        heads = {0: {half: (843, 18, "open")}, 1: {}}
        self.names(second.away_faults("lake", away, heads), half, "home 1", "database 0")
        self.assertEqual(second.away_faults("lake", away, heads, begun), [])
        self.assertIn(half, second.unwritten_away("lake", away, heads, begun)[0])
        heads[0][half] = (844, 18, "open")
        self.names(second.away_faults("lake", away, heads, begun), half, "home 1", "database 0")
        self.assertEqual(second.unwritten_away("lake", away, heads, begun), [])
        self.assertIn("drive-data:unsplit", second.written_sql("lake"))
        self.assertEqual(second.moved_in_read("843|" + half), {half: 843})

    # 2
    def test_a_restart_or_no_promotion_fails(self):
        self.assertEqual(second.promotion_faults("db-0", "db-1", BEFORE, AFTER), [])
        self.names(second.promotion_faults("db-0", "", BEFORE, ""), "none")
        self.names(second.promotion_faults("db-0", "db-0", BEFORE, AFTER), "another member")
        self.names(second.promotion_faults("db-0", "db-1", BEFORE, BEFORE), "another identity")
        self.names(second.promotion_faults("db-0", "db-1", BEFORE, "9/00000004"), "a later timeline")

    # 3
    def test_a_seat_not_taken_again_is_named(self):
        self.assertEqual(second.take_faults({1}, {1: OLD}, TAKES), [])
        self.names(second.take_faults({1}, {1: OLD}, {}), "writer group 1", "none")
        self.names(second.take_faults({1}, {1: OLD}, {1: [(OLD, second.TIMELINE_CAUSE)]}), "above epoch 40")

    # 4
    def test_a_take_that_did_not_reach_the_database_is_named(self):
        good = second.raise_faults({1}, TAKES, ROWS, AFTER, RECORDED, [(52, 4)])
        self.assertEqual(good, [])
        self.names(second.raise_faults({1}, TAKES, {1: (OLD, AFTER)}, AFTER, RECORDED), "own row", "epoch 40")
        self.names(second.raise_faults({1}, TAKES, {1: (NEW, BEFORE)}, AFTER, RECORDED), "made good on", BEFORE)
        self.names(second.raise_faults({1}, TAKES, ROWS, AFTER, RECORDED[:1]), "one takeover")
        self.names(second.raise_faults({1}, TAKES, ROWS, AFTER, RECORDED + RECORDED[1:]), "one takeover")
        self.names(second.raise_faults({1}, TAKES, ROWS, AFTER, [(NEW, "a", "a member's start")]), "a member's start")
        self.names(second.raise_faults({1}, TAKES, ROWS, AFTER, RECORDED, [(52, 1)]), "WriterTookOver")

    # 5
    def test_a_commit_under_the_old_token_is_named(self):
        cut, group_of = {"P0": (90, 40, "open")}, {"P0": 1}
        self.assertEqual(second.commit_faults(cut, {"P0": (91, 52, 4, [52])}, group_of, TAKES, {"book": (0, 0)}), [])
        self.names(second.commit_faults(cut, {"P0": (91, 40, 4, [40, 52])}, group_of, TAKES), "sequence 91", "epoch 40")
        self.names(second.commit_faults(None, {}, group_of, TAKES), "read none")
        self.names(second.commit_faults(cut, {}, group_of, TAKES), "past those heads")
        down = run.Downs(1, [("P0", 95, 40, 52)])
        self.names(second.commit_faults(cut, {"P0": (91, 52, 4, [52])}, group_of, TAKES, {"book": (0, down)}),
                   "only rising", "P0 sequence 95")
        self.names(second.commit_faults(cut, {"P0": (91, 52, 4, [52])}, group_of, TAKES, {"book": (2, 0)}), "once")

    def test_a_moves_copy_is_no_commit_and_a_commit_past_it_is(self):
        # What a change log holds past `cut`, as past_sql reads it.
        def past(rows, cut):
            read = {}
            for item, sequence, epoch in sorted(rows):
                if sequence > cut.get(item, (0,))[0]:
                    first, at, many, every = read.get(item, (sequence, epoch, 0, []))
                    read[item] = (first, at, many + 1, sorted({*every, epoch}))
            return read
        cut, group_of = {"P0": (90, 40, "open")}, {"P0": 1, "P2": 1}
        native = [("P0", 91, 52)]
        # Run 51484592394: P2 moved in after the promotion, closed at 76 in
        # its source; 1 to 76 are its copy, at the epoch they were committed
        # at there, and its own commits begin at 77.
        copied = [("P2", sequence, 28) for sequence in range(1, 77)] + [("P2", 77, 52)]
        judged = second.copies_past(cut, {"P2": 76})
        self.assertEqual(second.commit_faults(cut, past(native + copied, judged), group_of, TAKES), [])
        self.assertIn("('P2', 76::bigint)", second.past_sql(run.CHANGE_LOGS[0], {i: at for i, (at, _, _) in judged.items()}))
        # Its twin: the same entries with no move that brought them are
        # commits on the new timeline under an old token.
        self.names(second.commit_faults(cut, past(native + copied, second.copies_past(cut, {})), group_of, TAKES),
                   "P2", "sequence 1", "epoch 28")
        # And so is its first commit past the copy, under the old token.
        self.names(second.commit_faults(cut, past(native + copied[:76] + [("P2", 77, 28)], judged), group_of, TAKES),
                   "P2", "sequence 77", "epoch 28")
        # A head the standby held past the close is judged from the head.
        self.assertEqual(second.copies_past(cut, {"P0": 60}), cut)
        self.assertEqual(second.moved_in_read("76|P2\n9|drive-data:drive|x"), {"P2": 76, "drive-data:drive|x": 9})

    def test_only_a_control_entry_of_a_group_that_does_not_lead_is_set_aside(self):
        # Finding 6 of the review of PR 257: the lake's second database is
        # writer group 1's; group 0 logs a gap of its own dataset there
        # before group 1 has raised, under group 1's old epoch.
        def entry(sequence, kind, field, item):
            return f"{sequence}|meridian.v1.{kind}|{(run.varint(1 << 3) + run.varint(7) + run.text_field(field, item)).hex()}"
        groups = {"mine:a": 1, "theirs:b": 0}
        named = second.stamped_aside("\n".join([
            entry(91, "DatasetGap", 2, "theirs:b"), entry(92, "PartitionMoved", 2, "theirs:b"),
            # The leader's own, one of an item not in the record, and a kind
            # that names none: each judged.
            entry(93, "DatasetGap", 2, "mine:a"), entry(94, "DatasetGap", 2, "unknown:c"),
            entry(95, "SourceSwitched", 2, "theirs:b")]), groups, 1)
        self.assertEqual(sorted(named), [91, 92])
        self.assertIn("theirs:b", named[91])
        self.assertIn("writer group 0", named[91])
        # Through the check: the same log, the leader's own entry under the
        # old epoch is the fault still.
        log = next(log for log in run.CHANGE_LOGS if log[0] == "lake control")
        self.assertIn("not (sequence in (91, 92))", second.past_sql(log, {"control": 90}, named))
        self.assertNotIn(" in (", second.past_sql(log, {"control": 90}))
        cut = {"control": (90, 40, "open")}
        self.names(second.commit_faults(cut, {"control": (93, 40, 1, [40])}, {}, TAKES), "control", "sequence 93")

        def asked(sql, pod=None):
            if "encode(body" in sql:
                return entry(91, "DatasetGap", 2, "theirs:b")
            said.append(sql)
            return ""
        for given, set_aside in ((groups, True), (None, False)):
            said, h = [], types.SimpleNamespace(CHANGE_LOGS=[log], HEADS={}, psql=asked,
                                                change_log_read=lambda *_: (0, 0, 0, 0))
            second.changes_past(h, "lake", cut, "db-1", given)
            self.assertEqual("not (sequence in (91))" in said[0], set_aside)

    def test_a_close_past_the_cut_of_an_item_already_there_is_the_fault(self):
        # The review of PR 257, finding 2: P0 was moved into the killed
        # database before the kill and closed at 76 there; the promoted
        # standby holds 60, so it lost the end of the copy, and the item is
        # unserved until it is copied again (M2 4.2 step 5). A product that
        # opens it at 60 and commits 61 to 76 under the old token is the
        # fault check 5 is for, never a move's copy.
        def past(rows, cut):
            read = {}
            for item, sequence, epoch in sorted(rows):
                if sequence > cut.get(item, (0,))[0]:
                    first, at, many, every = read.get(item, (sequence, epoch, 0, []))
                    read[item] = (first, at, many + 1, sorted({*every, epoch}))
            return read
        cut, group_of, there = {"P0": (60, 40, "open")}, {"P0": 1}, {"P0": 1}
        rows = [("P0", sequence, 40) for sequence in range(61, 77)]
        judged = second.copies_past(cut, {"P0": 76}, there)
        self.assertEqual(judged, cut, "an item already there is judged from the cut")
        self.names(second.commit_faults(cut, past(rows, judged), group_of, TAKES), "P0", "sequence 61", "epoch 40")
        self.names(second.close_faults(cut, {"P0": 76}, there), "P0", "76", "60")
        # An item a move brought in since the kill is still excused, and one
        # already there whose close the standby holds is no fault.
        self.assertEqual(second.copies_past(cut, {"P2": 76}, there)["P2"], (76, 0, "open"))
        self.assertEqual(second.close_faults(cut, {"P2": 76, "P0": 60}, there), [])

    def test_the_cut_is_what_a_standby_held_twice_with_all_it_received(self):
        heads, cut = {"P0": (90, 40, "open")}, second.Cut()
        cut.read((True, True, "0/9"), heads)
        self.assertIsNone(cut.heads)
        cut.read((True, True, "0/9"), heads)
        self.assertEqual(cut.heads, heads)
        cut.read((False, False, "0/9"), {"P0": (99, 40, "open")})
        self.assertEqual(cut.heads, heads, "nothing out of recovery moves it")
        cut.read((True, False, "0/A"), heads)
        self.assertIsNone(cut.heads)

    # 6
    def test_a_writer_started_again_is_named_for_the_class(self):
        s = Checks()
        with mock.patch.object(run, "settled_restarts", lambda: ({"bor-1/bor": (1, "", 5.0)}, True)), \
                mock.patch.object(run, "started_again", lambda member, *_: f"{member} once"), \
                mock.patch.object(run, "keep_store_logs", lambda when: None):
            run.none_restarted(s, "the book's lost", ({}, 1.0), of="second database", under="its loss")
        (ok, what), = s.said
        self.assertFalse(ok)
        self.assertIn("second database: the book's lost: no container", what)
        self.assertIn("bor-1/bor once", what)

    # 7
    def test_the_database_not_killed_must_go_on(self):
        before, now, group_of = {"P1": (10, 41, "open")}, {"P1": (15, 41, "open")}, {"P1": 0}
        past = {"P1": (11, 41, 5, [41])}
        self.assertEqual(second.other_faults("P1", before, past, now, group_of, TAKES, {"book": (0, 0)}), [])
        self.names(second.other_faults("P1", before, {}, now, group_of, TAKES), "committed there")
        self.names(second.other_faults("P1", before, {"P1": (11, 41, 5, [41, 47])}, now, group_of, TAKES), "47")
        self.names(second.other_faults("P1", before, past, now, group_of, TAKES, {"book": (1, 0)}), "whole")
        # Its own seat taken again: its head at the take.
        again = {0: [((1, 53), second.TIMELINE_CAUSE)]}
        self.names(second.other_faults("P1", before, past, now, group_of, again), "epoch 53")
        self.assertEqual(second.pause_faults("P1", [1000, 2000, 3000], 500, 3500, 10), [])
        self.names(second.pause_faults("P1", [1000, 14000], 500, 14500, 10), "13.0 s")
        self.names(second.pause_faults("P1", [], 0, 20000, 10), "0 acknowledged")

    def test_an_idle_item_after_a_re_take_stands_at_the_take_or_as_before_the_kill(self):
        # PR 261: group 1's half, never written, in database 0; its seat
        # taken again for database 1's new timeline, epoch 52. The driver's
        # own item beside it is group 0's.
        half, group_of = "drive-data:drive/0000-7fff", {"P1": 0, "drive-data:drive/0000-7fff": 1}
        past, begun = {"P1": (11, 41, 5, [41])}, {half: 843}

        def judged(was, now, past=past, begun=begun):
            before, heads = {"P1": (10, 41, "open"), half: was}, {"P1": (15, 41, "open"), half: now}
            return (second.other_faults("P1", before, past, heads, group_of, TAKES, None, begun),
                    second.idle_as_before(before, past, heads, group_of, TAKES, begun))
        old = (843, 18, "open")
        self.assertEqual(judged(old, old), ([], [half]), "as before the kill: passed, and named")
        self.assertEqual(judged(old, (843, 52, "open")), ([], []), "at the take")
        self.assertEqual(judged(old, (843, 60, "open")), ([], []), "above it")
        for what, now, words in (("a third epoch", (843, 30, "open"), "epoch 30"),
                                 ("its sequence moved", (844, 18, "open"), "epoch 18"),
                                 ("let go", (843, 18, "closed"), "closed"),
                                 ("no head", None, "none")):
            heads = {"P1": (15, 41, "open"), **({half: now} if now else {})}
            before = {"P1": (10, 41, "open"), half: old}
            self.names(second.other_faults("P1", before, past, heads, group_of, TAKES, None, begun), half, "epoch 52", words)
            self.assertEqual(second.idle_as_before(before, past, heads, group_of, TAKES, begun), [], what)
        # A written item at its old epoch, with or without a commit since:
        # as before this arm.
        written = (850, 18, "open")
        faults, idle = judged(written, written)
        self.names(faults, half, "epoch 52", "epoch 18")
        self.assertEqual(idle, [])
        self.names(judged(old, old, begun={})[0], half, "epoch 52")
        self.names(judged(old, old, past={**past, half: (844, 18, 1, [18])})[0], half, "epoch 52")
        # The run says each by name, from the first database's own read.
        source = open(second.__file__, encoding="utf-8").read()
        lose = source[source.index("def lose("):source.index("def desk_in_the_first(")]
        self.assertIn("named(idle_as_before(first_heads, past, now, others, read['takes'], begun)", lose)
        self.assertIn("moved_in_read(h.psql(begun_sql(store), pod=first))", lose)

    # 7, the lake's pause: the class's one known gap, and what holds beside it.
    def test_only_the_lakes_pause_is_expected_only_with_its_row_and_strictly(self):
        paused, row = second.pause_faults(second.FLOOD_ITEM, [1000], 0, 40000, 15), "v32\ta row"
        self.assertTrue(paused)
        self.assertEqual(second.pause_as_registered("lake", paused, row, 15), [])
        self.assertIn("a known gap until A2, not asserted", second.gap_said("lake", paused, row))
        # The bound kept beside its row is no fault (PR 257, run 51527790962:
        # the surviving item and the killed database were different groups',
        # so the gap was not met). Said so, and never read as closed.
        self.assertEqual(second.pause_as_registered("lake", [], row, 15), [])
        kept = second.gap_said("lake", [], row)
        self.assertIn("the registered gap was not met here", kept)
        self.assertIn("not closed", kept)
        self.assertNotIn("delete the row", kept)
        # Nothing is said where no gap is registered, nor for the book.
        self.assertEqual(second.gap_said("lake", [], ""), "")
        self.assertEqual(second.gap_said("lake", paused, ""), "")
        self.assertEqual(second.gap_said("book", [], row), "")
        self.assertEqual(second.gap_said("book", paused, row), "")
        # Its row gone, the pause is asserted; the book's always is.
        self.assertEqual(second.pause_as_registered("lake", paused, "", 15), paused)
        self.assertEqual(second.pause_as_registered("lake", [], "", 15), [])
        self.assertEqual(second.pause_as_registered("book", paused, row, 15), paused)
        self.assertEqual(second.pause_as_registered("book", [], row, 15), [])

    def test_the_gaps_row_is_the_registers_and_another_row_is_not_it(self):
        place, words = second.PAUSE_GAP
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "interims.tsv")

            def read(line):
                with open(path, "w", encoding="utf-8") as held:
                    held.write(line + "\n")
                return second.pause_gap(path)
            self.assertTrue(read(f"v32\t{place}\tuntil {words}"))
            for other in (f"v32\tcrates/lake/src/service.rs\tuntil {words}", f"v32\t{place}\tanother gap",
                          f"# v32\t{place}\tuntil {words}", ""):
                self.assertEqual(read(other), "", other)
            self.assertEqual(second.pause_gap(os.path.join(folder, "none.tsv")), "")

    def test_acknowledgements_not_on_again_after_the_promotion_are_named(self):
        def judged(times, read_ms=60000):
            return second.resumed_faults("i", times, 20000, read_ms, 15)
        self.assertEqual(judged([1000, 30000, 40000, 50000]), [])
        self.names(judged([1000, 19999]), "none", "40 s")
        self.names(judged([36000, 45000, 55000]), "first 16.0 s")
        # One, and then no more: not gone on.
        self.names(judged([21000]), "since the promotion", "39.0 s")

    def test_a_write_refused_as_fenced_at_any_time_is_named(self):
        fenced = "retry_after=1 status=UNAVAILABLE detail=fenced: this writer's epoch is no longer the partition's"
        rows = second.refusals_read(f"REFUSED pulse p-1 900 10 {fenced}\nREFUSED pulse p-2 5000 10 {fenced}\n"
                                    "REFUSED pulse p-3 6000 10 retry_after=0 TimeoutError: ")
        self.names(second.fenced_faults("i", rows, 1000), "read 1", "p-2")
        self.assertEqual(second.fenced_faults("i", rows[2:], 1000), [])
        # To be sent again, by its status: the fence is what is named.
        self.assertEqual(second.final_faults("i", rows, 0, 9000), [])
        words = open(os.path.join(os.path.dirname(run.__file__), "../../crates/changes/src/lib.rs"), encoding="utf-8").read()
        self.assertIn(f'pub const FENCED: &str = "{second.FENCED}:', words)

    def test_a_write_refused_for_good_in_the_silence_is_named(self):
        def judged(words, at=5000, took=100):
            rows = second.refusals_read(f"REFUSED pulse p-1 {at} {took} {words}")
            self.assertEqual(len(rows), 1)
            return second.final_faults("i", rows, 1000, 9000)
        for again in ("retry_after=0 TimeoutError: ", "retry_after=0 status=DEADLINE_EXCEEDED detail=x",
                      "retry_after=1 status=UNAVAILABLE detail=x", "retry_after=5 status=RESOURCE_EXHAUSTED detail=x"):
            self.assertEqual(judged(again), [], again)
        for good in ("retry_after=0 status=ABORTED detail=the lake's store is unavailable: status=UNAVAILABLE",
                     "retry_after=0 status=RESOURCE_EXHAUSTED detail=no retry-after",
                     "retry_after=0 status=FAILED_PRECONDITION detail=x", "retry_after=0 status=INTERNAL detail=x",
                     "UNCOUNTED: answered counting none of its one row"):
            self.names(judged(good), "refused for good", "p-1")
        # Begun before the end of the silence and refused after it: in it.
        self.assertTrue(judged("retry_after=0 status=ABORTED detail=x", at=9500, took=1000))
        self.assertEqual(judged("retry_after=0 status=ABORTED detail=x", at=9500, took=100), [])
        self.assertEqual(judged("retry_after=0 status=ABORTED detail=x", at=900), [])

    def test_the_reads_that_timed_out_are_counted(self):
        said = ("READ 500 failed TIMEOUT\nREAD 1500 failed TIMEOUT\nREAD 1600 failed DEADLINE_EXCEEDED\n"
                "READ 1700 failed UNAVAILABLE\nPAGE 1800 ok k 1\nPAGE 1900 empty\nREAD 9000 failed TIMEOUT")
        self.assertEqual(second.timed_out(said, 1000, 2000), (2, 1))

    def test_an_item_never_written_away_from_home_is_said_and_not_a_fault(self):
        away, heads = PLACED + [("bor", "P2", 1, 0, "open")], {0: {"P2": (0, 28, "open")}, 1: {}}
        self.assertEqual(second.away_faults("book", away, heads), [])
        self.assertIn("P2", second.unwritten_away("book", away, heads)[0])
        self.assertEqual(second.unwritten_away("book", PLACED, heads), [])
        heads[0]["P2"] = (76, 28, "open")
        self.assertEqual(second.unwritten_away("book", away, heads), [])

    # 8
    def test_a_write_lost_or_held_twice_is_named(self):
        acked = {"order": {"o1", "o2"}}
        self.assertEqual(second.kept_faults(acked, {"order": [{"o1"}, {"o2", "x"}]}, run.counted_once), [])
        self.names(second.kept_faults(acked, {"order": [{"o1"}, set()]}, run.counted_once), "in no database", "o2")
        self.names(second.kept_faults(acked, {"order": [{"o1"}, {"o1", "o2"}]}, run.counted_once), "in more than one", "o1")
        self.assertEqual(second.stream_faults(10, 11), [])
        self.names(second.stream_faults(10, 10), "write-ahead stream")

    # 9
    def test_a_database_that_never_serves_again_fails(self):
        acked = {("price", "a"): 5, ("price", "b"): 20}
        self.assertEqual(second.served_faults(acked, {("price", "b"): "d"}, 10), [])
        self.names(second.served_faults(acked, {("price", "a"): "d"}, 10), "none of 1")

    # 10
    def test_a_member_not_back_as_a_standby_is_named(self):
        roles = {"db-0": "replica", "db-1": "primary", "db-2": "replica"}
        self.assertEqual(second.standby_faults("db-0", "db-1", roles, 3, True, True), [])
        self.names(second.standby_faults("db-0", "db-1", {"db-1": "primary"}, 3, True, True), "members ready")
        self.names(second.standby_faults("db-0", "db-1", {**roles, "db-0": "primary"}, 3, True, True), "the one primary")
        self.names(second.standby_faults("db-0", "db-1", roles, 3, True, False), "not streaming")


class TheClassAsksForItsArrangement(unittest.TestCase):
    """Never passed or skipped where the arrangement is not there."""

    def harness(self, **over):
        at = types.SimpleNamespace(
            isolate=mock.Mock(), crash=mock.Mock(), database_pod=lambda store, d: "db-0", pods=lambda component: [],
            write_ahead_position=lambda pod=None: 0, writers_restarts=lambda: ({}, 0.0), HA=run.HA,
            happens=lambda ready, seconds, every=2.0: bool(ready()), figure=lambda *a, **k: None,
            driver_acked=lambda: {}, driver_file=lambda instance, path: "", rollout=run.rollout, psql=lambda sql, **_: "",
            store_databases=lambda store: [(0, "db-0"), (1, "db-1")])
        for name, stand_in in over.items():
            setattr(at, name, stand_in)
        return at

    def test_no_second_database_fails(self):
        s = Checks()
        second.lost_each(s, self.harness(extra_databases=lambda: [("bor", 1, "", "")]))
        self.assertEqual([ok for ok, _ in s.said], [False])
        self.assertIn("lake", s.said[0][1])

    def test_no_driver_items_fails_and_kills_nothing(self):
        s, h = Checks(), self.harness()
        second.lose(s, h, "book", ("P1", list))
        self.assertEqual([ok for ok, _ in s.said], [False])
        self.assertIn("read 0", s.said[0][1])
        h.crash.assert_not_called()

    def test_no_promotion_fails_and_the_member_is_let_back(self):
        s, h = Checks(), self.harness()
        work = {"victim": "db-0", "placed": PLACED, "feed": 1, "seats": {1: OLD}, "identity": BEFORE, "rows": {},
                "unwritten_away": []}
        with mock.patch.object(second, "holds_work", lambda *_: (work, [])):
            second.lose(s, h, "book", ("P1", list))
        self.assertEqual([ok for ok, _ in s.said], [True, False])
        self.assertIn("a standby promoted", s.said[-1][1])
        self.assertEqual([call.args for call in h.isolate.call_args_list], [("db-0", "-I"), ("db-0", "-D")])

    def beside(self, acked, refused, now=60.0):
        """What `beside_the_gap` says of the lake's surviving item: the
        kill at 10 s, the promotion at 20 s, the silence over at 30 s."""
        s, asked = Checks(), []

        def file(instance, path):
            asked.append((instance, path))
            return refused
        with mock.patch.object(second.time, "time", lambda: now):
            second.beside_the_gap(s, self.harness(driver_file=file), "x", (second.FLOOD_ITEM, lambda: acked),
                                  5000, 10000, 20000, 30000)
        self.assertEqual(asked, [("drive-flood", "/tmp/refused")])
        return [ok for ok, _ in s.said]

    def test_each_line_beside_the_gap_fails_a_broken_product_by_itself(self):
        good = [22000, 32000, 42000, 52000]
        late = "REFUSED pulse p 15000 100 retry_after=0 TimeoutError: "
        self.assertEqual(self.beside(good, late), [True, True, True])
        self.assertEqual(self.beside([], late), [False, True, True])
        fenced = "REFUSED pulse p 50000 100 retry_after=1 status=UNAVAILABLE detail=fenced: x"
        self.assertEqual(self.beside(good, fenced), [True, False, True])
        final = "REFUSED pulse p 15000 100 retry_after=0 status=ABORTED detail=x"
        self.assertEqual(self.beside(good, final), [True, True, False])

    def test_the_gap_is_said_and_excuses_no_other_store(self):
        for store, row, ok, notes in (("lake", "a row", True, 1), ("lake", "", False, 0), ("book", "a row", False, 0)):
            s = Checks()
            with mock.patch.object(second, "pause_gap", lambda row=row: row):
                faults = second.pause_said(s, self.harness(), "x", store, ("i", lambda: [1000]), 0, 40000)
            self.assertEqual((not faults, len(s.notes)), (ok, notes), store)

    def test_the_class_excuses_the_pause_alone_and_asks_the_rest_of_the_lake(self):
        source = open(second.__file__, encoding="utf-8").read()
        lose = source[source.index("def lose("):source.index("def desk_in_the_first(")]
        self.assertIn("faults = other_faults(", lose)
        self.assertIn("faults += pause_said(s, h, what, store, item, began_ms, ended_ms)", lose)
        self.assertRegex(lose, r'\n    if store == "lake":\n        beside_the_gap\(')
        self.assertEqual(source.count("pause_as_registered("), 2, "asked by pause_said alone")
        said = source[source.index("def pause_said("):source.index("def beside_the_gap(")]
        self.assertIn("s.note(f\"{what} first database: {known}\")", said, "what the gap's row left unasserted is said")

    def test_the_gaps_marker_ends_with_its_unit_test_and_never_with_a_bound_kept_here(self):
        place, words = second.PAUSE_GAP
        root = os.path.join(os.path.dirname(second.__file__), "..", "..")
        with open(os.path.join(root, place), encoding="utf-8") as held:
            marker = next(line for line in held if "// INTERIM" in line and words in line)
        self.assertIn("the registered gap was not met here", marker)
        self.assertNotIn("pause of the lake green", marker)
        self.assertTrue(second.pause_gap(), "its row in the register, generated from the marker")

    def test_a_key_is_held_only_where_its_account_is_placed(self):
        # PR 257, run 51527790962: the desk's account moved from database 1
        # into database 0, which had let its old partition (P0) go; its
        # rows there keep P0's label. And what a source keeps of an account
        # it closed toward P3, another database's, is a copy from then on.
        import sqlite3
        heads = "create table book_partition_head (partition text, sequence integer, state text);"
        tables = (heads + "create table book_account (account_id text, partition text);"
                  "create table book_order (order_id text, account_id text, partition text);"
                  "create table book_placement (placement_id text, account_id text, partition text);")
        target, source = sqlite3.connect(":memory:"), sqlite3.connect(":memory:")
        target.executescript(
            tables + "insert into book_partition_head values ('P0', 7738, 'let-go'), ('P3', 12, 'open');"
            "insert into book_account values ('ACC-DRIVE-DESK', 'P3');"
            "insert into book_order values ('ORD-1', 'ACC-DRIVE-DESK', 'P0'), ('ORD-3', 'ACC-DRIVE-DESK', 'P3'),"
            " ('ORD-9', 'ACC-OTHER', 'P3');"
            "insert into book_placement values ('PLC-1', 'ACC-DRIVE-DESK', 'P0');")
        source.executescript(
            tables + "insert into book_partition_head values ('P0', 7800, 'open'), ('P3', 0, 'open');"
            "insert into book_account values ('ACC-DRIVE-DESK', 'P3'), ('ACC-DRIVE-GONE', 'P0');"
            "insert into book_order values ('ORD-1', 'ACC-DRIVE-DESK', 'P0'), ('ORD-2', 'ACC-DRIVE-DESK', 'P0'),"
            " ('ORD-5', 'ACC-DRIVE-GONE', 'P0'), ('ORD-6', 'ACC-DRIVE-NOROW', 'P0');")

        def home(db, kind):
            store, sql = run.KEPT_SQL[kind]
            self.assertEqual(store, "book")
            return run.home_keys("\n".join(row[0] for row in db.execute(sql).fetchall()))
        self.assertEqual(home(target, "order"), {"ORD-1", "ORD-3"})
        self.assertEqual(home(target, "placement"), {"PLC-1"})
        # ORD-2, lost in the target, is not held by the source that closed
        # its account; an account still placed there is; one with no row is not.
        self.assertEqual(home(source, "order"), {"ORD-5"})
        for kind in ("order", "placement"):
            self.assertNotIn("r.partition", run.KEPT_SQL[kind][1], "never by the row's own label")
            self.assertNotIn("\n", run.KEPT_SQL[kind][1])
            self.assertNotIn("--", run.KEPT_SQL[kind][1])

    def test_the_pulse_keeps_every_write_not_acknowledged(self):
        driver = open(os.path.join(os.path.dirname(run.__file__), "driver.py"), encoding="utf-8").read()
        pulse = driver[driver.index("    async def pulse():"):driver.index("    streak = [0]")]
        self.assertEqual(pulse.count('refused("pulse", key, began, '), 2)
        flood = driver[driver.index("async def drive_flood("):driver.index("async def drive_standing(")]
        self.assertNotIn("def refused(", flood, "the pulse's `refused` is the module's")

    def test_the_ha_run_asks_for_it_after_the_moves(self):
        source = open(run.__file__, encoding="utf-8").read()
        self.assertRegex(source, r'(?s)\n                rebalance\(s\)\n.*if PROFILE == "ha":\n +try:\n +second_database\.lost_each')

    def test_the_harness_has_all_it_asks_of_it(self):
        source = open(second.__file__, encoding="utf-8").read()
        asked = set(re.findall(r"\bh\.(\w+)", source))
        self.assertGreater(len(asked), 20)
        self.assertEqual([name for name in sorted(asked) if not hasattr(run, name)], [])

    def test_the_desks_account_is_moved_to_the_first_database_or_the_class_fails(self):
        # P2 is group 1's, in the first database away from its home: never
        # the desk's (run 51484592394 took it, the first by name then).
        placed = "bor|P0|1|1|open\nbor|P2|1|0|open\nbor|P3|0|0|open"

        def reads(sql, pod=None):
            return placed if "ownership_assignment" in sql else {"db-1": "P0"}.get(pod, "")
        for made, item in ((True, "P3"), (False, None)):
            s, moved = Checks(), mock.Mock(return_value=made)
            h = self.harness(psql=reads, a_move=moved, DESK_ACCOUNT="ACC-DRIVE-DESK",
                             store_databases=lambda store: [(0, "db-0"), (1, "db-1")])
            self.assertEqual(second.desk_in_the_first(s, h, "dash"), item)
            self.assertEqual(moved.call_args.args[2:], ("book", "account", "ACC-DRIVE-DESK", "P3", (1, 0)))
            self.assertEqual([ok for ok, _ in s.said], [] if made else [False])

    def test_the_cause_and_the_fields_are_the_stores(self):
        root = os.path.join(os.path.dirname(os.path.abspath(run.__file__)), "..", "..")
        looked = open(os.path.join(root, "crates/changes/src/timeline.rs"), encoding="utf-8").read()
        self.assertIn(f'DATABASE_TIMELINE: &str = "{second.TIMELINE_CAUSE}"', looked)
        schema = open(os.path.join(root, "proto/meridian/v1/resilience.proto"), encoding="utf-8").read()
        self.assertRegex(schema, rf"TAKEOVER_REASON_DATABASE_TIMELINE = {second.TIMELINE_REASON};")
        record = re.search(r"(?s)message WriterTookOver \{.*?\n\}", schema).group()
        self.assertRegex(record, r"epoch = 5;")
        self.assertRegex(record, r"reason = 6;")
