"""The failover harness's own tests of the second database's class
(second_database.py): one planted fault for each thing it asserts of a kill,
each named with what was wanted and what was read; no cluster. Run with the
rest by self_test.py (`make e2e-harness-check`)."""

import os
import re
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
            driver_acked=lambda: {}, rollout=run.rollout, psql=lambda sql, **_: "",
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
        work = {"victim": "db-0", "placed": PLACED, "feed": 1, "seats": {1: OLD}, "identity": BEFORE, "rows": {}}
        with mock.patch.object(second, "holds_work", lambda *_: (work, [])):
            second.lose(s, h, "book", ("P1", list))
        self.assertEqual([ok for ok, _ in s.said], [True, False])
        self.assertIn("a standby promoted", s.said[-1][1])
        self.assertEqual([call.args for call in h.isolate.call_args_list], [("db-0", "-I"), ("db-0", "-D")])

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
