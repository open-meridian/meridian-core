"""The failover harness's own tests of one_outcome.py (M5 T8's cluster half):
one planted fault for each thing it asserts of a move's writes and of a key
sent again after one; no cluster. Run by self_test.py."""

import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import time
import types
import unittest
from collections import Counter
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402
import frozen_holder as frozen  # noqa: E402
import one_outcome as one  # noqa: E402

SENT = {("price", "p1"), ("price", "p2"), ("order", "7")}
ENDED = {("price", "p1"): [("recorded", "p1")], ("price", "p2"): [("refused", "-")],
         ("order", "7"): [("recorded", "ORD-7")]}


def held(**changed):
    """What the stores hold where every write is as answered, `changed` over it."""
    rows = {"price": Counter(p1=1), "order": Counter({"ORD-7": 1}), "entry": Counter({"drive-7": 1})}
    rows.update({table: Counter(kept) for table, kept in changed.items()})
    return rows


class EveryWriteOfAMoveEndsInOneOutcome(unittest.TestCase):
    def named(self, faults, *words):
        self.assertEqual(len(faults), 1, faults)
        for word in ("wanted", "read", *words):
            self.assertIn(word, faults[0])

    def test_rows_equal_to_what_was_acknowledged_hold(self):
        self.assertEqual(one.outcome_faults(SENT, ENDED, held()), [])

    def test_an_acknowledged_write_not_held_is_named(self):
        self.named(one.outcome_faults(SENT, ENDED, held(price={})), "price p1")
        self.named(one.outcome_faults(SENT, ENDED, held(entry={})), "order 7", "entry")
        self.named(one.outcome_faults(SENT, ENDED, held(order={})), "order 7", "order row")

    def test_a_write_held_twice_is_named(self):
        self.named(one.outcome_faults(SENT, ENDED, held(price={"p1": 2})), "price p1", "read 2")
        self.named(one.outcome_faults(SENT, ENDED, held(entry={"drive-7": 2})), "order 7", "read 2")

    def test_a_refused_write_that_is_held_is_named(self):
        self.named(one.outcome_faults(SENT, ENDED, held(price={"p1": 1, "p2": 1})), "price p2", "refused")

    def test_a_write_with_no_outcome_or_two_is_named(self):
        self.named(one.outcome_faults(SENT, {**ENDED, ("price", "p2"): [("unknown", "-")]}, held()), "unknown")
        self.named(one.outcome_faults(SENT, {**ENDED, ("price", "p2"): []}, held()), "read 0")
        self.named(one.outcome_faults(SENT, {**ENDED, ("price", "p1"): ENDED["price", "p1"] * 2}, held()), "read 2")

    def test_a_window_with_none_of_a_kind_proves_nothing(self):
        self.named(one.outcome_faults({("order", "7")}, ENDED, held()), "no price")

    def test_a_copy_left_is_not_counted_and_one_home_in_each_database_is_two(self):
        self.assertEqual(one.at_home(["p1|left\np2|home\n", "p1|home\np2|home\n|home"]), Counter(p1=1, p2=2, **{"": 1}))

    def test_a_write_is_of_the_window_it_was_sent_in(self):
        lines = [["SENT", "price", "p0", "99"], ["SENT", "price", "p1", "100"], ["SENT", "order", "7", "200"],
                 ["SENT", "order", "8", "201"], ["SENT", "torn"]]
        self.assertEqual(one.sent_between(lines, 100, 200), {("price", "p1"), ("order", "7")})

    def test_a_window_is_read_again_until_its_last_write_has_ended(self):
        ended = [["ENDED", kind, ident, *said[0]] for (kind, ident), said in ENDED.items()]
        reads = [ended[:-1], ended]
        lines = {"/tmp/sent": lambda: [["SENT", kind, ident, "5"] for kind, ident in SENT],
                 "/tmp/ended": lambda: reads.pop(0) if len(reads) > 1 else reads[0]}
        h = types.SimpleNamespace(driver_lines=lambda path: lines[path]())
        said = Checks()
        with mock.patch.object(one, "held_now", lambda _: held()), mock.patch.object(one.time, "sleep", lambda _: None):
            one.window(said, h, "a move", 0, 10)
            self.assertTrue(said.said[-1][0], said.said)
            self.assertIn("price: 2 sent, 1 recorded, 1 refused, 0 unknown", said.said[-1][1])
            lines["/tmp/sent"] = lambda: []
            one.window(said, h, "a move", 0, 10)
        self.assertFalse(said.said[-1][0])

    def test_every_window_of_a_move_is_held_to_it(self):
        asked = []
        with mock.patch.object(run.one_outcome, "window", lambda s, h, *rest: asked.append(rest)), \
                mock.patch.object(run, "driver_lines", lambda _: []), \
                mock.patch.object(run, "WINDOWS", []), \
                mock.patch.object(run.time, "sleep", lambda _: None):
            run.window_held(Checks(), "a move", 1_000, 2_000)
        self.assertEqual(asked, [("a move", 1_000, 1_000 + run.HOLD_SECONDS * 1000 + 1000)])


class AKeyIsFoundWhereItsAccountMoved(unittest.TestCase):
    AGAIN = ["KEYED", "7", "ACC-DRIVE-01", "ORD-7"]

    def test_the_first_answer_and_one_entry_at_the_destination_hold(self):
        self.assertEqual(one.again_faults("ORD-7", self.AGAIN, [0, 1], [0, 1]), [])

    def test_another_order_a_refusal_or_silence_is_named(self):
        self.assertIn("ORD-8", one.again_faults("ORD-7", self.AGAIN[:3] + ["ORD-8"], [0, 1], [0, 1])[0])
        self.assertIn("ABORTED", one.again_faults("ORD-7", self.AGAIN[:3] + ["-", "ABORTED:"], [0, 1], [0, 1])[0])
        self.assertIn("no answer", one.again_faults("ORD-7", None, [0, 1], [0, 1])[0])

    def test_a_second_entry_or_one_not_at_the_destination_is_named(self):
        for entries in ([0, 2], [1, 1], [1, 0], [0, 0]):
            self.assertIn(str(entries), one.again_faults("ORD-7", self.AGAIN, entries, [0, 1])[0])

    def test_the_drivers_line_is_the_last_of_its_number(self):
        lines = [["KEYED", "7", "A", "-", "UNAVAILABLE:"], self.AGAIN, ["KEYED", "8", "A", "ORD-8"]]
        self.assertEqual(one.keyed_line(lines, "7"), self.AGAIN)
        self.assertIsNone(one.keyed_line(lines, "9"))

    def test_the_key_is_of_the_last_order_acknowledged_in_the_account(self):
        lines = [["ENDED", "order", "6", "recorded", "ORD-6"], ["ENDED", "order", "7", "recorded", "ORD-7"],
                 ["ENDED", "order", "8", "recorded", "ORD-8"], ["ENDED", "order", "9", "unknown", "-"]]
        self.assertEqual(one.newest_in(lines, {"ORD-6", "ORD-7"}), ("7", "ORD-7"))
        self.assertIsNone(one.newest_in(lines, {"ORD-5"}))


class NotServed(Exception):
    """A call's failure as grpc raises it, by its status code."""

    def __init__(self, code):
        super().__init__(code)
        self.said = code

    def code(self):
        return types.SimpleNamespace(name=self.said)

    def details(self):
        return "held to its end"

    def trailing_metadata(self):
        return ()


def driver_with(stub):
    """driver.py's module and its book over `stub`, the SDK and grpc stood
    in for: what it keeps is `kept`, by file."""
    codes = types.SimpleNamespace(**{name: types.SimpleNamespace(name=name) for name in (
        "INVALID_ARGUMENT", "PERMISSION_DENIED", "FAILED_PRECONDITION", "NOT_FOUND", "ALREADY_EXISTS",
        "UNAUTHENTICATED", "ABORTED", "UNAVAILABLE")})
    grpc = types.SimpleNamespace(aio=types.SimpleNamespace(AioRpcError=NotServed), StatusCode=codes)
    roles = types.SimpleNamespace(**{name: types.SimpleNamespace(Role=object)
                                     for name in ("data", "ems", "oms", "reporting")})
    stands = {name: mock.MagicMock() for name in (
        "meridian", "meridian.client", "meridian.plugin", "meridian.plugin.v1", "meridian.v1")}
    spec = importlib.util.spec_from_file_location(
        "driver_stood_in", os.path.join(os.path.dirname(os.path.abspath(run.__file__)), "driver.py"))
    driver = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {**stands, "grpc": grpc, "meridian.roles": roles}), \
            mock.patch.dict(os.environ, {"DRIVER_ACCOUNTS": "A,B"}):
        spec.loader.exec_module(driver)
    kept = {}
    driver.kept = lambda path, line: kept.setdefault(path, []).append(line.split())
    driver.say, driver.Person = lambda _: None, mock.MagicMock(return_value=mock.MagicMock(unsafe=True))
    driver.ops.RecordOrderParams = lambda **params: params
    plugin = types.SimpleNamespace(_operations=lambda: stub, identity=types.SimpleNamespace(instance_id="drive-oms"))
    return driver.Book(plugin, 1, mock.MagicMock()), kept


class TheDriverSaysHowEachWriteEnded(unittest.TestCase):
    def told(self, *answers):
        """The driver's book over answers in turn, and the acts it sent."""
        acts, answers = [], list(answers)

        async def record(params):
            acts.append(params)
            said = answers.pop(0)
            if isinstance(said, str):
                raise NotServed(said)
            return types.SimpleNamespace(order=types.SimpleNamespace(order_id=said[0]))
        return *driver_with(types.SimpleNamespace(RecordOrder=record)), acts

    def test_an_order_is_sent_once_and_ends_as_it_was_answered(self):
        for answer, outcome in ((["ORD-1"], ("recorded", "ORD-1")), ("ABORTED", ("refused", "-")),
                                ("UNAVAILABLE", ("unknown", "-"))):
            book, kept, _ = self.told(answer)
            asyncio.run(book.append(1))
            sent = one.sent_between(kept["/tmp/sent"], 0, 2**62)
            self.assertEqual(one.ended(kept["/tmp/ended"]), {key: [outcome] for key in sent})
            self.assertEqual(len(sent), 1)
            self.assertNotIn("/tmp/keyed", kept)

    def test_the_keyed_act_is_the_same_order_under_the_same_key_sent_again(self):
        book, kept, acts = self.told(["ORD-1"], ["ORD-1"], "ABORTED")
        asyncio.run(book.append(1))
        number, first = one.newest_in(kept["/tmp/ended"], {"ORD-1"})
        account = acts[0]["account_id"]
        for _ in range(2):
            asyncio.run(book.again(number, account))
        same = [{name: act[name] for name in ("account_id", "venue_order_id", "idempotency_key")} for act in acts]
        self.assertEqual(same, [same[0]] * 3)
        self.assertEqual(same[0]["idempotency_key"], one.KEY.format(number))
        self.assertEqual(kept["/tmp/keyed"][0], ["KEYED", number, account, first])
        self.assertEqual(kept["/tmp/keyed"][1][3:5], ["-", "ABORTED:"])
        self.assertEqual(len(kept["/tmp/sent"]), 1)

    def test_an_order_not_known_is_sent_again_when_asked_until_it_is(self):
        book, kept, acts = self.told("UNAVAILABLE", "ABORTED", "UNAVAILABLE", ["ORD-1"])
        for _ in range(2):
            asyncio.run(book.append(1))
        driver = type(book).append.__globals__
        with tempfile.TemporaryDirectory() as beside:
            ask = driver["KEYED_ASK"] = os.path.join(beside, "ask")
            driver["stopped"] = lambda: not os.path.exists(ask)
            for _ in range(3):
                with open(ask, "w", encoding="utf-8") as held:
                    held.write("unsettled\n")
                asyncio.run(driver["keyed"](book))
        self.assertEqual([act["idempotency_key"] for act in acts].count(acts[0]["idempotency_key"]), 3)
        self.assertEqual(len(acts), 4)  # the refused one never again
        sent = one.sent_between(kept["/tmp/sent"], 0, 2**62)
        answers = one.ended(kept["/tmp/ended"])
        self.assertEqual(frozen.unsettled(sent, answers), [])
        self.assertEqual(sorted(each for (each,) in frozen.settled(answers).values()),
                         [("recorded", "ORD-1"), ("refused", "-")])


class AFrozenHoldersShareEnds(unittest.TestCase):
    WROTE = {"cid": 7, "ip": "10.0.0.7", "subscriptions_list_detail": [
        {"subject": "platform.book.command.record-order.*.g0", "qgroup": "book"}, {"subject": "_INBOX.a.*"}]}

    def test_the_bound_is_the_brokers_own_settings(self):
        config = os.path.join(os.path.dirname(os.path.abspath(run.__file__)),
                              "../../crates/broker-config-bin/src/lib.rs")
        with open(config, encoding="utf-8") as held:
            said = held.read()
        self.assertIn(f'ping_interval: \\"{frozen.PING_INTERVAL_S}s\\"\nping_max: {frozen.PING_MAX}\n', said)
        self.assertEqual(frozen.PING_BOUND_S, 8)

    def test_the_owners_connection_is_the_members_own(self):
        others = [{**self.WROTE, "cid": 8, "ip": "10.0.0.8"}, {"cid": 9, "ip": "10.0.0.7"}]
        self.assertEqual(frozen.owner_connections({"connections": [*others, self.WROTE]}, "10.0.0.7"),
                         [(7, ["platform.book.command.record-order.*.g0"])])

    def test_a_connection_kept_or_dropped_late_or_not_found_is_named(self):
        at = frozen.seconds("2026-12-26T10:00:00Z")

        def faults(stop):
            return frozen.drop_faults({"connections": [{"cid": 7, "stop": stop, "reason": "Stale Connection"}]}, at)[0]
        self.assertEqual(faults("2026-12-26T10:00:07.912345678Z"), [])
        self.assertIn("read 8.5 s (Stale Connection)", faults("2026-12-26T10:00:08.5Z")[0])
        self.assertIn("read it open", faults(None)[0])
        self.assertIn("read 0", frozen.drop_faults({}, at)[0][0])

    def test_the_drop_is_timed_by_the_brokers_clock_where_it_is_another(self):
        at = frozen.seconds("2026-12-26T10:00:00Z")
        for clock, stop, wanted in ((0.0, 7, True), (0.0, 9, False), (3600.0, 7, True), (3600.0, 9, False),
                                    (-3600.0, 7, True), (-3600.0, 9, False)):
            def stamp(when, clock=clock):
                return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(when + clock))
            answers = [{"now": stamp(at), "connections": [self.WROTE]},
                       {"now": stamp(at), "connections": [{"cid": 7, "stop": stamp(at + stop)}]}]
            checks = []
            h = types.SimpleNamespace(
                writer_pod=lambda _: "bor-0", driver_pod=lambda _: "drive-oms-0", node_of=lambda pod: pod,
                pod_ip=lambda _: "10.0.0.7", broker_servers=lambda: ["broker-0"],
                monitored=lambda server, paths, said=answers: {paths[0]: (200, json.dumps(said.pop(0)))})
            with mock.patch.object(frozen.time, "time", side_effect=[at - 0.5, at + 0.5]):
                asked = frozen.before(h, "bor")
            asked.frozen_at = at
            frozen.dropped_in_time(types.SimpleNamespace(check=lambda ok, said, to=checks: to.append(ok)), h, asked)
            self.assertEqual(checks, [True, wanted], (clock, stop))

    def held(self, ended, entries):
        """The class's checks on its orders, over what the driver kept."""
        checks, asks = [], []
        lines = {"/tmp/sent": ["SENT order 7 50", "SENT order 8 900"], "/tmp/ended": ended}
        h = types.SimpleNamespace(
            driver_lines=lambda path: [line.split() for line in lines[path]], driver_pod=lambda _: "drive-oms-0",
            kubectl=lambda *args: (asks.append(args[-1]), ended.append("ENDED order 7 recorded ORD-7")),
            happens=lambda ready, seconds, every: any(ready() for _ in range(3)))
        rows = {"price": Counter(), "order": Counter({"ORD-7": entries}), "entry": Counter({"drive-7": entries})}
        with mock.patch.object(one, "held_now", lambda h: rows):
            frozen.orders_settled(types.SimpleNamespace(check=lambda ok, said: checks.append((ok, said))), h, 0, 100)
        return checks, asks

    def test_an_order_not_known_is_asked_for_again_and_held_once(self):
        ((ok, said),), asks = self.held(["ENDED order 7 unknown -"], 1)
        self.assertTrue(ok, said)
        self.assertEqual(len(asks), 1)
        self.assertIn("1 sent, 0 recorded, 0 refused, 1 unknown", said)
        ((ok, said),), _ = self.held(["ENDED order 7 unknown -"], 2)
        self.assertFalse(ok)
        self.assertIn("read 2 of its entry", said)

    def test_node_freeze_holds_the_frozen_writer_to_it(self):
        turns = []
        asked = types.SimpleNamespace()
        with mock.patch.multiple(
                run, wait_for=mock.DEFAULT, members_settled=mock.DEFAULT, writer_pod=lambda _: "bor-0",
                node_of=lambda _: "agent-1", restarts=lambda _: 0, epoch_now=mock.DEFAULT, holder=lambda _: "bor-1",
                run=lambda *args: turns.append(args[1]), happens=lambda *_, **__: True, claim=mock.DEFAULT,
                takeovers_since=lambda *_: [("book", 1, 0)]), \
                mock.patch.object(run.time, "sleep"), \
                mock.patch.object(run.frozen_holder, "before", lambda h, c: turns.append("before") or asked), \
                mock.patch.object(run.frozen_holder, "after", lambda *_, **said: turns.append(("after", *said))):
            run.epoch_now.side_effect = [11, 15]
            run.node_freeze(mock.MagicMock())
        self.assertEqual(turns, ["before", "pause", "unpause", ("after", "took_over_at")])
        self.assertGreaterEqual(asked.woken_at, asked.frozen_at)


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
