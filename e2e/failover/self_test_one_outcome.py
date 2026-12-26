"""The failover harness's own tests of one_outcome.py (M5 T8's cluster half):
one planted fault for each thing it asserts of a move's writes and of a key
sent again after one; no cluster. Run by self_test.py."""

import asyncio
import importlib.util
import json
import os
import re
import sys
import tempfile
import time
import types
import unittest
from collections import Counter
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402
import broker_restart as restart  # noqa: E402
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

    def test_a_copy_left_that_is_not_the_row_at_home_is_named(self):
        """The source committed it past its close, answered "not the owner",
        and the destination recorded the re-send: one at home, two made."""
        for home, left, wanted in ((["E1:5"], ["E1:5"], True), (["E1:5"], [], True), (["E2:1"], ["E1:5"], False),
                                   ([], ["E1:5"], False)):
            for table, key, name in (("entry", "drive-7", "order 7"), ("price", "p1", "price p1")):
                kept = held(copies={})
                kept["copies"] = {table: {key: {"home": home, "left": left}}}
                faults = one.outcome_faults(SENT, ENDED, kept)
                if wanted:
                    self.assertEqual(faults, [])
                else:
                    self.named(faults, name, "E1:5")
        refused = {**held(), "copies": {"price": {"p2": {"home": [], "left": ["9:1"]}}}}
        self.named(one.outcome_faults(SENT, ENDED, refused), "price p2", "9:1")
        self.assertIn("read 1", one.promise_faults({("price", "p2"): "UNAVAILABLE:retry-after=1"}, refused)[0])

    def test_each_copys_own_identity_is_read_beside_its_key(self):
        asked = []

        def read_kept(store, d, sql):
            asked.append(sql)
            return {("lake", 0): "p1|9:1|left\n", ("lake", 1): "p1|9:1|home\np2|3:1|home\n"}.get(
                (store, d), "ORD-7|home\n" if "book_order" in sql else "drive-7|ENT-1:5|home\n" if d else "")
        now = one.held_now(types.SimpleNamespace(
            read_kept=read_kept, store_databases=lambda store: [(0, ""), (1, "")] if store == "lake" else [(1, "")],
            KEPT_SQL=run.KEPT_SQL, kept_book_sql=run.kept_book_sql, kept_price_sql=run.kept_price_sql))
        self.assertEqual((now["price"], now["entry"]), (Counter(p1=1, p2=1), Counter({"drive-7": 1})))
        self.assertEqual(now["copies"]["price"]["p1"], {"home": ["9:1"], "left": ["9:1"]})
        self.assertTrue(any("select r.row_key || '|' || r.sequence || ':' || r.version || '|' || case" in sql
                            for sql in asked), asked)
        self.assertTrue(any("select r.idempotency_key || '|' || r.entry_id || ':' || r.first_sequence || '|' || case"
                            in sql for sql in asked), asked)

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
        self.assertEqual(asked, [("a move", 1_000 - one.CALL_S * 1000, 1_000 + run.HOLD_SECONDS * 1000 + 1000)])
        self.assertEqual(one.CALL_S, driver_with(None)[0].append.__globals__["CALL_SECONDS"])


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

    def __init__(self, code, retry_after=0):
        super().__init__(code)
        self.said, self.retry_after = code, retry_after

    def code(self):
        return types.SimpleNamespace(name=self.said)

    def details(self):
        return "held to its end"

    def trailing_metadata(self):
        return (("meridian-refusal-bin", self.retry_after),) if self.retry_after else ()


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
    stands["meridian.v1"].sidecar_pb2.Refusal.FromString = lambda figure: types.SimpleNamespace(
        reason=0, retry_after_seconds=figure)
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
            if isinstance(said, (str, tuple)):
                raise NotServed(*([said] if isinstance(said, str) else said))
            return types.SimpleNamespace(order=types.SimpleNamespace(order_id=said[0]))
        return *driver_with(types.SimpleNamespace(RecordOrder=record)), acts

    def test_an_order_is_sent_once_and_ends_as_it_was_answered(self):
        for answer, outcome in ((["ORD-1"], ("recorded", "ORD-1")), ("ABORTED", ("refused", "-")),
                                ("UNAVAILABLE", ("unknown", "-")),
                                (("UNAVAILABLE", 1), ("unknown", "UNAVAILABLE:retry-after=1"))):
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


    def test_a_price_not_known_is_sent_again_as_it_was_and_a_refused_one_never(self):
        sent, answers = [], ["UNAVAILABLE", "ABORTED", 0, 1, "UNAVAILABLE", 1, 1]

        async def record(params):
            sent.append(params)
            said = answers.pop(0)
            if isinstance(said, str):
                raise NotServed(said)
            return types.SimpleNamespace(recorded=0, restated=0, unchanged=said)
        book, kept = driver_with(types.SimpleNamespace(RecordPrices=record))
        driver = type(book).append.__globals__
        driver["ops"].RecordPricesParams = lambda prices: types.SimpleNamespace(key=len(sent))
        prices = driver["Prices"](mock.MagicMock(
            _operations=lambda: types.SimpleNamespace(RecordPrices=record)))
        # Four sent: not known, refused, not counted, recorded.
        driver["stopped"] = lambda: len(sent) >= 4
        with mock.patch.object(driver["asyncio"], "sleep", mock.AsyncMock()):
            asyncio.run(driver["drive_data"](mock.MagicMock(), 1, prices))
        first = list(sent)
        self.assertEqual([p[0] + " " + p[1] for p in kept["/tmp/refused"]], ["REFUSED price"] * 3)
        with tempfile.TemporaryDirectory() as beside:
            ask = driver["KEYED_ASK"] = os.path.join(beside, "ask")
            driver["stopped"] = lambda: not os.path.exists(ask)
            for _ in range(2):
                with open(ask, "w", encoding="utf-8") as held:
                    held.write("unsettled\n")
                asyncio.run(driver["keyed"](prices))
        # The very act each was: twice for the first, once for the third.
        self.assertEqual([first.index(params) for params in sent[4:]], [0, 2, 0])
        keys = [p[2] for p in kept["/tmp/sent"]]
        self.assertEqual(len(keys), 4)
        ended = one.ended(kept["/tmp/ended"])
        self.assertEqual([[said for said, _ in ended[("price", key)]] for key in keys],
                         [["unknown", "recorded"], ["refused"], ["unknown", "recorded"], ["recorded"]])
        self.assertEqual(prices.unsettled, {})


class ABrokersServerLost(unittest.TestCase):
    """broker_restart.py, over a broker's answers stood in for."""
    BOOK, LAKE = "platform.book.command.record-order.*.g0", "platform.lake.command.record-prices.*.g1"

    def harness(self, answers, **over):
        """`answers`: each round's {server: {ip: subjects}}, the last kept."""
        at, rounds = [100.0], list(answers)

        def monitored(server, paths):
            now = rounds[0]
            if server == h.broker_servers()[-1] and len(rounds) > 1:
                rounds.pop(0)
            holds = now.get(server)
            said = {"now": "2026-12-26T10:00:00Z", "connections": [
                {"cid": n, "ip": ip, "subscriptions_list_detail": [{"subject": each} for each in subjects]}
                for n, (ip, subjects) in enumerate((holds or {}).items())]}
            return {paths[0]: (0, "refused") if holds is None else (200, json.dumps(said))}

        def happens(ready, seconds, every=2.0):
            until = at[0] + seconds
            while at[0] < until:
                if ready():
                    return True
                at[0] += every
            return False
        pods = {"items": [{"metadata": {"labels": {"meridian.dev/component": name}}, "status": {"podIP": ip}}
                          for name, ip in (("bor", "10.0.0.1"), ("bor", "10.0.0.2"), ("lake", "10.0.0.3"))]}
        h = types.SimpleNamespace(**{**dict(
            PROFILE="ha", DRIVEN=True, HA=run.HA, TOLERANT_BROKER=60, RELEASE="om",
            out=lambda *_, **__: json.dumps(pods),
            broker_servers=lambda: ["broker-0"], monitored=monitored, happens=happens, figure=mock.MagicMock(),
            driver_lines=lambda path: [line.split() for line in (
                ("SENT price p 100000", "SENT order 1 100000") if path == "/tmp/sent"
                else ("ENDED price p recorded p", "ENDED order 1 recorded ORD-1"))]), **over})
        return h, mock.patch.object(restart.time, "time", lambda: at[0])

    def again(self, *after, **over):
        whole = {"broker-0": {"10.0.0.1": [self.BOOK], "10.0.0.3": [self.LAKE]}}
        h, clock = self.harness([whole, *after], **over)
        s = Checks()
        with clock, mock.patch.object(restart, "ThreadPoolExecutor", InTurn):
            asked = restart.before(s, h)
            self.ended_at = restart.subscribed_again(s, h, asked, 100.0)
        return s, h

    def test_a_successor_holding_the_same_subjects_is_the_subscription_back(self):
        s, h = self.again({"broker-0": None}, {"broker-0": {"10.0.0.2": [self.BOOK], "10.0.0.3": [self.LAKE]}})
        self.assertEqual([ok for ok, _ in s.said], [True, True], s.said)
        self.assertEqual({call.kwargs["component"] for call in h.figure.call_args_list}, {"bor", "lake"})

    def test_a_component_not_subscribed_or_late_is_named(self):
        gone = {"broker-0": {"10.0.0.2": [self.BOOK]}}
        s, _ = self.again(gone)
        self.assertFalse(s.said[-1][0])
        self.assertIn(f"lake: wanted {self.LAKE}, read it held by none", s.said[-1][1])
        back = {"broker-0": {"10.0.0.2": [self.BOOK], "10.0.0.3": [self.LAKE]}}
        for rounds, wanted in ((28, True), (34, False)):
            s, _ = self.again(*[gone] * rounds, back)
            self.assertEqual(s.said[-1][0], wanted, s.said)
        self.assertIn("lake: wanted it inside 15 s", s.said[-1][1])
        s, _ = self.again(*[gone] * 34, back, PROFILE="tolerant")
        self.assertTrue(s.said[-1][0], s.said)

    def test_a_broker_that_names_no_owner_before_the_cut_is_named(self):
        h, clock = self.harness([{"broker-0": {}}])
        s = Checks()
        with clock:
            restart.before(s, h)
        self.assertFalse(s.said[0][0])

    def test_the_book_and_the_lake_are_wanted_by_name_before_the_cut(self):
        for holds, wanted in (([self.BOOK], False), ([self.BOOK, self.LAKE.replace(".g1", ".r1")], False),
                              ([self.BOOK, self.LAKE], True)):
            h, clock = self.harness([{"broker-0": dict(zip(("10.0.0.1", "10.0.0.3"), ([each] for each in holds)))}])
            s = Checks()
            with clock:
                restart.before(s, h)
            self.assertEqual(s.said[0][0], wanted, s.said)

    def test_each_form_of_a_request_subject_is_wanted_back_and_nothing_else(self):
        read, any_member = "platform.lake.query.list-bars.*.r1", "platform.book.command.accept-execution.*.any"
        made_anew = ["_INBOX.x.*", "platform.book.event.order-changed", "platform.standing.internal.standing.bor-0"]
        lost = {"broker-0": {"10.0.0.1": [self.BOOK, any_member, *made_anew], "10.0.0.3": [self.LAKE, read]}}
        for gone, name in ((read, "lake"), (any_member, "bor")):
            after = {"broker-0": {ip: [each for each in subjects if each != gone and each not in made_anew]
                                  for ip, subjects in lost["broker-0"].items()}}
            h, clock = self.harness([lost, after])
            s = Checks()
            with clock, mock.patch.object(restart, "ThreadPoolExecutor", InTurn):
                restart.subscribed_again(s, h, restart.before(s, h), 100.0)
            self.assertEqual([ok for ok, _ in s.said], [True, False], s.said)
            self.assertIn(f"{name}: wanted {gone}, read it held by none", s.said[-1][1])

    def test_every_request_the_contract_has_is_of_a_form_held(self):
        table = os.path.join(os.path.dirname(os.path.abspath(run.__file__)), "../../crates/bus/src/bus_tables.rs")
        with open(table, encoding="utf-8") as held_open:
            forms = set(re.findall(r'^ +owner_form: "([^"]+)"', held_open.read(), re.M))
        self.assertEqual(forms, {"g<n>", "r<n>", "any"})
        for form in forms:
            self.assertTrue(frozen.REQUEST.search("platform.a.query.b.*." + form.replace("<n>", "12")))

    def test_each_kind_not_known_is_asked_of_the_instance_that_sent_it(self):
        for rows, wanted in ((1, True), (2, False), (0, False)):
            asks, s = [], Checks()
            lines = {"/tmp/sent": ["SENT price p 100500", "SENT order 1 100600", "SENT price q 100700"],
                     "/tmp/ended": ["ENDED price p unknown -", "ENDED order 1 unknown -", "ENDED price q refused -"]}
            settles = {"drive-data": "ENDED price p recorded p", "drive-oms": "ENDED order 1 recorded ORD-1"}

            def kubectl(_, pod, *__, to=asks, ended=lines["/tmp/ended"], said=settles):
                to.append(pod)
                ended.append(said[pod])
            h, clock = self.harness([{}], driver_pod=lambda name: name, kubectl=kubectl,
                                    driver_lines=lambda path, held=lines: [line.split() for line in held[path]])
            stores = {"price": Counter(p=rows), "order": Counter({"ORD-1": 1}), "entry": Counter({"drive-1": 1})}
            with clock, mock.patch.object(one, "held_now", lambda h, held=stores: held), \
                    mock.patch.object(frozen.time, "sleep"):
                restart.writes_ended(s, h, types.SimpleNamespace(began_ms=100000), 101.0)
            self.assertEqual(asks, ["drive-oms", "drive-data"])
            self.assertEqual([ok for ok, _ in s.said], [wanted], s.said)
            self.assertIn("price: 2 sent, 0 recorded, 1 refused, 1 unknown; order: 1 sent, 0 recorded, 0 refused, "
                          "1 unknown before any was sent again", s.said[0][1])

    def test_the_class_holds_the_writes_from_before_the_cut_to_its_answer(self):
        turns, untils = [], []
        asked = types.SimpleNamespace(began_ms=5)
        with mock.patch.multiple(
                run, PROFILE="tolerant", wait_for=mock.DEFAULT, epoch_now=lambda _: 1, claim=mock.DEFAULT,
                pod_ip=lambda _: "10.0.0.9", pods=lambda _: [{"metadata": {"name": "broker-0"}}],
                crash=lambda *_: turns.append("crash"), happens=lambda *_, **__: True), \
                mock.patch.object(run.time, "sleep"), \
                mock.patch.multiple(
                    run.broker_restart, before=lambda *_: turns.append("before") or asked,
                    subscribed_again=lambda *said: turns.append("subscribed") or said[-1] + 12.0,
                    writes_ended=lambda *said: turns.append("writes") or untils.append(said[-1])):
            began = run.time.time()
            run.broker_lost(mock.MagicMock())
        self.assertEqual(turns, ["before", "crash", "subscribed", "writes"])
        # To the subscriptions back, which came after the book's answer.
        self.assertGreaterEqual(untils[0], began + 12.0)

    def test_the_time_said_is_the_last_components_back(self):
        whole = {"broker-0": {"10.0.0.1": [self.BOOK], "10.0.0.3": [self.LAKE]}}
        for after, wanted in (([{"broker-0": {"10.0.0.1": [self.BOOK]}}] * 4 + [whole], 102.0),
                              ([{"broker-0": {}}], 145.0)):
            self.again(*after)
            self.assertEqual(self.ended_at, wanted)


class InTurn:
    """An executor that runs each where it is asked."""

    def __init__(self, _):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    map = staticmethod(map)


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

        def faults(stop, reason="Stale Connection"):
            return frozen.drop_faults({"connections": [{"cid": 7, "stop": stop, "reason": reason}]}, at)[0]
        self.assertIn("read -1.0 s", faults("2026-12-26T09:59:59Z")[0])
        self.assertIn("read Client Closed", faults("2026-12-26T10:00:07Z", "Client Closed")[0])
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
                       {"now": stamp(at), "connections": [
                           {"cid": 7, "reason": "Stale Connection", "stop": stamp(at + stop)}]}]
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
        with mock.patch.object(one, "held_now", lambda h: rows), mock.patch.object(frozen.time, "sleep"):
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

    def test_the_window_is_from_a_call_before_the_pause_to_the_drop_or_the_answer(self):
        """Order 1 was in flight at the pause; order 2 came after the
        successor's answer, the frozen member still taking its share."""
        at = frozen.seconds("2026-12-26T10:00:00Z")
        lines = [["SENT", "order", "1", str(int(at * 1000) - 100)], ["SENT", "order", "2", str(int(at * 1000) + 5_000)],
                 ["SENT", "order", "3", str(int(at * 1000) + 7_500)],
                 ["SENT", "order", "0", str(int(at * 1000) - 11_000)]]
        dropped = {"connections": [{"cid": 7, "stop": "2026-12-26T10:00:07Z", "reason": "Stale Connection"}]}
        for with_it, took_over, judged in ((False, 3, "12"), (True, 3, "123"), (False, 9, "123")):
            windows = []
            asked = types.SimpleNamespace(held=[("broker-0", with_it, 0.0, 7, ["g0"])], began_at=at, frozen_at=at + 0.2,
                                          woken_at=at + 14)
            h = types.SimpleNamespace(out=lambda *_, **__: "{}",
                                      monitored=lambda _, paths: {paths[0]: (200, json.dumps(dropped))})
            with mock.patch.object(frozen, "orders_settled", lambda s, h, *window, to=windows: to.append(window)):
                frozen.after(mock.MagicMock(), h, asked, "bor-0", at + took_over)
            self.assertEqual({ident for _, ident in one.sent_between(lines, *windows[0])}, set(judged))

    def test_a_refusal_with_a_figure_that_did_record_is_named_before_it_is_sent_again(self):
        for figure, entries, wanted in (("UNAVAILABLE:retry-after=1", 1, False), ("UNAVAILABLE:retry-after=1", 0, True),
                                        ("-", 1, True)):
            ended, reads = [f"ENDED order 7 unknown {figure}"], []

            def now(_, first=entries, reads=reads, ended=ended):
                reads.append(len(ended))
                kept = first if len(ended) == 1 else 1
                return {"price": Counter(), "order": Counter({"ORD-7": kept}), "entry": Counter({"drive-7": kept})}
            h = types.SimpleNamespace(
                driver_lines=lambda path, ended=ended: [line.split() for line in (
                    ["SENT order 7 50"] if path == "/tmp/sent" else ended)], driver_pod=lambda _: "drive-oms-0",
                kubectl=lambda *_, ended=ended: ended.append("ENDED order 7 recorded ORD-7"),
                happens=lambda ready, seconds, every: any(ready() for _ in range(3)))
            s = Checks()
            with mock.patch.object(one, "held_now", now), mock.patch.object(frozen.time, "sleep"):
                frozen.orders_settled(s, h, 0, 100)
            self.assertEqual([ok for ok, _ in s.said], [wanted], s.said)
            self.assertEqual(reads[0] == 1, figure != "-")
            if not wanted:
                self.assertIn(f"order 7: refused {figure}, so wanted 0, read 1 of its entry", s.said[0][1])

    def test_a_freeze_no_order_met_shows_nothing(self):
        for ending, wanted in (("unknown -", True), ("recorded ORD-7", False),
                               ("unknown UNAVAILABLE:retry-after=1", False)):
            ended = [f"ENDED order 7 {ending}"]
            h = types.SimpleNamespace(
                out=lambda *_, **__: "{}", driver_pod=lambda _: "drive-oms-0",
                driver_lines=lambda path, ended=ended: [line.split() for line in (
                    ["SENT order 7 100500"] if path == "/tmp/sent" else ended)],
                kubectl=lambda *_, ended=ended: ended.append("ENDED order 7 recorded ORD-7"),
                happens=lambda ready, seconds, every: any(ready() for _ in range(3)))
            s, asked = Checks(), types.SimpleNamespace(held=[], began_at=100.0, frozen_at=100.0, woken_at=114.0)
            rows = {"price": Counter(), "order": Counter({"ORD-7": 1}), "entry": Counter({"drive-7": 1})}
            with mock.patch.object(one, "held_now", lambda h, held=rows: held), \
                    mock.patch.object(frozen.time, "sleep"), \
                    mock.patch.object(one, "promise_faults", lambda *_: []):
                frozen.after(s, h, asked, "bor-0", 103.0)
            self.assertEqual([ok for ok, _ in s.said[-2:]], [True, wanted], s.said)

    def test_the_lakes_overload_promises_nothing_of_a_price(self):
        """write_ahead.rs, `unaccounted`: its row may be recorded yet."""
        answers = {("price", "p"): [("unknown", "RESOURCE_EXHAUSTED:retry-after=1")],
                   ("price", "q"): [("unknown", "UNAVAILABLE:retry-after=1")],
                   ("order", "7"): [("unknown", "RESOURCE_EXHAUSTED:retry-after=1")]}
        self.assertEqual(set(one.promised(set(answers), answers)), {("price", "q"), ("order", "7")})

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
        self.assertGreaterEqual(asked.frozen_at, asked.began_at)


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
