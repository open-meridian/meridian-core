"""The failover harness's own tests, no cluster: `make e2e-harness-check`.

What PR CI 44604574060 (failover, ha) met, held here where it can be made
to happen at will: the rebalance class waited for every Deployment
Available after an upgrade and port-forwarded to the dashboard, onto the
last of its old pods, which the rollout then ended under the Move dialog's
post ("Remote end closed connection without response").

- After an upgrade the run waits for every workload rolled out
  (`rolled_out`), which a Deployment one copy into its rollout is not,
  though it is Available (`all_ready`).
- The admin's client (`Dashboard`) makes its forward anew when it ends
  under a request: a GET is sent again; the Move dialog's post only once
  the store shows no move begun, from a page and token asked again.

What merge-queue run 44726786526 (failover, ha) met: a book entry is stamped
`committed_at_ns` as its command is received, and an order received 0.2 s
before a move's check began was committed 4.3 s later, after the check's
first read -- 7869 entries before the move and 7870 after it, none changed.

- What was committed before a move is cut by where its log stood
  (`committed_cut`), never by a time: a write received before the move and
  committed after the first read is not of it, and an entry changed or lost
  under the move still is.
"""

import hashlib
import json
import os
import socket
import sqlite3
import threading
import time
import types
import unittest
from unittest import mock

from stand_ins import Checks, Driven, held  # noqa: E402  (first: it puts the harness on the path)
import rollout  # noqa: E402
import run  # noqa: E402

DASHBOARD = f"{run.FULL}-dashboard"


class Kubectl:
    """kubectl as the harness calls it, answering from the Deployments
    given: `get ... -o name|json` and `wait --for=condition=Available`,
    which holds while a Deployment's Available condition is True."""

    def __init__(self, deployments):
        self.deployments = deployments

    def __call__(self, *args, input=None, check=True, quiet=False):
        import json
        import subprocess
        said, code = "", 0
        if args[:2] == ("get", "deployments") and "name" in args:
            said = "\n".join(f"deployment.apps/{d['metadata']['name']}" for d in self.deployments)
        elif args[:2] == ("get", "deployments"):
            said = json.dumps({"items": self.deployments})
        elif args[:2] == ("get", "statefulsets"):
            said = json.dumps({"items": []})
        elif args[0] == "wait" and "--for=condition=Available" in args:
            code = 0 if all(any(c["type"] == "Available" and c["status"] == "True"
                                for c in d["status"].get("conditions", [])) for d in self.deployments) else 1
        else:
            raise AssertionError(f"kubectl {' '.join(args)} was not expected")
        return subprocess.CompletedProcess(args, code, said.encode(), b"")


class Server:
    """A dashboard on a local port: each request answered by `answer(method,
    path)`, which gives (status, location, body), or None to close the
    connection with no response, as a forward to a pod that ended does."""

    def __init__(self, answer):
        self.answer, self.asked = answer, []
        self.listening = socket.socket()
        self.listening.bind(("127.0.0.1", 0))
        self.listening.listen(8)
        self.port = self.listening.getsockname()[1]
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                connection, _ = self.listening.accept()
            except OSError:
                return
            with connection:
                raw = b""
                while b"\r\n\r\n" not in raw:
                    chunk = connection.recv(65536)
                    if not chunk:
                        break
                    raw += chunk
                head, _, body = raw.partition(b"\r\n\r\n")
                lines = head.decode().split("\r\n")
                method, path = lines[0].split(" ")[:2]
                length = next((int(line.split(":", 1)[1]) for line in lines[1:]
                               if line.lower().startswith("content-length:")), 0)
                while len(body) < length:
                    body += connection.recv(65536)
                self.asked.append((method, path))
                said = self.answer(method, path)
                if said is None:
                    continue
                status, location, text = said
                response = f"HTTP/1.1 {status} X\r\nContent-Length: {len(text.encode())}\r\nConnection: close\r\n"
                if location:
                    response += f"Location: {location}\r\n"
                connection.sendall((response + "\r\n" + text).encode())

    def close(self):
        self.listening.close()


def dashboard_at(server):
    """Her client over a forward the test stands in for: `forwarded` counts
    the forwards made anew, each answering."""
    dash = object.__new__(run.Dashboard)
    dash.port, dash.base = server.port, f"http://127.0.0.1:{server.port}"
    dash.cookies, dash.access, dash.forward = {}, None, None
    dash.forwards_made = 0

    def forwarded():
        dash.forwards_made += 1
        return True
    dash.forwarded = forwarded
    return dash


def first_closed(then):
    """An answer that closes the first connection with no response, then
    answers each as `then` does."""
    seen = []

    def answer(method, path):
        seen.append(path)
        return None if len(seen) == 1 else then(method, path)
    return answer


PAGE = ('<form method="post" action="/admin/resilience/move-partition"><input type="hidden" '
        'name="form_token" value="token-{}">')


def resilience(closed_posts):
    """The Resilience page with its Move dialog, a token each time it is
    shown; its first `closed_posts` posts closed with no response, as a
    forward to a pod that ended does, the next answered as the store does."""
    shown, posted = [], []

    def answer(method, path):
        if method == "GET":
            shown.append(path)
            return 200, None, PAGE.format(len(shown))
        posted.append(path)
        if len(posted) <= closed_posts:
            return None
        return 303, "/admin/resilience#partitions", ""
    return answer


class RolledOut(unittest.TestCase):
    def setUp(self):
        self.kubectl = run.kubectl

    def tearDown(self):
        run.kubectl = self.kubectl

    def test_a_deployment_one_copy_into_its_rollout_is_available_and_not_rolled_out(self):
        run.kubectl = Kubectl([rollout.deployment(DASHBOARD, 2, 1, 1)])
        self.assertTrue(run.all_ready(), "condition=Available holds mid-rollout: why it is not enough")
        self.assertFalse(run.rolled_out(), "one of two copies on the new template is not rolled out")
        self.assertEqual(run.rollout_left(), [f"{DASHBOARD}: 1 of 2 on the new template"])

    def test_every_copy_on_the_new_template_and_ready_is_rolled_out(self):
        run.kubectl = Kubectl([rollout.deployment(DASHBOARD, 2, 2, 2)])
        self.assertTrue(run.rolled_out())

    def test_the_sharded_instances_standby_is_never_waited_for(self):
        sharded = rollout.deployment(f"{run.FULL}-plugin-{run.SHARDED}", 3, 3, 2)
        run.kubectl = Kubectl([sharded, rollout.deployment(DASHBOARD, 2, 2, 2)])
        self.assertTrue(run.rolled_out(), "its standby pod is never ready, by design")


class ForwardEnds(unittest.TestCase):
    def test_a_get_whose_forward_ends_is_forwarded_anew_and_answered(self):
        server = Server(first_closed(lambda method, path: (200, None, "answered")))
        try:
            dash = dashboard_at(server)
            status, said, _ = dash.send("GET", "/admin/resilience")
            self.assertEqual((status, said), (200, "answered"))
            self.assertEqual(dash.forwards_made, 1)
            self.assertEqual(server.asked, [("GET", "/admin/resilience")] * 2)
        finally:
            server.close()

    def test_a_post_whose_forward_ends_is_not_sent_again_unasked(self):
        server = Server(first_closed(lambda method, path: (200, None, "{}")))
        try:
            dash = dashboard_at(server)
            with self.assertRaises(SystemExit):
                dash.send("POST", "/mcp", body={"method": "tools/call"})
            self.assertEqual(dash.forwards_made, 1, "the forward made anew for the next request")
            self.assertEqual(server.asked, [("POST", "/mcp")], "sent once: it may have acted")
        finally:
            server.close()

    def test_the_move_dialog_posted_again_once_no_move_has_begun(self):
        server = Server(resilience(closed_posts=1))
        asked = []
        try:
            dash = dashboard_at(server)
            status, location = dash.move_dialog("P0", 1, "a note", unbegun=lambda: asked.append(1) or True)
            self.assertEqual((status, location), (303, "/admin/resilience#partitions"))
            self.assertEqual(asked, [1], "the store asked once whether a move began")
            self.assertEqual(dash.forwards_made, 1)
            self.assertEqual([m for m, _ in server.asked], ["GET", "POST", "GET", "POST"],
                             "the page and its token asked again before the second post")
        finally:
            server.close()

    def test_the_move_dialog_never_posted_again_once_a_move_has_begun(self):
        server = Server(resilience(closed_posts=1))
        try:
            dash = dashboard_at(server)
            with self.assertRaises(SystemExit) as stopped:
                dash.move_dialog("P0", 1, "a note", unbegun=lambda: False)
            self.assertIn("not posted again", str(stopped.exception))
            self.assertEqual([m for m, _ in server.asked], ["GET", "POST"], "one post: the move it began stands")
        finally:
            server.close()

    def test_the_move_dialogs_posts_are_capped(self):
        server = Server(resilience(closed_posts=10))
        try:
            dash = dashboard_at(server)
            with self.assertRaises(SystemExit):
                dash.move_dialog("P0", 1, "a note", unbegun=lambda: True)
            posts = [m for m, _ in server.asked].count("POST")
            self.assertEqual(posts, 1 + run.Dashboard.RESENDS)
        finally:
            server.close()


class Store:
    """The book's entries and the lake's rows as the rebalance check reads
    them, in SQLite in memory: `psql` answers a statement as `psql -At`
    does, a row a line and its columns by `|`."""

    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.db.create_function(
            "md5", 1, lambda text: None if text is None else hashlib.md5(text.encode()).hexdigest())
        self.db.create_function("encode", 2, lambda held, _: bytes(held).hex())
        self.db.executescript(
            "create table book_entry (entry_id text, account_id text, partition text, first_sequence integer,"
            " last_sequence integer, digest blob, committed_at_ns integer);"
            "create table lake_row (dataset text, partition text, row_key text, sequence integer,"
            " version integer, recorded_at_ns integer);")
        # Committed a minute ago: ten entries of P0, five of them the
        # account's, and ten rows of the range.
        self.then_ns = time.time_ns() - 60 * 10**9
        for n in range(1, 11):
            self.entry(n, "ACC-1" if n % 2 else "ACC-2", self.then_ns + n)
            self.row(n, self.then_ns + n)

    def entry(self, sequence, account, at_ns):
        self.db.execute("insert into book_entry values (?, ?, 'P0', ?, ?, ?, ?)",
                        (f"ENT-{sequence}", account, sequence, sequence, bytes([sequence]), at_ns))

    def row(self, sequence, at_ns):
        self.db.execute("insert into lake_row values ('drive', 'drive/8000-ffff', ?, ?, 1, ?)",
                        (f"key-{sequence}", sequence, at_ns))

    def psql(self, sql, database="meridian", quiet=False, pod=None):
        return "\n".join("|".join("" if value is None else str(value) for value in row)
                         for row in self.db.execute(sql).fetchall())


class Admin:
    """The admin's client: a move asked for is answered made, and `under`
    happens in the store while it runs."""

    def __init__(self, under):
        self.under = under

    def call(self, tool, arguments, again=None):
        self.under()
        return {"outcome": "made"}


MOVES = (("book", "partition", "P0", 1), ("book", "account", "ACC-1", "P1"),
         ("lake", "range", "drive/8000-ffff", 1))


def a_move(store, moved, under):
    """One of `MOVES` by the run's own `a_move`, the cluster stood in for:
    the store answers its reads, the move ends moved, and the driver's
    window and every wait are passed over. Says its checks."""
    said = Checks()
    with mock.patch.object(run, "psql", store.psql), \
            mock.patch.object(run, "database_pod", lambda *_: None), \
            mock.patch.object(run, "window_held", lambda *_: None), \
            mock.patch.object(run, "partition_moved", lambda *_: "moved"), \
            mock.patch.object(run.time, "sleep", lambda _: None):
        kind_store, kind, name, target = moved
        run.a_move(said, Admin(under), kind_store, kind, name, target, (0, 0))
    return said


class CommittedBefore(unittest.TestCase):
    def test_a_write_received_before_the_move_and_committed_after_its_first_read_is_not_of_it(self):
        # CI 44726786526: stamped as it was received, before the move's
        # check began, and committed under the move, after the first read.
        for moved in MOVES:
            with self.subTest(moved=moved):
                store = Store()

                def late():
                    received_ns = time.time_ns() - 5 * 10**9
                    store.entry(11, "ACC-1", received_ns)
                    store.row(11, received_ns)
                ok, what = a_move(store, moved, late).the_same()
                self.assertTrue(ok, what)

    def test_an_entry_changed_under_the_move_is_found(self):
        for moved in MOVES:
            with self.subTest(moved=moved):
                store = Store()

                def changed():
                    store.db.execute("update book_entry set digest = x'ff' where first_sequence = 3")
                    store.db.execute("update lake_row set version = 2 where sequence = 3")
                ok, what = a_move(store, moved, changed).the_same()
                self.assertFalse(ok, what)

    def test_an_entry_lost_under_the_move_is_found(self):
        for moved in MOVES:
            with self.subTest(moved=moved):
                store = Store()

                def lost():
                    store.db.execute("delete from book_entry where first_sequence = 3")
                    store.db.execute("delete from lake_row where sequence = 3")
                ok, what = a_move(store, moved, lost).the_same()
                self.assertFalse(ok, what)

    def test_a_move_of_nothing_committed_before_it_is_found(self):
        for moved in MOVES:
            with self.subTest(moved=moved):
                store = Store()
                store.db.execute("delete from book_entry")
                store.db.execute("delete from lake_row")
                ok, what = a_move(store, moved, lambda: None).the_same()
                self.assertFalse(ok, what)


# PR 147's CI, the failover run at the scale back (clock 1795462287.0): what
# each pod's served log held from four seconds before, trimmed to a pod's
# first acknowledgement in each second and the subjects it served in it.
# The pod that stayed served all 32 until the second before, then its 18;
# the pod scaled up served the other 14 from 0.074 s after.
SCALE_BACK_AT = 1795462287.0
SCALE_BACK_SERVED = {
    "shard-proof-ztzs2": ("1", [
        (1795462283.062, range(32)),
        (1795462284.070, range(32)),
        (1795462285.063, range(32)),
        (1795462286.064, (0, 4, 5, 6, 7, 8, 9, 11, 12, 13, 16, 17, 18, 19, 20, 23, 26, 28)),
        (1795462287.074, (0, 4, 5, 6, 7, 8, 9, 11, 12, 13, 16, 17, 18, 19, 20, 23, 26, 28))]),
    "shard-proof-jmsrs": ("0", [
        (1795462287.074, (1, 2, 3, 10, 14, 15, 21, 22, 24, 25, 27, 29, 30, 31))]),
}


class ServedOnce(unittest.TestCase):
    def test_the_wait_after_a_scale_back_waits_for_both_shards_serving(self):
        # The pod that stayed still covers all 32 inside the window when the
        # wait begins: a wait that does not ask for SHARDS pods serving
        # returns at once, and its check then finds one.
        clock = [SCALE_BACK_AT]

        def served_read():
            # Each pod records its subjects once a second: past the
            # trimmed log, each goes on serving its last second's.
            run.SERVED.clear()
            for pod, (shard, seconds) in SCALE_BACK_SERVED.items():
                last, subjects = seconds[-1]
                seconds = seconds + [(last + n, subjects) for n in range(1, 200)]
                run.SERVED[pod] = [(shard, run.SHARD_SUBJECTS[i], int(at), at)
                                   for at, held in seconds if at <= clock[0] for i in held]
            return run.SERVED

        def sleep(seconds):
            clock[0] += seconds
        said = Checks()
        with mock.patch.object(run, "SERVED", {}), \
                mock.patch.object(run, "served_read", served_read), \
                mock.patch.object(run.time, "time", lambda: clock[0]), \
                mock.patch.object(run.time, "sleep", sleep):
            run.served_once(said, "after the scale back")
        self.assertEqual([ok for ok, _ in said.said], [True, True], said.said)


class RefusedByWhenItBegan(unittest.TestCase):
    """PR CI 45225932982 (failover, tolerant): an order begun at 17:41:18.69
    timed out at the client 5 s later, never committed, and was charged to
    the next move's window (an account's, begun about 17:41:22.6), though it
    began before it. A write is in a window by when it began, refused or
    answered alike."""

    B = (1_000_000, 1_004_000)

    def test_a_refusal_stamped_in_a_window_whose_write_began_before_it_is_not_of_it(self):
        at = self.B[0] + 1_100
        ok, what = held(self.B, [f"TOOK order {self.B[0] + 500} 20"],
                        [f"REFUSED order 1003172 {at} 5000 status=DEADLINE_EXCEEDED detail=Deadline Exceeded"])
        self.assertTrue(ok, what)

    def test_a_refusal_whose_write_began_in_the_window_is_of_it(self):
        at = self.B[0] + 5_600
        ok, what = held(self.B, [f"TOOK order {self.B[0] + 500} 20"],
                        [f"REFUSED order 1003173 {at} 5000 status=DEADLINE_EXCEEDED detail=Deadline Exceeded"])
        self.assertFalse(ok, what)


def between(windows, refused):
    """`refused_between` over a phase's windows, the driver's refusals
    given: whether its check held, and its words."""
    said = Checks()
    with Driven(refused=refused):
        run.refused_between(said, "a phase", windows)
    return next((ok, what) for ok, what in said.said if "refused between moves" in what)


class RefusedBetweenMoves(unittest.TestCase):
    """A write begun after one move's window ended and before the next
    began, with nothing moving, is refused in steady state: named as such,
    and the class fails, as a refusal inside a window does."""

    A, B = (1_000_000, 1_007_000), (1_010_000, 1_017_000)

    def test_a_write_begun_between_two_windows_and_refused_is_named_and_fails(self):
        # Refused inside B, begun before it: of no window, between the two.
        ok, what = between([self.A, self.B],
                           ["REFUSED order 1003172 1013100 5000 status=DEADLINE_EXCEEDED detail=Deadline Exceeded"])
        self.assertFalse(ok, what)
        self.assertIn("1003172", what)

    def test_a_write_refused_in_a_window_or_outside_the_phase_is_not_between(self):
        ok, what = between([self.A, self.B], [
            "REFUSED order 1 1003000 20 status=UNAVAILABLE",
            "REFUSED order 2 1012000 20 status=UNAVAILABLE",
            "REFUSED order 3 999000 20 status=UNAVAILABLE",
            "REFUSED order 4 1030000 20 status=UNAVAILABLE"])
        self.assertTrue(ok, what)


class Clock:
    """The run's clock stood in for: a sleep passes its seconds at once."""

    def __init__(self):
        self.now = self.began = 1_000_000.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def passed(self):
        return self.now - self.began


class Members:
    """kubectl as `keep_store_logs` calls it: the lake's and the book's
    members listed by name -- its writers', and with `readers` its
    readers' where the call's selector names them -- and each one's logs;
    every call kept."""

    MEMBERS = ("pod/lake-0", "pod/lake-group-1-0", "pod/bor-0", "pod/bor-group-1-0")
    READERS = ("pod/lake-reader-0", "pod/bor-reader-0")

    def __init__(self, restarts=None, unread=False, later=None, clock=None, readers=False, down=None, ended=None,
                 climbing=None):
        self.calls, self.readers = [], readers
        # What a member's container is doing where it is not running, by
        # pod, as the kubelet says it (`state`); when its run before ended,
        # in seconds from the clock's beginning, or a time as given
        # (`lastState.terminated.finishedAt`); and a pod whose container
        # has started again once more at every listing.
        self.down, self.ended, self.climbing = dict(down or {}), dict(ended or {}), climbing
        # How many times each member's one container has started again,
        # by pod, and whether the listing that says so is answered: never
        # (True), or not for its first `unread` askings.
        self.restarts, self.unread = dict(restarts or {}), unread
        # A restart a listing shows only once `clock` has passed its
        # seconds: (seconds, {pod: count}).
        self.later, self.clock = later, clock
        self.listings = 0

    def container(self, pod, restarts):
        """`pod`'s one container's status, as the kubelet says it."""
        status = {"name": "member", "restartCount": restarts.get(pod, 0),
                  "state": self.down.get(pod, {"running": {"startedAt": "2026-12-01T00:00:00Z"}})}
        if pod in self.ended:
            at = self.ended[pod]
            if not isinstance(at, str):
                at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.clock.began + at))
            status["lastState"] = {"terminated": {"exitCode": 1, "finishedAt": at}}
        return status

    def selected(self, args):
        """The members the call's selector names."""
        named = args[args.index("-l") + 1]
        return self.MEMBERS + (self.READERS if self.readers and "lake-reader" in named else ())

    def __call__(self, *args, input=None, check=True, quiet=False):
        import subprocess
        self.calls.append(args)
        if args[:2] == ("get", "pods") and "json" in args:
            self.listings += 1
            if self.unread is True or self.listings <= int(self.unread):
                return subprocess.CompletedProcess(args, 1, b"", b"the server did not answer")
            restarts = dict(self.restarts)
            if self.later and self.clock.passed() >= self.later[0]:
                restarts.update(self.later[1])
            if self.climbing:
                restarts[self.climbing] = self.listings
            said = json.dumps({"items": [
                {"metadata": {"name": pod}, "status": {"containerStatuses": [self.container(pod, restarts)]}}
                for pod in (member.split("/", 1)[1] for member in self.selected(args))]})
        elif args[:2] == ("get", "pods"):
            said = "\n".join(self.selected(args))
        elif args[0] == "logs" and "--previous" in args:
            said = f"{args[1]} said its lines before it started again"
        elif args[0] == "logs":
            said = f"{args[1]} said its lines"
        else:
            raise AssertionError(f"kubectl {' '.join(args)} was not expected")
        return subprocess.CompletedProcess(args, 0, said.encode(), b"")


class StoreLogsKept(unittest.TestCase):
    """PR CI 45225932982: the rebalance class upgraded and rolled every
    lake and book member for two databases before any log was taken, and
    the book's logs of the refused order were lost with them."""

    def kept(self, then, members=None):
        """`then()` run with kubectl stood in for: its calls, and the store
        logs' file as it was left."""
        members = members or Members()
        with Driven(), mock.patch.object(run, "kubectl", members):
            then()
            said = open(run.STORE_LOGS).read() if os.path.exists(run.STORE_LOGS) else ""
        return members.calls, said

    def test_every_member_s_logs_are_kept_each_call_bounded(self):
        calls, said = self.kept(lambda: run.keep_store_logs("a moment"))
        listed = next(c for c in calls if c[:2] == ("get", "pods"))
        for component in ("lake", "bor", "lake-group-1", "bor-group-1"):
            self.assertIn(component, " ".join(listed))
        for member in Members.MEMBERS:
            self.assertIn(f"{member} said its lines", said)
        self.assertIn("a moment", said)
        for call in calls:
            self.assertTrue(any(a.startswith("--request-timeout=") for a in call), call)
        self.assertTrue(run.STORE_LOGS.startswith(".e2e-"), "the job's failure upload keeps .e2e-*.log")

    def test_a_class_s_first_refused_write_keeps_them_once(self):
        def refused_twice():
            refusal = "REFUSED order 9 1000300 20 status=UNAVAILABLE"
            with mock.patch.object(run, "driver_lines", lambda path: [refusal.split()] if "refused" in path else []):
                run.window_held(Checks(), "a move", 1_000_000, 1_001_000)
                run.refused_between(Checks(), "a phase", [(999_000, 999_500), (1_001_000, 1_002_000)])
        calls, said = self.kept(refused_twice)
        self.assertEqual(sum(1 for c in calls if c[:2] == ("get", "pods") and "name" in c), 1, calls)
        self.assertIn("rebalance: the first refused write", said)

    def test_a_container_that_started_again_has_its_run_before_kept(self):
        """PR CI 46568176771: the book's group 1 writer stepped down and
        started again a second after a move, and its logs, kept at the
        refused order, began at the new start."""
        members = Members(restarts={"bor-group-1-0": 1})
        calls, said = self.kept(lambda: run.store_logs_at_first_refusal("rebalance", "a move"), members)
        before = [c for c in calls if c[0] == "logs" and "--previous" in c]
        self.assertEqual([c[1] for c in before], ["pod/bor-group-1-0"], calls)
        self.assertEqual(before[0][before[0].index("-c") + 1], "member")
        self.assertIn("pod/bor-group-1-0 said its lines before it started again", said)
        self.assertIn("pod/bor-group-1-0, member, its run before (started again 1 time(s))", said)
        self.assertNotIn("pod/bor-0 said its lines before", said)
        for call in calls:
            self.assertTrue(any(a.startswith("--request-timeout=") for a in call), call)

    def test_restarts_not_read_are_said_and_the_logs_still_kept(self):
        calls, said = self.kept(lambda: run.keep_store_logs("a moment"), Members(unread=True))
        self.assertIn("the members' restarts were not read", said)
        self.assertIn("pod/bor-0 said its lines", said)
        self.assertFalse([c for c in calls if "--previous" in c], calls)


class NoneRestarted(unittest.TestCase):
    """PR CI 46568176771: a writer that stepped down on a move started
    again within two seconds, and the class was red only because an order
    was in flight at it. The rebalance class holds that no store member's
    container started again while a phase's moves ran."""

    def held(self, before, now, unread=False, later=None, **doing):
        """`none_restarted` against the counts `before`, read as the phase
        began (the clock's beginning), the members' restarts `now` -- and
        `later`, (seconds, restarts), those a listing shows only that long
        after the phase's last move; `doing`, what else the members'
        containers do (`Members`): its check, kubectl's calls, and the logs
        kept. The run's clock is stood in for; `self.waited` is how long
        the check took by it."""
        clock = Clock()
        members = Members(restarts=now, unread=unread, later=later, clock=clock, readers=True, **doing)
        said = Checks()
        with Driven(), mock.patch.object(run, "kubectl", members), \
                mock.patch.object(run.time, "time", clock.time), \
                mock.patch.object(run.time, "sleep", clock.sleep):
            run.none_restarted(said, "within one database", before and (before, clock.began))
            kept = open(run.STORE_LOGS).read() if os.path.exists(run.STORE_LOGS) else ""
        self.waited = clock.passed()
        (ok, what), = said.said
        return ok, what, members.calls, kept

    def counts(self, **again):
        return {f"{member.split('/', 1)[1]}/member": again.get(member.split("/", 1)[1].replace("-", "_"), 0)
                for member in Members.MEMBERS}

    def test_no_container_started_again_holds_and_keeps_nothing(self):
        ok, what, calls, kept = self.held(self.counts(), {})
        self.assertTrue(ok, what)
        self.assertEqual(kept, "")
        self.assertFalse([c for c in calls if c[0] == "logs"], calls)

    def test_a_restart_before_the_phase_is_not_charged_to_it(self):
        ok, what, _, _ = self.held(self.counts(bor_0=2), {"bor-0": 2})
        self.assertTrue(ok, what)

    def test_a_container_started_again_fails_named_with_its_run_before_kept(self):
        ok, what, calls, kept = self.held(self.counts(), {"bor-group-1-0": 1})
        self.assertFalse(ok)
        self.assertIn("bor-group-1-0/member (0 to 1)", what)
        self.assertIn("within one database", what)
        self.assertIn("pod/bor-group-1-0 said its lines before it started again", kept)

    def test_a_member_made_in_the_phase_that_started_again_fails(self):
        before = {k: v for k, v in self.counts().items() if not k.startswith("bor-group-1-0/")}
        ok, what, _, _ = self.held(before, {"bor-group-1-0": 1})
        self.assertFalse(ok, what)

    def test_restarts_not_read_fail_the_check(self):
        self.assertFalse(self.held(None, {})[0])
        ok, what, _, kept = self.held(self.counts(), {}, unread=True)
        self.assertFalse(ok)
        # Never answered: given up within its bound, not the job's limit.
        self.assertLessEqual(self.waited, run.RESTARTS_SETTLED_WITHIN + 30)
        self.assertIn("no listing answered", what)
        self.assertIn("the members' restarts were not read", kept)
        self.assertIn("pod/bor-0 said its lines", kept)

    def test_restarts_that_never_settle_keep_the_logs_and_name_the_last_read(self):
        """The review of 1dffd174, point 5: a writer starting again and
        again for the whole bound settled nothing, and the check failed
        with no log kept and no count said."""
        ok, what, calls, kept = self.held(self.counts(), {}, climbing="bor-group-1-0")
        self.assertFalse(ok)
        self.assertLessEqual(self.waited, run.RESTARTS_SETTLED_WITHIN + 30)
        logged = next(n for n, call in enumerate(calls) if call[0] == "logs")
        read = sum(1 for call in calls[:logged] if call[:2] == ("get", "pods") and "json" in call)
        self.assertGreater(read, 3)
        self.assertIn(f"bor-group-1-0/member {read}", what)
        self.assertIn("bor-0/member 0", what)
        self.assertIn("pod/bor-group-1-0 said its lines", kept)
        self.assertIn("pod/bor-group-1-0 said its lines before it started again", kept)

    def test_a_writer_not_running_is_one_that_started_again(self):
        """The review of 1dffd174, point 5: a container that exited again
        waits out the kubelet's back-off before its next start, and its
        count is not raised until then. Read in that wait, the counts were
        as before the phase and the check held."""
        waiting = {"bor-group-1-0": {"waiting": {"reason": "CrashLoopBackOff"}}}
        ok, what, _, kept = self.held(self.counts(bor_group_1_0=1), {"bor-group-1-0": 1}, down=waiting)
        self.assertFalse(ok, what)
        self.assertIn("bor-group-1-0/member (not running: waiting CrashLoopBackOff)", what)
        self.assertNotIn("bor-0/member", what)
        self.assertIn("pod/bor-group-1-0 said its lines before it started again", kept)
        # A state the kubelet did not say is not running either.
        ok, what, _, _ = self.held(self.counts(), {}, down={"lake-0": {}})
        self.assertFalse(ok, what)
        self.assertIn("lake-0/member (not running: no state)", what)

    def test_a_run_that_ended_after_the_phase_began_is_charged_to_it(self):
        """The review of 1dffd174, point 5: a writer whose run before
        ended while the phase's moves ran started again in it, whatever
        its count reads."""
        before, now = self.counts(bor_group_1_0=1), {"bor-group-1-0": 1}
        ok, what, _, kept = self.held(before, now, ended={"bor-group-1-0": 7})
        self.assertFalse(ok, what)
        self.assertIn("bor-group-1-0/member (its run before ended", what)
        self.assertIn("after the phase began", what)
        self.assertIn("pod/bor-group-1-0 said its lines before it started again", kept)
        # A run that ended before the phase is not the phase's.
        ok, what, _, _ = self.held(before, now, ended={"bor-group-1-0": -30})
        self.assertTrue(ok, what)
        # A time not read is not taken for one before it.
        ok, what, _, _ = self.held(before, now, ended={"bor-group-1-0": "a while ago"})
        self.assertFalse(ok, what)

    def test_a_restart_after_the_phases_last_move_fails(self):
        """The review of 9c382a7f, finding 1: a writer a move deposes
        steps down at its next look at the timeline, one every five
        seconds, and its container starts again a second or two later.
        Read as the phase's last move returned, its restart was not there
        yet and the check held."""
        for seconds in (4, 11):
            ok, what, _, kept = self.held(self.counts(), {}, later=(seconds, {"bor-group-1-0": 1}))
            self.assertFalse(ok, f"a restart {seconds} s after the last move: {what}")
            self.assertIn("bor-group-1-0/member (0 to 1)", what)
            self.assertIn("pod/bor-group-1-0 said its lines before it started again", kept)

    def test_the_restarts_are_read_once_they_stayed_the_same_within_a_bound(self):
        # Two looks at the timeline and a container's start.
        self.assertGreaterEqual(run.RESTARTS_SETTLED_SECONDS, 2 * run.TIMELINE_LOOK_SECONDS + 2)
        ok, what, _, _ = self.held(self.counts(), {})
        self.assertTrue(ok, what)
        self.assertGreaterEqual(self.waited, run.RESTARTS_SETTLED_SECONDS)
        self.assertLessEqual(self.waited, run.RESTARTS_SETTLED_WITHIN)
        # The same again only from the restart on: read after it settled.
        ok, what, _, _ = self.held(self.counts(), {}, later=(11, {"bor-group-1-0": 1}))
        self.assertGreaterEqual(self.waited, 11 + run.RESTARTS_SETTLED_SECONDS)
        self.assertLessEqual(self.waited, run.RESTARTS_SETTLED_WITHIN)

    def test_a_listing_not_answered_once_is_asked_again(self):
        """The review of 9c382a7f, finding 5: one listing the API server
        did not answer failed the class."""
        ok, what, calls, _ = self.held(self.counts(), {}, unread=1)
        self.assertTrue(ok, what)
        # And still fails on a restart it reads once answered.
        ok, what, _, _ = self.held(self.counts(), {"bor-0": 1}, unread=2)
        self.assertFalse(ok, what)
        self.assertIn("bor-0/member (0 to 1)", what)
        # The counts before a phase's moves, too.
        members, clock = Members(restarts={"bor-0": 2}, unread=1), Clock()
        with Driven(), mock.patch.object(run, "kubectl", members), \
                mock.patch.object(run.time, "time", clock.time), \
                mock.patch.object(run.time, "sleep", clock.sleep):
            # With when the listing that answered was asked: the phase's
            # beginning.
            self.assertEqual(run.writers_restarts(), (self.counts(bor_0=2), clock.time()))
            self.assertGreater(clock.time(), clock.began)
        members = Members(unread=True)
        with Driven(), mock.patch.object(run, "kubectl", members), \
                mock.patch.object(run.time, "time", clock.time), \
                mock.patch.object(run.time, "sleep", clock.sleep):
            self.assertIsNone(run.writers_restarts())
        for call in members.calls:
            self.assertTrue(any(a.startswith("--request-timeout=") for a in call), call)

    def test_a_reader_started_again_is_not_a_moves_and_its_logs_are_still_kept(self):
        """The review of 9c382a7f, finding 5: a reader writes nothing and
        a move deposes none; one that started again for its own reasons
        was read as the move's."""
        ok, what, calls, _ = self.held(self.counts(), {"bor-reader-0": 1, "lake-reader-0": 3})
        self.assertTrue(ok, what)
        for call in calls:
            self.assertNotIn("reader", " ".join(call), "only the writers are counted")
        # A writer's restart keeps every member's logs, the readers' too,
        # with the run before of each that started again.
        ok, what, _, kept = self.held(self.counts(), {"bor-reader-0": 1, "bor-group-1-0": 1})
        self.assertFalse(ok)
        self.assertNotIn("reader", what)
        self.assertIn("pod/bor-reader-0 said its lines", kept)
        self.assertIn("pod/bor-reader-0 said its lines before it started again", kept)
        self.assertIn("pod/bor-group-1-0 said its lines before it started again", kept)

    def test_each_phase_of_the_moves_is_held_to_it(self):
        import inspect
        said = inspect.getsource(run.moves)
        for phase in ("within one database", "across two databases"):
            self.assertIn(f'none_restarted(s, "{phase}", restarts_before)', said)
            self.assertLess(said.index(f'refused_between(s, "{phase}"'), said.index(f'none_restarted(s, "{phase}"'))
        self.assertEqual(said.count("restarts_before = writers_restarts()"), 2)
        # The second phase's counts are read before the wait for the
        # driver's writes at two databases, up to 300 s in which the
        # count's moves home already run (the review of 9c382a7f, finding
        # 5): a step-down on one of them is the phase's.
        second = said.index("restarts_before = writers_restarts()", said.index('"within one database", restarts_before'))
        self.assertLess(second, said.index("writing = happens("))
        self.assertLess(said.index("upgrade_rolled_out("), second)

    def test_each_upgrade_of_the_class_keeps_them_first(self):
        order = []
        with mock.patch.object(run, "keep_store_logs", lambda when: order.append(("kept", when))), \
                mock.patch.object(run, "follow_store_logs", lambda when: order.append(("followed", when))), \
                mock.patch.object(run, "upgrade", lambda *sets: order.append(("upgraded", sets))):
            run.upgrade_kept("lake.databases=2", "bor.databases=2")
        self.assertEqual([what for what, _ in order], ["kept", "followed", "upgraded"], order)
        self.assertIn("lake.databases=2", order[0][1])


class Taken:
    """psql as `takeovers_since` calls it, per database pod: how many
    takeovers each store's database recorded since, and each one."""

    ROWS = {("book", "db-0"): "2|9 bor-0 1.5 assigned; 10 bor-group-1-0 2.0 assigned",
            ("book", "db-1"): "1|11 bor-old-0 3.1 assigned",
            ("lake", "db-0"): "0|",
            ("lake", "db-1"): "1|7 lake-group-1-0 0.4 lease free"}

    def __init__(self, failing=False):
        self.failing, self.asked = failing, []

    def __call__(self, sql, database="meridian", quiet=False, pod=None):
        self.asked.append((sql, pod))
        if self.failing:
            raise SystemExit("psql: no answer")
        store = "book" if "book_writer_took_over" in sql else "lake"
        return self.ROWS[(store, pod)]


class TakeoversAreSeatsTaken(unittest.TestCase):
    """PR CI 49106160552: the ownership record's one sequence mints every
    store's epochs (ownership-is-one-record 2.3), so the book took at 3 and
    8 where config, the lake, the instrument and the street store took
    between, and "2 takeovers recorded over 6 epochs" was no fault. What a
    store's takeovers must still be (`takeover_faults`): one to an epoch,
    rising, each a seat taken in the record."""

    # The book as that run's install recorded it, and its seat's changes.
    TOOK = {0: [(3, 100, "bor-a"), (8, 200, "bor-b"), (51, 300, "bor-b")]}
    SEATS = [(0, 1, True), (0, 3, False), (0, 8, False), (0, 51, False)]

    def faults(self, took, seats, **given):
        """`takeover_faults` of rows written before any generation: each
        lifted to generation 0, where a token is its epoch."""
        return run.takeover_faults(
            {d: [(0, epoch, at_ns, member) for epoch, at_ns, member in rows] for d, rows in took.items()},
            None if seats is None else [(group, 0, epoch, seeded) for group, epoch, seeded in seats], **given)

    def test_takeovers_epochs_apart_each_a_seat_taken_hold(self):
        self.assertEqual(self.faults(self.TOOK, self.SEATS), [])

    def test_a_takeover_with_no_seat_taken_in_the_record_is_named(self):
        took = {0: self.TOOK[0] + [(60, 400, "bor-x")]}
        self.assertEqual(self.faults(took, self.SEATS),
                         ["the takeover at epoch 60 is no seat taken in the ownership record"])

    def test_a_seed_is_no_take(self):
        """A seat's epoch its migrate seeded is no member's take of it."""
        seats = self.SEATS + [(0, 60, True)]
        took = {0: self.TOOK[0] + [(60, 400, "bor-x")]}
        self.assertEqual(self.faults(took, seats),
                         ["the takeover at epoch 60 is no seat taken in the ownership record"])

    def test_two_takeovers_at_one_epoch_are_named(self):
        took = {0: self.TOOK[0] + [(8, 250, "bor-x")]}
        self.assertIn("database 0 records two takeovers at epoch 8", self.faults(took, self.SEATS))

    def test_a_takeover_recorded_below_the_one_before_it_is_named(self):
        took = {0: [(8, 100, "bor-b"), (3, 200, "bor-a")]}
        self.assertEqual(self.faults(took, self.SEATS),
                         ["database 0 records bor-a's takeover at epoch 3 after one at epoch 8"])

    def test_a_seat_that_went_back_in_the_record_is_named(self):
        seats = [(0, 1, True), (0, 8, False), (0, 3, False)]
        self.assertIn("writer group 0's seat went from epoch 8 to epoch 3 in the record",
                      self.faults({0: [(8, 100, "bor-b")]}, seats))

    def test_two_writer_groups_each_rise_on_their_own(self):
        """Two groups record in one table; one that began its takeover first
        may be minted the higher epoch."""
        seats = [(0, 1, True), (1, 1, True), (1, 13, False), (0, 14, False)]
        took = {0: [(14, 100, "lake-a"), (13, 101, "lake-group-1-a")]}
        self.assertEqual(self.faults(took, seats), [])

    def test_takeovers_before_the_record_held_seats_and_a_sole_members_raise_hold(self):
        """Taken on a release before the record (at or below the seed), and
        a sole member's raise one past the takeover before it: it holds no
        lease and no seat."""
        seats = [(0, 103, True), (0, 110, False)]
        took = {0: [(101, 1, "c-a"), (102, 2, "c-a"), (103, 3, "c-b"), (110, 4, "c-b"), (111, 5, "c-b")]}
        self.assertEqual(self.faults(took, seats, lone=lambda at_ns: True), [])

    def test_a_seatless_takeover_one_past_in_a_leased_store_is_named(self):
        """The allowance above is a lone member's only (the ruled known
        gap): where the store's members held leases then, a takeover one past
        the one before it with no seat taken is a self-minted epoch, named.
        Before, any takeover one past the one before passed."""
        seats = [(0, 103, True), (0, 110, False)]
        took = {0: [(103, 3, "c-b"), (110, 4, "c-b"), (111, 5, "c-b")]}
        self.assertEqual(self.faults(took, seats, lone=lambda at_ns: at_ns < 5),
                         ["the takeover at epoch 111 is no seat taken in the ownership record"])
        self.assertEqual(self.faults(took, seats, lone=lambda at_ns: True), [])

    def test_whether_a_store_held_no_lease_is_read_from_the_shapes_it_was_in(self):
        """ha's members hold leases, tolerant's do not; while a reconfigure
        moves between them, and near a boundary, either may: the harness
        cannot tell, and allows it."""
        s = 10**9
        shapes = [(0, "tolerant"), (100 * s, "moving"), (200 * s, "ha"), (300 * s, "moving"), (400 * s, "tolerant")]
        lone = [run.held_no_lease(at * s, shapes) for at in (50, 150, 203, 250, 350, 450)]
        self.assertEqual(lone, [True, True, True, False, True, True])
        self.assertFalse(run.held_no_lease(50 * s, [(0, "ha")]), "installed ha: every member leased")

    def test_an_upgrade_arm_marks_when_its_members_ran_this_checkout(self):
        """review-b1-pr2-r2-b H2: an upgrade arm installs the published
        release, whose members mint their own epochs, and SHAPES said so for
        the whole run, so a seatless takeover one past was excused on this
        checkout too. The arm marks the spans: this checkout's members
        (leased, seats) from when the pods each upgrade replaced are gone,
        the published release's from the rollback."""
        s = 10**9
        seats = [(0, 103, True), (0, 110, False)]
        took = {0: [(103, 3 * s, "c-b"), (110, 4 * s, "c-b"), (111, 150 * s, "c-b")]}
        with mock.patch.object(run, "SHAPES", [(0, "published")]):
            self.assertEqual(self.faults(took, seats), [], "the published release: either is allowed")
            run.shape_marked("ha", 100 * s)
            self.assertEqual(self.faults(took, seats),
                             ["the takeover at epoch 111 is no seat taken in the ownership record"])
            run.shape_marked("published", 140 * s)
            self.assertEqual(self.faults(took, seats), [], "rolled back: the published release's again")
            run.shape_marked("ha", 149 * s)
            self.assertEqual(self.faults(took, seats), [], "within the slack of the second upgrade's mark")
            self.assertEqual(run.SHAPES, [(0, "published"), (100 * s, "ha"), (140 * s, "published"), (149 * s, "ha")])
        # Where the arm makes each mark: after the pods the upgrade replaced
        # are gone, before the rollback is asked for, and after the pods the
        # second upgrade replaced are gone.
        import inspect
        first = inspect.getsource(run.upgraded_from_published)
        gone = first.index('"after: every pod the upgrade replaced is gone"')
        self.assertLess(gone, first.index('shape_marked("ha")'))
        self.assertLess(first.index('shape_marked("ha")'), first.index("rolled_back_and_upgraded_again(s,"))
        back = inspect.getsource(run.rolled_back_and_upgraded_again)
        self.assertLess(back.index('shape_marked("published")'), back.index("back = rollback(installed)"))
        self.assertLess(back.index('upgrade_rolled_out(s, "the second upgrade")'), back.index('shape_marked("ha")'))

    def test_the_floor_is_read_before_the_identity_and_looked_at_again_until_it_stands(self):
        """review-b1-pr2-r2-b H1: each look at the floor reads the config
        database's identity after the floor, so a raise is never for an
        identity newer than the one it is held against; a member with a
        lease raises at its first take on a timeline, so the look is made
        again, within its limit, until the identity now is one listed."""
        one = {"generation": 2, "cause": "control-first-identity", "database_identity": "73/00000001"}
        two = {"generation": 3, "cause": "control-timeline", "database_identity": "73/00000002"}
        floors = [[one], [one], [one, two]]
        order = []

        def floor(*_, **__):
            order.append("floor")
            raises = floors.pop(0) if len(floors) > 1 else floors[0]
            return json.dumps({"metadata": {"annotations": {"meta.helm.sh/release-name": run.RELEASE}},
                               "data": {"floor": str(raises[-1]["generation"]), "raises": json.dumps(raises)}})

        def identity():
            order.append("identity")
            return "73/00000002"

        def soon(ready, seconds, every=2.0):
            return any(ready() for _ in range(3))
        arm = rollout.FloorHeld()
        arm.saw("73/00000001")
        with mock.patch.object(run.rollout, "floor_asked", floor), \
                mock.patch.object(run, "control_identity", identity), mock.patch.object(run, "happens", soon):
            self.assertEqual(run.floor_faults(arm, written=True, leased=True), [])
            self.assertEqual(order, ["floor", "identity"] * 3)
            floors[:] = [[one]]
            left = run.floor_faults(rollout.FloorHeld(), written=True, leased=True)
        self.assertTrue(any("lists no raise for 73/00000002" in line for line in left), left)

    def test_a_database_with_no_record_is_held_to_one_to_an_epoch_rising(self):
        self.assertEqual(self.faults({0: [(2, 1, "a"), (3, 2, "b")]}, None), [])
        self.assertTrue(self.faults({0: [(3, 1, "a"), (2, 2, "b")]}, None))

    def test_a_seat_taken_and_no_takeover_recorded_is_allowed(self):
        self.assertEqual(self.faults({0: self.TOOK[0][:2]}, self.SEATS), [])

    def test_one_epoch_at_two_generations_is_two_takeovers(self):
        """PR CI 49152927795, reconfigure: the instrument store's tolerant
        member raised itself to epoch 2 on a new timeline (no lease, no
        seat), the control timeline raised the generation, and the ha member
        took the seat at (2, 2): two tokens, each recorded once (R4). Asked
        by epoch alone this read "two takeovers at epoch 2"."""
        seats = [(0, 1, 1, True), (0, 2, 2, False), (0, 3, 9, False)]
        took = {0: [(1, 2, 100, "i-tolerant"), (2, 2, 200, "i-ha"), (3, 9, 300, "i-ha")]}
        self.assertEqual(run.takeover_faults(took, seats, lone=lambda at_ns: True), [])

    def test_a_seat_taken_at_another_generation_excuses_no_self_minted_epoch(self):
        """The same rows where the store's members held leases at the first:
        its epoch is a seat taken, but at another generation, so it is the
        self-minted one it is, named by its token. By epoch alone it passed
        as the seat taken."""
        seats = [(0, 1, 1, True), (0, 2, 2, False)]
        took = {0: [(1, 2, 100, "i-a"), (2, 2, 200, "i-b")]}
        self.assertEqual(run.takeover_faults(took, seats, lone=lambda at_ns: False),
                         ["the takeover at epoch 2 of generation 1 is no seat taken in the ownership record"])

    def test_two_takeovers_at_one_token_are_named(self):
        seats = [(0, 1, 1, True), (0, 2, 2, False)]
        took = {0: [(2, 2, 100, "i-a"), (2, 2, 200, "i-b")]}
        self.assertEqual(run.takeover_faults(took, seats),
                         ["database 0 records two takeovers at epoch 2 of generation 2"])

    def test_tokens_rise_by_generation_then_epoch(self):
        """A later generation's lower epoch is above (a record restored to
        before a mint, M2 4.7); a lower generation after a higher is not."""
        seats = [(0, 1, 5, True), (0, 1, 9, False), (0, 2, 6, False)]
        self.assertEqual(run.takeover_faults({0: [(1, 9, 100, "b-a"), (2, 6, 200, "b-b")]}, seats), [])
        self.assertEqual(run.takeover_faults({0: [(2, 6, 100, "b-b"), (1, 9, 200, "b-a")]}, seats),
                         ["database 0 records b-a's takeover at epoch 9 of generation 1 "
                          "after one at epoch 6 of generation 2"])
        self.assertIn("writer group 0's seat went from epoch 6 of generation 2 to epoch 9 of generation 1 in the record",
                      run.takeover_faults({0: []}, [(0, 2, 6, False), (0, 1, 9, False)]))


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


class Taking:
    """The lake and the record as `properties` reads them while a member
    takes over: each read sees what is there when it is made. The member
    takes its seat in the record and then raises its store (M2 4.1 step
    1), both between read `lands` and the one after it; with `seated`
    False the store is raised and no seat is taken."""

    # The lake's takeovers of PR CI 49174739066 (ha, part 1) up to the
    # class `node`: generation, epoch, at_ns, member, and its record's
    # sequence in the control log. Then the take that landed mid-read.
    TOOK = [(2, 4, 1797202848339376007, "lake-859ddd6499-8zgrr", 1),
            (2, 7, 1797202853998657734, "lake-859ddd6499-vdr9j", 2),
            (2, 9, 1797202859794063239, "lake-6d59658767-4kkvv", 3),
            (2, 12, 1797203084143442385, "lake-6d59658767-f6mrm", 4),
            (2, 16, 1797203143076907204, "lake-6d59658767-4kkvv", 5),
            (2, 17, 1797203164195632692, "lake-6d59658767-f6mrm", 6)]
    LANDS = (2, 21, 1797203191905658289, "lake-6d59658767-4kkvv", 7)

    def __init__(self, lands, seated=True):
        self.lands, self.seated, self.reads = lands, seated, 0

    def landed(self):
        """Whether the take is in what this read sees; the read counted."""
        self.reads += 1
        return self.reads > self.lands

    def takeovers_recorded(self, store, pod):
        landed = self.landed()
        return (self.TOOK + [self.LANDS] * landed) if store == "lake" else []

    def seat_feed(self):
        landed = self.landed() and self.seated
        return [("lake", 0, generation, epoch, False) for generation, epoch, *_ in self.TOOK + [self.LANDS] * landed]

    def properties(self):
        """`properties` over it, the change logs whole: its checks."""
        said = Checks()
        with mock.patch.object(run, "psql", lambda sql, **given: "log|0|0" if "'log|'" in sql else ""), \
                mock.patch.object(run, "store_databases", lambda store: [(0, "db-0")]), \
                mock.patch.object(run, "takeovers_recorded", self.takeovers_recorded), \
                mock.patch.object(run, "seat_feed", self.seat_feed), \
                mock.patch("builtins.print"):
            run.properties(said, "node")
        return said.said


class ATakeBetweenTheReadsIsASeatTaken(unittest.TestCase):
    """PR CI 49174739066, ha, after `node`: `properties` read the record's
    seats and then each store's takeovers, each read its own statement.
    The lake's member took its seat at (2, 21) and raised its store 24 ms
    later, after the first read and before the second: "lake: the takeover
    at epoch 21 of generation 2 is no seat taken in the ownership record",
    of a seat the record held. The takeovers are read first: a seat is
    taken before its store is raised, so the record read after them holds
    the seat of every takeover they found."""

    # Its reads: five stores' takeovers and the record's feed.
    READS = 6

    def test_a_take_that_lands_between_any_two_reads_holds(self):
        for lands in range(self.READS + 1):
            said = Taking(lands).properties()
            self.assertEqual([ok for ok, _ in said], [True], (lands, said))

    def test_the_takeovers_are_read_before_the_records_seats(self):
        order = []
        with mock.patch.object(run, "store_databases", lambda store: [(0, "db-0"), (1, "db-1")]), \
                mock.patch.object(run, "takeovers_recorded", lambda store, pod: order.append((store, pod)) or []), \
                mock.patch.object(run, "seat_feed", lambda: order.append("the record") or []):
            took, feed = run.takeovers_then_seats()
        self.assertEqual(order[-1], "the record", order)
        self.assertEqual(sorted(order[:-1]), sorted((store, pod) for store in ("book", "lake", "config", "street", "instrument")
                                                    for pod in ("db-0", "db-1")))
        self.assertEqual((took["lake"], feed), ({0: [], 1: []}, []))

    def test_a_takeover_whose_seat_was_never_taken_is_still_named(self):
        """Nothing is excused: a store raised to a token no seat was taken
        at is named, where it landed before the lake's takeovers were read
        (the second read)."""
        for lands in range(2):
            (ok, what), = Taking(lands, seated=False).properties()
            self.assertFalse(ok, lands)
            self.assertTrue(what.endswith("lake: the takeover at epoch 21 of generation 2 is no seat taken in the "
                                          "ownership record"), what)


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
        self.closes = {("bor", "P0", 96): 5}
        for table in self.LOGS.values():
            self.db.execute(f"create table {table} (partition text, sequence integer, epoch integer)")
        for store in (*self.LOGS, "lake", "book"):
            self.db.execute(f"create table {store}_writer_took_over (epoch integer)")
        self.db.executescript(
            "create table lake_row (dataset text, partition text, sequence integer, epoch integer);"
            "create table lake_partition (dataset text primary key, parent text, head integer, closed_at integer,"
            " kept_from integer);"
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
        nothing, and its switch at `epoch` (0043)."""
        self.changed(item, was, f"{was} moving to {to}", "count-changed")
        self.changed(item, f"{was} moving to {to}", f"{to}@{epoch}", "PartitionMoved")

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
        self.db.execute("insert or ignore into lake_partition values (?, null, 0, null, 1)", (name,))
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
        self.db.executemany("insert into lake_partition select ?, dataset, head, null, head + 1 from lake_partition "
                            "where dataset = ?", [(child, parent) for child in children])

    def dropped(self, name, to):
        """Retention removed `name`'s rows up to sequence `to`."""
        self.db.execute("delete from lake_row where coalesce(partition, dataset) = ? and sequence <= ?", (name, to))
        self.db.execute("update lake_partition set kept_from = max(kept_from, ?) where dataset = ?", (to + 1, name))

    def psql(self, sql, database="meridian", quiet=False, pod=None):
        self.asked.append(sql)
        if "to_regclass" in sql:
            return "t" if self.record else "f"
        return "\n".join("|".join("" if value is None else str(value) for value in row)
                         for row in self.db.execute(sql).fetchall())

    def broken(self):
        """What `properties` says is broken over it, "" where it holds."""
        said = Checks()
        with mock.patch.object(run, "psql", self.psql), mock.patch.object(run, "properties_broken", lambda _: None), \
                mock.patch.object(run, "takeovers_then_seats", lambda: ({}, None)), \
                mock.patch.object(run, "closes_said", lambda: self.closes), \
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

    def test_its_own_partitions_commits_hold_and_are_said(self):
        self.kept.wrote("P0", 96, 12)
        self.kept.wrote("P0", 100, 4)
        self.assertEqual(self.kept.broken(), "")
        self.assertEqual(self.kept.printed, ["      properties after two groups rolled: book's commits at a move's token: "
                                             "12 on P0 at epoch 96, given to bor's P0"])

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
                      "sequence 6, against the close of bor's P0: no member's log kept says it", self.kept.printed)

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
        self.assertEqual(self.kept.broken(), "book: 1 commit(s) at an epoch below one before it")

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

    def said(self, logs):
        """`closes_said` over pods' `{(component, previous): lines}`."""
        def kubectl(*args, **_):
            component = args[1].removesuffix("-pod")
            lines = logs.get((component, "--previous" in args), [])
            return types.SimpleNamespace(stdout="\n".join(lines).encode())
        listed = {"items": [{"metadata": {"name": f"{component}-pod", "labels": {"meridian.dev/component": component}},
                             "spec": {"containers": [{"name": component}]}} for component in sorted({c for c, _ in logs})]}
        with mock.patch.object(run, "out", lambda *_, **__: json.dumps(listed)), \
                mock.patch.object(run, "kubectl", kubectl):
            return run.closes_said()

    def test_each_line_that_says_a_close_is_read(self):
        self.assertEqual(self.said({("bor", False): [self.MOVED, "a line of nothing"], ("bor-group-1", True): [self.FINISHED],
                                    ("lake", False): [self.RANGE, self.SPLIT], ("street", False): [self.MOVED]}),
                         {("bor", "P0", 58): 12102, ("bor", "P7", 39): 1089,
                          ("lake", "drive-data:drive/8000-ffff", 32): 1334})

    def test_a_later_let_go_under_the_same_token_is_not_its_close(self):
        for lines in ([self.OPENED.format(13000), self.MOVED], [self.MOVED, self.OPENED.format(13000)]):
            self.assertEqual(self.said({("bor", False): lines}), {("bor", "P0", 58): 12102})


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
        self.assertEqual(printed, ["      properties after bit-rot: config's takeovers not held to the order "
                                   "config_change recorded them in: this run corrupted that table on purpose (bit-rot); "
                                   "held to their stamps' order, as the book's are"])

    def test_nothing_is_said_or_left_out_where_nothing_was_corrupted(self):
        self.assertEqual(self.said(corrupted=(), unread=()), ("", []))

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


class TakesMintAboveEveryHead(unittest.TestCase):
    """PR CI 49152927795, reconfigure (debug-245-r3 cause 2b): the record
    minted at and below epochs its seats had been seeded from, after its
    database switched back to a former primary whose sequence the seed had
    not written. Each store's own seat rose and the generation had been
    raised, so `takeover_faults` held. What must also hold (`mint_faults`):
    along the record's feed, a take's epoch is above every epoch any seat
    held before it."""

    # That run's feed from the migrate in tolerant on (19:55:04 to
    # 19:56:27): the seeds' `from=`, then the ha members' takes at
    # generation 5, as its pods logged them (the seeds' generation is not
    # in its logs; nothing here reads it).
    FEED = [("conductor", 0, 4, 14, True), ("street", 0, 4, 12, True), ("bor", 0, 4, 15, True),
            ("lake", 0, 4, 12, True), ("instrument", 0, 4, 11, True),
            ("street", 0, 5, 13, False), ("instrument", 0, 5, 14, False), ("lake", 0, 5, 15, False),
            ("conductor", 0, 5, 16, False), ("bor", 0, 5, 17, False)]

    def test_that_runs_takes_at_and_below_the_seeded_heads_are_named(self):
        self.assertEqual(run.mint_faults(self.FEED), [
            "street's writer group 0 took its seat at epoch 13, at or below the epoch 15 that "
            "bor's writer group 0 held before it",
            "instrument's writer group 0 took its seat at epoch 14, at or below the epoch 15 that "
            "bor's writer group 0 held before it",
            "lake's writer group 0 took its seat at epoch 15, at or below the epoch 15 that "
            "bor's writer group 0 held before it"])

    def test_each_stores_own_seat_rose_so_nothing_else_named_it(self):
        seats = run.seat_changes(self.FEED)
        for store in ("street", "instrument", "lake"):
            self.assertEqual(run.takeover_faults({0: []}, seats[store]), [], store)

    def test_takes_above_every_seat_before_them_hold(self):
        """The same seeds, and the sequence moved past them: every take
        above 15."""
        feed = self.FEED[:5] + [(store, group, generation, epoch + 3, seeded)
                                for store, group, generation, epoch, seeded in self.FEED[5:]]
        self.assertEqual(run.mint_faults(feed), [])

    def test_a_seed_below_another_stores_seat_is_allowed(self):
        """A seed raises a seat to its store's own head, which a member
        holding no seat minted itself: below other seats', and no mint."""
        self.assertEqual(run.mint_faults([("bor", 0, 1, 9, False), ("street", 0, 1, 4, True),
                                          ("lake", 0, 1, 10, False)]), [])

    def test_a_lower_epoch_is_a_fault_at_a_later_generation_too(self):
        """One record's sequence never goes back, whatever the generation:
        a restored record's feed is restored with its sequence."""
        self.assertEqual(run.mint_faults([("bor", 0, 1, 9, False), ("bor", 1, 2, 6, False)]),
                         ["bor's writer group 1 took its seat at epoch 6, at or below the epoch 9 that "
                          "bor's writer group 0 held before it"])

    def test_no_record_and_an_empty_feed_hold(self):
        self.assertEqual(run.mint_faults(None), [])
        self.assertEqual(run.mint_faults([]), [])

    def test_the_feed_is_read_in_the_records_order_and_kept_by_store(self):
        said = iter(["t", "conductor/0|14|seed|4;bor/1|15|seed|4;street/0|13|take|5"])
        with mock.patch.object(run, "psql", lambda sql, **given: next(said)):
            feed = run.seat_feed()
        self.assertEqual(feed, [("conductor", 0, 4, 14, True), ("bor", 1, 4, 15, True), ("street", 0, 5, 13, False)])
        self.assertEqual(run.seat_changes(feed), {"conductor": [(0, 4, 14, True)], "bor": [(1, 4, 15, True)],
                                                  "street": [(0, 5, 13, False)]})
        with mock.patch.object(run, "psql", lambda sql, **given: "f"):
            self.assertIsNone(run.seat_feed())
        self.assertIsNone(run.seat_changes(None))


class RaiseEvidence(unittest.TestCase):
    """Merge-queue run 46082830508 ("rollout-ha-groups-raised (bor)", 11.9 s
    against 10 s): the book's writers took its partitions from each other
    through a writer-group raise, and nothing the run kept said who. The
    record does (`book_writer_took_over`, `lake_writer_took_over`); the old
    members' logs are gone with the rollout before `rollout_served` reads
    (the CTO's check of 2026-11-27)."""

    def served(self, bor_held=True, failing=False):
        """`rollout_served` of one rollout, the book's claim held or not:
        what it printed, the members' logs it kept, the figures, and the
        databases asked."""
        import contextlib
        import io
        kept, taken, printed = [], Taken(failing), io.StringIO()
        with Driven(), \
                mock.patch.object(run, "claim", lambda s, failure, component, *_: bor_held or component != "bor"), \
                mock.patch.object(run, "store_databases", lambda store: [(0, "db-0"), (1, "db-1")]), \
                mock.patch.object(run, "psql", taken), \
                mock.patch.object(run, "keep_store_logs", kept.append), \
                contextlib.redirect_stdout(printed):
            run.rollout_served(Checks(), "ha-groups-raised", 1_000, 2, False)
            figures = open(run.FIGURES).read() if os.path.exists(run.FIGURES) else ""
        return printed.getvalue(), kept, figures, taken.asked

    def test_a_failed_rollout_claim_prints_every_takeover_since_it_began_in_every_database(self):
        said, kept, _, asked = self.served(bor_held=False)
        for row in Taken.ROWS.values():
            for took in row.split("|", 1)[1].split("; "):
                if took:
                    self.assertIn(took, said)
        self.assertIn("the book's takeovers in database 1", said)
        self.assertIn("the lake's takeovers in database 0 (epoch, member, seconds from the rollout's start, why): "
                      "none", said)
        self.assertTrue(all("at_ns >= 1000000000" in sql for sql, _ in asked), asked)

    def test_a_failed_rollout_claim_keeps_the_surviving_members_logs(self):
        _, kept, _, _ = self.served(bor_held=False)
        self.assertEqual(kept, ["rollout-ha-groups-raised: bor past its bound"])

    def test_the_takeover_count_is_printed_and_a_figure_on_every_run(self):
        said, kept, figures, _ = self.served(bor_held=True)
        self.assertIn("the book's takeovers since the rollout began: 3, over 2 database(s)", said)
        self.assertIn("the lake's takeovers since the rollout began: 1, over 2 database(s)", said)
        self.assertIn('"took_over": 3', figures)
        self.assertNotIn("takeovers in database", said, "the rows printed only for a claim missed")
        self.assertEqual(kept, [])

    def test_a_takeover_read_that_fails_is_said_and_never_ends_the_run(self):
        said, kept, _, _ = self.served(bor_held=False, failing=True)
        self.assertIn("the book's takeovers since the rollout began were not read: psql: no answer", said)
        self.assertEqual(kept, ["rollout-ha-groups-raised: bor past its bound"])


class Following:
    """`follow_logs_of` stood in for: each pod's follower writes its lines
    and ends at once (its pod gone), runs past its bound, or runs until it
    is killed."""

    def __init__(self, ends="at once"):
        self.ends, self.started, self.killed = ends, [], []

    def __call__(self, name, sink):
        sink.write(f"{name} said its last lines\n".encode())
        sink.flush()
        self.started.append(name)
        return Follower(self, name)


class Follower:
    def __init__(self, following, name):
        self.following, self.name, self.returncode = following, name, None
        self.gone = threading.Event()

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        import subprocess
        if self.gone.is_set():
            return self.returncode
        if self.following.ends == "at once":
            self.returncode = 0
            return 0
        if self.following.ends == "past its bound":
            raise subprocess.TimeoutExpired("kubectl", timeout)
        self.gone.wait()
        return self.returncode

    def kill(self):
        self.returncode = -9
        self.following.killed.append(self.name)
        self.gone.set()


class OldMembersFollowed(unittest.TestCase):
    """The same run: an upgrade that changes a count rolls the old members
    out, and their logs with them, before anything reads after it. Each
    member listed at its start is followed until its pod ends."""

    def followed(self, then, ends="at once"):
        """`then()` with kubectl and the followers stood in for: the
        followers, and the followed logs' file once every one has ended."""
        following = Following(ends)
        with Driven(), mock.patch.object(run, "kubectl", Members()), \
                mock.patch.object(run, "follow_logs_of", following), \
                mock.patch.object(run, "FOLLOWERS", []):
            then()
            if ends == "never":
                happened = run.happens(lambda: len(following.started) == len(Members.MEMBERS), 10, every=0.01)
                self.assertTrue(happened, following.started)
            run.stop_following()
            said = open(run.FOLLOWED_LOGS).read() if os.path.exists(run.FOLLOWED_LOGS) else ""
        return following, said

    def test_only_an_upgrade_that_changes_a_count_is_followed(self):
        for sets in (["lake.writerGroups=2", "bor.writerGroups=2"], ["lake.databases=2"], ["bor.partitions=4"]):
            self.assertTrue(run.changes_a_count(sets), sets)
        self.assertFalse(run.changes_a_count([f"lake.scrub.intervalDays={run.SCRUB_DAYS}"]))

    def test_each_member_is_followed_from_before_the_upgrade_until_its_pod_ends(self):
        order = []

        def upgraded():
            with mock.patch.object(run, "keep_store_logs", lambda when: order.append("kept")), \
                    mock.patch.object(run, "upgrade", lambda *sets: order.append(("upgraded", len(run.FOLLOWERS)))):
                run.upgrade_kept("lake.databases=2", "bor.databases=2")
        following, said = self.followed(upgraded)
        self.assertEqual([step if step == "kept" else step[0] for step in order], ["kept", "upgraded"], order)
        self.assertGreaterEqual(order[1][1], len(Members.MEMBERS), "each followed before the upgrade began")
        for member in Members.MEMBERS:
            self.assertIn(f"{member} said its last lines", said)
            self.assertIn(f"{member}, followed from", said)
        self.assertIn("(its follower ended, status 0)", said)
        self.assertIn("the upgrade to lake.databases=2 bor.databases=2", said)
        self.assertTrue(run.FOLLOWED_LOGS.startswith(".e2e-"), "the job's failure upload keeps .e2e-*.log")

    def test_a_writer_group_raise_is_followed_before_its_upgrade_and_a_scrub_change_is_not(self):
        for sets, follows in ((("lake.writerGroups=2", "bor.writerGroups=2"), True),
                              ((f"lake.scrub.intervalDays={run.SCRUB_DAYS}",), False)):
            order = []
            with mock.patch.object(run, "record_now", lambda: {}), \
                    mock.patch.object(run, "follow_store_logs", lambda when: order.append("followed")), \
                    mock.patch.object(run, "upgrade", lambda *sets: order.append("upgraded") or
                                      __import__("subprocess").CompletedProcess(sets, 1, b"", b"refused")):
                self.assertFalse(run.groups_upgraded(Checks(), "a raise: two groups", 2, False, *sets))
            self.assertEqual(order, ["followed", "upgraded"] if follows else ["upgraded"], sets)

    def test_a_follower_past_its_bound_is_ended_and_its_logs_kept(self):
        following, said = self.followed(lambda: run.follow_store_logs("a raise"), ends="past its bound")
        self.assertEqual(sorted(following.killed), sorted(Members.MEMBERS))
        self.assertIn(f"(its bound of {run.FOLLOW_SECONDS} s)", said)
        self.assertIn("pod/bor-group-1-0 said its last lines", said)

    def test_a_follower_still_running_at_the_runs_end_is_ended_and_its_logs_kept(self):
        following, said = self.followed(lambda: run.follow_store_logs("a raise"), ends="never")
        self.assertEqual(sorted(following.killed), sorted(Members.MEMBERS))
        self.assertIn("(its follower ended, status -9)", said)
        for member in Members.MEMBERS:
            self.assertIn(f"{member} said its last lines", said)

    def test_members_not_listed_are_said_in_the_file(self):
        with Driven():
            self.assertEqual(run.follow_store_logs("a raise"), 0)
            said = open(run.FOLLOWED_LOGS).read()
        self.assertIn("a raise: the members were not listed", said)
        self.assertIn("no cluster in the self-test", said)


# The broker, disk, node and upgrade cases, run from here as before.
from self_test_cluster import (  # noqa: E402,F401
    BrokerRolledLate,
    NoLossAllowed,
    BrokerCrashLoop,
    BrokerDiskFull,
    BrokerDiskFullAsserted,
    GapNotices,
    ArchiveClaim,
    ImagesOnEveryNode,
    HookPodNeverRan,
    RolledBackBroker,
    RolledBackBrokerLooks,
    RolledBackBrokerSecondRound,
    RolledBackAcrossNatsStep,
)


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
