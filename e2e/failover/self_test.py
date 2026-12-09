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
import sys
import threading
import time
import unittest
from unittest import mock

os.environ.setdefault("E2E_IMAGE", "self-test")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# Appended: e2e/cluster holds a run.py of its own, which runs as it is imported.
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "cluster"))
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


class Checks:
    """The run's summary, as a move's checks are said to it."""

    def __init__(self):
        self.said = []
        self.notes = []

    def check(self, ok, what):
        self.said.append((bool(ok), what))
        return ok

    def note(self, what):
        self.notes.append(what)

    def the_same(self):
        """Whether the move's "reads the same after it" held, and its words."""
        return next((ok, what) for ok, what in self.said if "reads the same after it" in what)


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


class Unanswered:
    """kubectl with no cluster behind it: every call refused."""

    def __call__(self, *args, input=None, check=True, quiet=False):
        import subprocess
        return subprocess.CompletedProcess(args, 1, b"", b"no cluster in the self-test")


class Driven:
    """The driver's scratch as `driver_lines` reads it: its writes' times
    (`TOOK <kind> <answered ms> <ms taken>`) and its refusals (`REFUSED
    <kind> <id> <refused ms> <ms taken> <words>`), and the run's clock and
    files stood in for, in a directory of its own."""

    def __init__(self, took=(), refused=()):
        self.lines = {"/tmp/took": [line.split() for line in took],
                      "/tmp/refused": [line.split() for line in refused]}

    def __enter__(self):
        import contextlib
        import tempfile
        self.stack = contextlib.ExitStack()
        here = self.stack.enter_context(tempfile.TemporaryDirectory())
        was = os.getcwd()
        os.chdir(here)
        self.stack.callback(os.chdir, was)
        for patch in (mock.patch.object(run, "driver_lines", lambda path: self.lines.get(path, [])),
                      mock.patch.object(run.time, "sleep", lambda _: None),
                      mock.patch.object(run, "claim", lambda *_: None),
                      # No cluster is ever asked: a refusal keeps the
                      # members' logs, by kubectl, which answers nothing.
                      mock.patch.object(run, "kubectl", Unanswered()),
                      mock.patch.object(run, "STORE_LOGS_KEPT", set())):
            self.stack.enter_context(patch)
        return self

    def __exit__(self, *_):
        self.stack.close()


def held(window, took, refused):
    """`window_held` over one window (began, ended ms), the driver's lines
    given: whether its "no write refused" held, and its words."""
    said = Checks()
    with Driven(took, refused):
        run.window_held(said, "a move", *window)
    return next((ok, what) for ok, what in said.said if "no write refused" in what)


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


class Roll:
    """kubectl as `jetstream_rolled` calls it: the broker's roll outlives
    its first `rollout status` (exit 1) and finishes on the next; its
    servers' previous containers have logs. Every call is recorded."""

    def __init__(self):
        self.calls, self.statuses = [], 0

    def __call__(self, *args, input=None, check=True, quiet=False):
        import json
        import subprocess
        self.calls.append(" ".join(args))
        said, code = "", 0
        if args[:2] == ("rollout", "status") and args[2].startswith("statefulset/"):
            self.statuses += 1
            code = 1 if self.statuses == 1 else 0
        elif args[:2] == ("rollout", "status") or args[:2] == ("rollout", "restart"):
            pass
        elif args[:2] == ("get", "pods") and "meridian.dev/component=broker" in args[3]:
            said = json.dumps({"items": [{"metadata": {"name": f"{run.FULL}-broker-{i}"}} for i in range(3)]})
        elif args[:2] == ("get", "pods"):
            said = json.dumps({"items": []})
        elif args[0] == "get" and args[1].startswith("statefulset/"):
            said = json.dumps({"spec": {"replicas": 3}, "status": {
                "readyReplicas": 3, "updatedReplicas": 3, "currentRevision": "b", "updateRevision": "b"}})
        elif args[0] == "logs" and "--previous" in args:
            said = "[1] JetStream cluster not current with the meta leader\n"
        else:
            raise AssertionError(f"kubectl {' '.join(args)} was not expected")
        return subprocess.CompletedProcess(args, code, said.encode(), b"")


class BrokerRolledLate(unittest.TestCase):
    """PR #147's scaled run: the broker's roll outlived its 300 s, the run
    went straight on to the shard section, and the servers' previous logs
    were lost. Now the check fails, then each server's previous lines and
    health are printed and the run waits for the set rolled and ready
    before anything after it."""

    def test_a_roll_past_its_wait_fails_then_says_why_and_waits_for_it_rolled_and_ready(self):
        roll, checks = Roll(), Checks()
        asked = []
        with mock.patch.object(run, "kubectl", roll), \
                mock.patch.object(run, "monitored", lambda server, paths: asked.append(server) or {
                    "/healthz": (503, '{"status":"unavailable"}')}), \
                mock.patch.object(run.time, "sleep", lambda _: None):
            run.jetstream_rolled(checks)
        self.assertIn((False, "broker: its servers restarted one at a time"), checks.said)
        previous = [c for c in roll.calls if c.startswith("logs ") and "--previous" in c]
        self.assertEqual(len(previous), 3)
        self.assertEqual(len(asked), 3)
        statuses = [i for i, c in enumerate(roll.calls) if c.startswith("rollout status statefulset/")]
        self.assertEqual(len(statuses), 2)
        ready = max(i for i, c in enumerate(roll.calls) if c.startswith("get statefulset/"))
        analytics = roll.calls.index(f"rollout restart deployment/{run.FULL}-analytics-coordinator")
        self.assertLess(statuses[1], analytics)
        self.assertLess(ready, analytics)


class NoLossAllowed(unittest.TestCase):
    """Roadmap v31a item 10: the ha whole-run check passed a lake row lost
    after it was acknowledged, as a note (`lake_may_lose`, fault 7). No
    caller may allow loss now: in every profile a lost acknowledged row
    fails the check and names the row."""

    def lost(self, lake_lost):
        return {"book": {"acknowledged": 3, "lost": [], "lost_s": 0, "by_database": {"each": [3], "none": 0}},
                "lake": {"acknowledged": 5, "lost": lake_lost, "lost_s": 0.4,
                         "by_database": {"each": [5 - len(lake_lost)], "none": len(lake_lost)}}}

    def test_no_caller_can_allow_the_lake_to_lose(self):
        import inspect
        self.assertNotIn("lake_may_lose", inspect.signature(run.driver_rpo_held).parameters)

    def test_a_lake_row_lost_in_the_ha_whole_run_fails_and_is_named(self):
        for profile in ("ha", "tolerant"):
            checks = Checks()
            with mock.patch.object(run, "PROFILE", profile):
                run.driver_rpo_held(checks, "the whole run", rpo=self.lost(["price 7"]))
            failed = [what for ok, what in checks.said if not ok]
            self.assertEqual(len(failed), 1, (profile, checks.said))
            self.assertIn("every price the lake acknowledged is in it (1 lost: price 7", failed[0])


class Broker:
    """The broker's one server as the crash loop sees it: each crash
    restarts it; `back` says, by crash, whether the stores answer again."""

    def __init__(self, back=lambda n: True, history=""):
        self.crashes, self.back, self.history, self.rpo = 0, back, history, []
        self.claims = []

    def patched(self):
        return [
            mock.patch.object(run, "pods", lambda component: [
                {"metadata": {"name": f"{run.FULL}-broker-0"},
                 "status": {"conditions": [{"type": "Ready", "status": "True"}]}}]),
            mock.patch.object(run, "crash", self.crash),
            mock.patch.object(run, "restarts", lambda pod: self.crashes),
            mock.patch.object(run, "answering", lambda component: {"answers": {"ok": True}}
                              if self.back(self.crashes) else None),
            mock.patch.object(run, "acked_since", lambda began_ms: self.back(self.crashes)),
            mock.patch.object(run, "members_settled", lambda component: True),
            mock.patch.object(run, "driver_rpo_held", lambda s, after: self.rpo.append(after)),
            mock.patch.object(run, "driver_file", lambda instance, path: self.history),
            mock.patch.object(run, "claim", lambda s, *said: self.claims.append(said)),
            mock.patch.object(run, "DRIVEN", True),
            mock.patch.object(run.time, "sleep", lambda _: None),
        ]

    def crash(self, pod, component):
        assert component == "broker", component
        self.crashes += 1

    def loop(self, checks):
        patches = self.patched()
        for patch in patches:
            patch.start()
        try:
            run.FAILURES["broker-crash-loop"](checks)
        finally:
            for patch in reversed(patches):
                patch.stop()


class BrokerCrashLoop(unittest.TestCase):
    """Roadmap v31a item 6a: the broker's server crashed five times in a
    row, a NIGHT class (failover-repeat, by hand) and no profile's
    default. Each crash held to the tolerant broker bound, 60 s, and then
    no acknowledged write lost and none doubled."""

    def test_a_night_class_in_no_profiles_default(self):
        self.assertIn("broker-crash-loop", run.FAILURES)
        for profile, failures in run.DEFAULT_FAILURES.items():
            self.assertNotIn("broker-crash-loop", failures, profile)
        self.assertIn("broker-crash-loop", run.RPO_IN_CLASS)

    def test_five_crashes_each_back_within_60_s_none_lost_none_doubled(self):
        broker, checks = Broker(history='{:type :ok, :f :txn, :value [[:r "book/ACC-DRIVE-1" [1 2 3]]]}\n'), Checks()
        broker.loop(checks)
        self.assertEqual(broker.crashes, 5)
        self.assertEqual(broker.rpo, [f"broker-crash-loop: crash {n} of 5" for n in range(1, 6)])
        self.assertTrue(all(ok for ok, _ in checks.said), checks.said)
        for n in range(1, 6):
            self.assertTrue(any(f"crash {n} of 5" in what and "within 60s" in what for _, what in checks.said),
                            (n, checks.said))

    def test_a_crash_not_back_within_60_s_fails_naming_it_and_ends_the_loop(self):
        broker, checks = Broker(back=lambda n: n < 4), Checks()
        with mock.patch.object(run, "happens", lambda ready, seconds, every=2.0: ready()):
            broker.loop(checks)
        self.assertEqual(broker.crashes, 4)
        failed = [what for ok, what in checks.said if not ok]
        self.assertEqual(len(failed), 1, checks.said)
        self.assertIn("broker-crash-loop: crash 4 of 5", failed[0])
        self.assertIn("within 60s", failed[0])

    def test_a_crash_not_back_within_60_s_is_claimed_as_not_held(self):
        """The 4b-restarts review, finding 6: the crash that missed its
        bound left no figure, so the ledger held only the crashes that made
        it. It is claimed too: past its bound, and said not recovered."""
        broker, checks, now = Broker(back=lambda n: n < 4), Checks(), [1000.0]

        def happens(ready, seconds, every=2.0):
            # Given up only once the whole wait has passed.
            if not ready():
                now[0] += seconds + 0.5
                return False
            return True
        with mock.patch.object(run, "happens", happens), mock.patch.object(run.time, "time", lambda: now[0]):
            broker.loop(checks)
        self.assertEqual([said[4]["crash"] for said in broker.claims], [1, 2, 3, 4], broker.claims)
        failure, component, seconds, bound, extra = broker.claims[-1]
        self.assertEqual((failure, component, bound), ("broker-crash-loop", "bor", 60))
        self.assertGreater(seconds, bound)
        self.assertIs(extra["recovered"], False)
        self.assertTrue(all("recovered" not in said[4] for said in broker.claims[:-1]), broker.claims)

    def test_an_order_read_twice_in_its_account_fails_naming_it(self):
        history = ('{:type :ok, :f :txn, :value [[:r "book/ACC-DRIVE-1" [1 2 2 3]]], :process 0}\n'
                   '{:type :ok, :f :txn, :value [[:r "book/ACC-DRIVE-2" [4 5]]], :process 0}\n'
                   '{:type :invoke, :f :txn, :value [[:r "book/ACC-DRIVE-3" nil]], :process 0}\n')
        self.assertEqual(run.doubled(history), ["book/ACC-DRIVE-1: 2"])
        broker, checks = Broker(history=history), Checks()
        broker.loop(checks)
        failed = [what for ok, what in checks.said if not ok]
        self.assertEqual(len(failed), 5, checks.said)
        self.assertIn("book/ACC-DRIVE-1: 2", failed[0])


class BrokerDiskFull(unittest.TestCase):
    """Fault 1 (ruled 2026-11-27): the broker's disk full, every JetStream
    server's store on one bounded filesystem, a NIGHT class in ha alone
    (failover-repeat, by hand) and no profile's default."""

    def test_a_night_class_in_no_profiles_default(self):
        self.assertIn("broker-disk-full", run.FAILURES)
        for profile, failures in run.DEFAULT_FAILURES.items():
            self.assertNotIn("broker-disk-full", failures, profile)
        self.assertIn("broker-disk-full", run.RPO_IN_CLASS)

    def test_asked_for_by_name_in_ha_alone(self):
        for profile, failure, asked in (("ha", "broker-disk-full", True), ("ha", "zone,broker-disk-full", True),
                                        ("ha", "", False), ("ha", "write-ahead-bound", False),
                                        ("tolerant", "broker-disk-full", False)):
            with mock.patch.object(run, "PROFILE", profile), mock.patch.dict(os.environ, {"FAILURE": failure}):
                self.assertIs(run.broker_disk_asked(), asked, (profile, failure))

    def mounted(self, said, total=1_000_000):
        checks = Checks()
        with mock.patch.object(run, "jetstream_servers", lambda: list(said)), \
                mock.patch.object(run, "disk_of", lambda pod: said[pod]), \
                mock.patch.object(run, "host_disk", lambda: (total, total // 2)):
            run.broker_disk_mounted(checks)
        return [(ok, what) for ok, what in checks.said if "stores on the bounded filesystem" in what]

    def test_every_server_s_store_on_the_bounded_filesystem_holds(self):
        said = {f"js-{n}": (1_000_000, 400_000, "/dev/loop3") for n in range(3)}
        self.assertEqual([ok for ok, _ in self.mounted(said)], [True])

    def test_a_server_s_store_on_another_filesystem_fails(self):
        said = {"js-0": (1_000_000, 1, "/dev/loop3"), "js-1": (1_000_000, 1, "/dev/loop3"),
                "js-2": (72_000_000_000, 1, "overlay")}
        self.assertEqual([ok for ok, _ in self.mounted(said)], [False])
        said["js-2"] = None
        self.assertEqual([ok for ok, _ in self.mounted(said)], [False])

    def test_fewer_than_three_servers_fails(self):
        said = {f"js-{n}": (1_000_000, 1, "/dev/loop3") for n in range(2)}
        self.assertEqual([ok for ok, _ in self.mounted(said)], [False])

    def test_each_server_s_volume_bound_ahead_to_its_claim_on_the_filesystem(self):
        import json
        import tempfile
        applied = []
        with tempfile.TemporaryDirectory() as disk, mock.patch.object(run, "BROKER_DISK", disk), \
                mock.patch.object(run, "SHAPE", "ha"), \
                mock.patch.object(run, "run", lambda *command, input=None, **_: applied.append((command, input))):
            run.broker_disk_volumes(3)
            for n in range(3):
                self.assertEqual(os.stat(os.path.join(disk, f"jetstream-{n}")).st_mode & 0o777, 0o777)
        (command, body), = applied
        self.assertEqual(command, ("kubectl", "apply", "-f", "-"))
        volumes = json.loads(body)["items"]
        self.assertEqual([v["spec"]["claimRef"]["name"] for v in volumes],
                         [f"jetstream-{run.FULL}-broker-jetstream-{n}" for n in range(3)])
        self.assertTrue(all(v["spec"]["storageClassName"] == run.BROKER_DISK_CLASS for v in volumes))
        self.assertTrue(all(v["spec"]["hostPath"]["path"].startswith(disk) for v in volumes))


class DiskFull:
    """The class's world, its clock stood in for: the broker refuses a
    price `refused_after` s into the fault, the notice is filed
    `notice_after` s after the first refusal (None: never), the lake
    acknowledges again `back_after` s after the room is given (None:
    never); the prices lost, the gaps and what the broker said given."""

    def __init__(self, refused_after=4, notice_after=50, back_after=20, lost=(), gaps=(), said=None,
                 made_again=False, raise_in_fill=False):
        self.now = [1_000_000.0]
        self.refused_after, self.notice_after, self.back_after = refused_after, notice_after, back_after
        self.lost, self.gaps, self.said, self.made_again = list(lost), list(gaps), said or {}, made_again
        self.raise_in_fill, self.rooms, self.claims = raise_in_fill, 0, []
        self.start = self.now[0]

    def refused(self, began_ms):
        at = self.start + self.refused_after
        return [(int(at * 1000), "UNAVAILABLE: no space")] if self.now[0] >= at else []

    def notices(self, since_ns):
        if self.notice_after is None:
            return []
        at = self.start + self.refused_after + self.notice_after
        return [int(at * 1e9)] if self.now[0] >= at else []

    def acked_after(self, at_ms):
        if self.back_after is None or self.room_at is None:
            return None
        at = self.room_at + self.back_after
        return int(at * 1000) if self.now[0] >= at else None

    def fill(self):
        if self.raise_in_fill:
            raise SystemExit("kubectl exec failed")
        return 1 << 30

    def give_room(self):
        self.rooms += 1
        self.room_at = self.now[0]

    def run(self):
        self.room_at = None
        checks = Checks()
        acked = {f"price {n}": int((self.start + n) * 1000) for n in range(1, 30)}
        patches = [
            mock.patch.object(run, "PROFILE", "ha"), mock.patch.object(run, "BROKER_DISK", "/disk"),
            mock.patch.object(run, "DRIVEN", True),
            mock.patch.object(run, "broker_disk_mounted", lambda s: True),
            mock.patch.object(run, "wait_for", lambda *a, **k: None),
            mock.patch.object(run, "fill_disk", self.fill), mock.patch.object(run, "give_room", self.give_room),
            mock.patch.object(run, "host_disk", lambda: (1 << 30, 0)),
            mock.patch.object(run, "prices_refused", self.refused),
            mock.patch.object(run, "refused_notices", self.notices),
            mock.patch.object(run, "price_acked_after", self.acked_after),
            mock.patch.object(run, "store_logs_at_first_refusal", lambda *a: None),
            mock.patch.object(run, "broker_disk_said", lambda began: self.said),
            mock.patch.object(run, "lake_said_since", lambda began: {
                "lake-0": run.MADE_AGAIN if self.made_again else ""}),
            mock.patch.object(run, "gap_windows", lambda dataset, since: self.gaps),
            mock.patch.object(run, "gaps_found_in", lambda dataset, since: {}),
            mock.patch.object(run, "store_rpo", lambda: {"book": {"lost": []}, "lake": {"lost": self.lost}}),
            mock.patch.object(run, "driver_acked", lambda: {"price": acked}),
            mock.patch.object(run, "claim", lambda s, *said: self.claims.append(said)),
            mock.patch.object(run, "figure", lambda *a, **k: None),
            mock.patch.object(run.time, "time", lambda: self.now[0]),
            mock.patch.object(run.time, "sleep", lambda seconds: self.now.__setitem__(0, self.now[0] + seconds)),
        ]
        for patch in patches:
            patch.start()
        try:
            run.FAILURES["broker-disk-full"](checks)
        except SystemExit:
            pass
        finally:
            for patch in reversed(patches):
                patch.stop()
        return checks

    def failed(self, checks):
        return [what for ok, what in checks.said if not ok]


class BrokerDiskFullAsserted(unittest.TestCase):
    """The class's assertions (the spec's row, its bounds candidates): the
    standing notice within 2 minutes of the first refusal, the lake's
    writes acknowledged again within 2 minutes of the room given back, no
    acknowledged price missing outside a marked gap, and a stream deleted
    as orphaned coming out as a gap."""

    def test_all_held_is_green_and_the_room_given_back_once(self):
        world = DiskFull()
        checks = world.run()
        self.assertEqual(world.failed(checks), [])
        self.assertEqual(world.rooms, 1)
        (failure, component, seconds, bound, extra), = world.claims
        self.assertEqual((failure, component, bound), ("broker-disk-full", "lake", 120))
        self.assertLessEqual(seconds, 120)
        self.assertGreaterEqual(extra["held_s"], 90)

    def test_no_notice_fails_naming_its_bound(self):
        world = DiskFull(notice_after=None)
        failed = world.failed(world.run())
        self.assertEqual(len(failed), 1, failed)
        self.assertIn("the standing notice (component-write-ahead-refused) within 120s", failed[0])
        self.assertIn("none within", failed[0])

    def test_a_late_notice_fails_and_says_how_late(self):
        failed = DiskFull(notice_after=150).failed(DiskFull(notice_after=150).run())
        self.assertEqual(len(failed), 1, failed)
        self.assertRegex(failed[0], r"\(15\d(\.\d)?s\)")

    def test_writes_never_acknowledged_again_are_claimed_past_the_bound(self):
        world = DiskFull(back_after=None)
        world.run()
        (_, _, seconds, bound, extra), = world.claims
        self.assertGreater(seconds, bound)
        self.assertIs(extra["acknowledged_again"], False)

    def test_how_long_the_lake_took_to_acknowledge_again_is_said(self):
        world = DiskFull(back_after=211)
        checks = world.run()
        self.assertTrue(any("acknowledged a price again 21" in note and "after the room given back" in note
                            for note in checks.notes), checks.notes)

    def test_a_lost_price_inside_a_marked_gap_holds_and_outside_fails(self):
        # Acknowledged at the start + n s; the gap marks 20 s to 30 s in.
        gap = [(int((1_000_000 + 20) * 1e9), int((1_000_000 + 30) * 1e9))]
        inside = DiskFull(lost=["price 25"], gaps=gap)
        self.assertEqual(inside.failed(inside.run()), [])
        outside = DiskFull(lost=["price 5"], gaps=gap)
        failed = outside.failed(outside.run())
        self.assertEqual(len(failed), 1, failed)
        self.assertIn("1 of them in no gap: price 5", failed[0])

    def test_a_stream_deleted_as_orphaned_without_a_gap_fails(self):
        said = {"js-0": ["[WRN] Detected orphaned stream '$G > LAKE_WRITE_AHEAD', will cleanup"]}
        for world in (DiskFull(said=said), DiskFull(made_again=True)):
            failed = world.failed(world.run())
            self.assertEqual(len(failed), 1, failed)
            self.assertIn("deleted as orphaned", failed[0])
        held = DiskFull(said=said, gaps=[(1, 2)])
        self.assertEqual(held.failed(held.run()), [])

    def test_the_room_is_given_back_whatever_stops_the_fill(self):
        world = DiskFull(raise_in_fill=True)
        world.run()
        self.assertEqual(world.rooms, 1)

    def test_a_price_outside_every_gap_s_span_is_named(self):
        acked = {"a": 100_000, "b": 200_000}
        windows = [(99_000 * 10**6, 99_500 * 10**6)]
        self.assertEqual(run.outside_gaps(["a", "b"], acked, windows), ["b"])



class GapNotices(unittest.TestCase):
    """What core#160's PR CI 46136597669 (failover, ha) met: the dashboard's
    words for a gap not yet tied to a dataset became "GAP-…: rows held …", and
    `gap_notices` keyed that notice "GAP-…:", so the gap's notice was not found.
    A notice is keyed by its gap's ID however its words go on."""

    def test_each_notice_is_keyed_by_its_gaps_id_whatever_follows_it(self):
        said = ("GAP-01A: rows held in the lake's write-ahead stream from x to y (stream time) were lost.|10|local|alice\n"
                "GAP-01B in drive-data:drive, valid from x to y: unrecovered. Rows held …|20|local|alice")
        with mock.patch.object(run, "psql", lambda *a, **k: said):
            found = run.gap_notices()
        self.assertEqual(sorted(found), ["GAP-01A", "GAP-01B"])
        self.assertEqual(found["GAP-01A"], [(10, "local|alice")])


class ArchiveClaim(unittest.TestCase):
    """What core#209's PR CI 48154522731 (reconfigure) met: the WAL archive
    turned on for the first time on a claim whose volume was a hostPath
    directory, made by root and given no group, where the archive's
    container, the database's user, could not make its directory. The
    reconfigure run's claim is on a `local` volume, which takes the pod's
    group; the ha upgrade's, where the published chart's root archive makes
    the directory first, stays a hostPath volume."""

    def test_the_reconfigure_runs_archive_claim_is_on_a_volume_that_takes_the_group(self):
        hostpath = run.shared_volume("v", "c", "/shared/ns", False)["spec"]
        local = run.shared_volume("v", "c", "/shared/ns", True)["spec"]
        self.assertEqual(hostpath["hostPath"], {"path": "/shared/ns", "type": "DirectoryOrCreate"})
        self.assertNotIn("local", hostpath)
        self.assertEqual(local["local"], {"path": "/shared/ns"})
        self.assertNotIn("hostPath", local)
        self.assertIn("nodeAffinity", local)
        made = []
        with mock.patch.object(run, "SHARED_PATH", "/shared"), \
                mock.patch.object(run, "server_node", lambda: "node-0"), \
                mock.patch.object(run, "run", lambda *a, **k: made.append(("run", a))), \
                mock.patch.object(run, "kubectl", lambda *a, **k: made.append(
                    ("kubectl", a, json.loads(k["input"]) if k.get("input") else None))):
            run.shared_claim(run.RESTORE_CLAIM, takes_group=True)
            taken = [m[2]["spec"] for m in made if m[0] == "kubectl" and m[2] and m[2]["kind"] == "PersistentVolume"]
            self.assertIn(("run", ("docker", "exec", "node-0", "mkdir", "-p", f"/shared/{run.NAMESPACE}")), made)
            self.assertIn("local", taken[0])
            made.clear()
            run.shared_claim(run.UPGRADE_CLAIM)
            taken = [m[2]["spec"] for m in made if m[0] == "kubectl" and m[2] and m[2]["kind"] == "PersistentVolume"]
            self.assertIn("hostPath", taken[0])
            self.assertFalse([m for m in made if m[0] == "run"])


class RolledBackBroker(unittest.TestCase):
    """What core#209's PR CI 48154522731 (upgrade, ha) met: a rollback across
    the broker's change of user replaced server 2 alone, which ran as root
    and never turned Ready, and servers 0 and 1 went on serving the
    write-ahead stream, from 256 to 506. The run held "no broker server
    serves the stream" and failed on what the deployment does."""

    SERVERS = [f"fo-meridian-runtime-broker-jetstream-{n}" for n in range(3)]
    # What /jsz said of the stream while rolled back, as the run printed it.
    ROLLED_BACK = {SERVERS[1]: (1, 506, 506), SERVERS[0]: (1, 506, 506)}
    # And after the second upgrade.
    UPGRADED_AGAIN = {SERVERS[1]: (1, 616, 616), SERVERS[0]: (1, 616, 616), SERVERS[2]: (1, 617, 617)}

    def test_the_first_form_fails_on_what_the_run_met(self):
        served = {k: v for k, v in self.ROLLED_BACK.items() if v}
        self.assertTrue(served, "'no broker server serves the stream' held, on a state where two did")

    def test_the_replaced_server_serves_nothing_and_the_others_hold_to_the_mark(self):
        self.assertFalse(any(self.ROLLED_BACK.get(self.SERVERS[2], ())))
        self.assertTrue(run.holds_to(self.ROLLED_BACK, self.SERVERS[:2], 1, 256))

    def test_a_server_that_says_nothing_or_misses_a_message_does_not_hold(self):
        self.assertFalse(run.holds_to(self.ROLLED_BACK, self.SERVERS, 1, 256), "server 2 says nothing")
        self.assertFalse(run.holds_to({self.SERVERS[0]: (1, 506, 505)}, self.SERVERS[:1], 1, 256), "one missing")
        self.assertFalse(run.holds_to({self.SERVERS[0]: (1, 200, 200)}, self.SERVERS[:1], 1, 256), "short of the mark")
        self.assertFalse(run.holds_to({self.SERVERS[0]: (9, 506, 498)}, self.SERVERS[:1], 1, 256), "its first gone")

    def test_upgraded_again_every_server_holds_to_the_second_mark(self):
        self.assertTrue(run.holds_to(self.UPGRADED_AGAIN, self.SERVERS, 1, 506))
        self.assertFalse(run.holds_to(self.UPGRADED_AGAIN, self.SERVERS, 1, 617), "a mark two servers are short of")

    def test_settled_but_the_broker_never_asks_for_its_servers(self):
        member = {"metadata": {"name": "m", "labels": {}},
                  "status": {"conditions": [{"type": "Ready", "status": "True"}]}}

        def pods(component):
            if component == "broker":
                raise AssertionError("the broker's servers were asked for")
            return [member] * (run.database_members() if component == "database" else 2)
        with mock.patch.object(run, "all_ready", lambda: True), \
                mock.patch.object(run, "members_settled", lambda component: True), \
                mock.patch.object(run, "pods", pods):
            self.assertEqual(run.unsettled(broker=False), "")
            self.assertTrue(run.settled_everywhere(broker=False))
            with self.assertRaises(AssertionError):
                run.unsettled()


class RolledBackBrokerLooks(unittest.TestCase):
    """The read-only review of core#209's second round, before its PR CI:
    what the looks at the broker's stopped rollout would have met on a
    deployment doing what it should, and what they passed without reading.

    - The replaced server's pod is made after everything else has settled:
      the first look met it Pending, or not there (R2).
    - The published chart's startup probe ends its container 180 s after
      each start, and an exec in a container the kubelet has not started
      again reads "unread" (R1).
    - A server whose monitoring port gave no answer was taken as one that
      says it holds no stream (R3).
    - A mark no server answered for is 0, which every stream reaches (R4)."""

    SERVERS = RolledBackBroker.SERVERS
    WAS = dict(zip(SERVERS, ("uid-0", "uid-1", "uid-2")))
    STUCK = {"status": {"updatedReplicas": 1, "currentRevision": "a", "updateRevision": "b"}}
    USERS = {SERVERS[0]: "10001", SERVERS[1]: "10001", SERVERS[2]: "0"}
    HELD = {SERVERS[0]: (1, 506, 506), SERVERS[1]: (1, 506, 506), SERVERS[2]: (0, 0, 0)}

    @staticmethod
    def pod(name, uid, revision="a", ready=True, phase="Running", restarts=0, state=None):
        return {"metadata": {"name": name, "uid": uid, "labels": {"controller-revision-hash": revision}},
                "status": {"phase": phase, "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                           "containerStatuses": [{"name": "broker", "restartCount": restarts,
                                                  "state": state or {"running": {}}}]}}

    def stage(self, two="stuck", users=None, held=None):
        """The set and its servers at one read: server 2 `stuck` (replaced,
        as root, Running and never Ready), `pending`, `missing`, or
        `backoff` (its container ended, not yet started again)."""
        rest = [self.pod(name, self.WAS[name]) for name in self.SERVERS[:2]]
        last = {"stuck": self.pod(self.SERVERS[2], "uid-2-again", "b", ready=False),
                "pending": self.pod(self.SERVERS[2], "uid-2-again", "b", ready=False, phase="Pending"),
                "backoff": self.pod(self.SERVERS[2], "uid-2-again", "b", ready=False, restarts=1,
                                    state={"waiting": {"reason": "CrashLoopBackOff"}}),
                "missing": None}[two]
        unread = two != "stuck"
        return {"pods": rest + ([last] if last else []),
                "users": {**self.USERS, **({self.SERVERS[2]: "unread"} if unread else {}), **(users or {})},
                "held": {**self.HELD, **({self.SERVERS[2]: None} if unread else {}), **(held or {})}}

    def looked(self, stages, **limits):
        """broker_held_stopped over `stages`, one to each read of the set's
        pods and the last from then on, no second waited."""
        at = {"read": -1}

        def now():
            return stages[min(max(at["read"], 0), len(stages) - 1)]

        def servers():
            at["read"] += 1
            return now()["pods"]
        with mock.patch.object(run, "broker_set_servers", servers), \
                mock.patch.object(run, "said_in", lambda pod, *_: now()["users"].get(pod, "unread")), \
                mock.patch.object(run, "write_ahead_answered", lambda server: now()["held"].get(server)), \
                mock.patch.object(run, "out", lambda *_, **__: json.dumps(self.STUCK)), \
                mock.patch.object(run.time, "sleep", lambda _: None):
            return run.broker_held_stopped(self.WAS, self.SERVERS[2], self.SERVERS[:2], "10001", [(0.0, 0)],
                                           float("inf"), 256, **{"looks": 2, "apart": 0, **limits})

    def clean(self, found):
        self.assertEqual((found["not_stopped"], found["touched"], found["not_asked"], found["serving"],
                          found["not_holding"]), ([], [], [], {}, []), found)
        self.assertTrue(found["took_writes"])

    def test_a_rollout_stopped_at_one_server_holds_at_each_look(self):
        self.clean(self.looked([self.stage()]))

    def test_the_replaced_server_not_yet_made_is_waited_for_before_the_first_look(self):
        # R2. What the first look met with no wait before it:
        self.assertTrue(run.rollout.stopped_at(self.STUCK, None, self.WAS, None))
        self.assertTrue(run.rollout.stopped_at(self.STUCK, self.stage("pending")["pods"][2], self.WAS, "unread"))
        self.clean(self.looked([self.stage("missing"), self.stage("pending"), self.stage("pending"), self.stage()]))

    def test_a_rollout_that_never_stops_there_fails_every_look(self):
        found = self.looked([self.stage("pending")], within=0.05)
        self.assertEqual(len(found["not_stopped"]), 2, found)

    def test_a_container_between_two_runs_is_a_look_that_holds(self):
        # Stopped between two starts at some looks and running as root at
        # others: each is the rollout stopped there (PR CI 48178530238 met
        # the first), and no look waits for the container to run.
        found = self.looked([self.stage()] + [self.stage("backoff")] * 5 + [self.stage()])
        self.clean(found)
        self.assertTrue(found["between"], found)

    def test_a_container_started_again_under_a_look_is_a_look_that_holds(self):
        # Ended and started again between two reads, never seen waiting:
        # unread at the read it ended under, one start more at the next.
        under = self.stage(users={self.SERVERS[2]: "unread"}, held={self.SERVERS[2]: None})
        again = self.stage()
        again["pods"][2]["status"]["containerStatuses"][0]["restartCount"] = 1
        self.clean(self.looked([self.stage(), under, again]))

    def test_a_container_running_through_a_look_and_unread_is_not_asked_and_no_look_passes(self):
        # "Unread stays red": running through the whole look, started no
        # more often at its end than at its beginning, and no `id -u`.
        found = self.looked([self.stage(users={self.SERVERS[2]: "unread"})], within=0.05)
        self.assertEqual(found["not_asked"], [1, 2], found)
        self.assertEqual(len(found["not_stopped"]), 2, found)
        self.assertIn("runs as unread", found["not_stopped"][0])
        self.assertEqual(found["between"], [])

    def test_a_replaced_server_never_asked_is_not_one_that_says_it_holds_none(self):
        # R3. Its monitoring port unanswered at every look: the first form
        # passed on it, printing "it never said it".
        found = self.looked([self.stage(held={self.SERVERS[2]: None})])
        self.assertEqual((found["not_asked"], found["serving"]), ([1, 2], {}))
        found = self.looked([self.stage(held={self.SERVERS[2]: (1, 506, 506)})])
        self.assertEqual((found["not_asked"], found["serving"]), ([], {1: (1, 506, 506), 2: (1, 506, 506)}))
        self.assertEqual(self.looked([self.stage()])["not_asked"], [])

    def test_a_mark_is_what_two_servers_say_and_never_none(self):
        # R4. With no server answering the mark was 0, and every check
        # against it held:
        self.assertTrue(run.holds_to(self.HELD, self.SERVERS[:2], 1, 0))
        self.assertEqual(run.mark_of({}), 0)
        self.assertEqual(run.mark_of({self.SERVERS[0]: None, self.SERVERS[1]: None, self.SERVERS[2]: (0, 0, 0)}), 0)
        self.assertEqual(run.mark_of({self.SERVERS[0]: (1, 200, 200), self.SERVERS[1]: None}), 0, "one behind")
        self.assertEqual(run.mark_of(self.HELD), 506)
        with mock.patch.object(run, "jetstream_servers", lambda: self.SERVERS), \
                mock.patch.object(run, "write_ahead_answered", lambda server: None), \
                mock.patch.object(run.time, "sleep", lambda _: None):
            self.assertEqual(run.write_ahead_mark(seconds=0.05)[0], 0)
        answers = iter([None, None, None, (1, 256, 256), (1, 255, 255), (0, 0, 0)])
        with mock.patch.object(run, "jetstream_servers", lambda: self.SERVERS), \
                mock.patch.object(run, "write_ahead_answered", lambda server: next(answers)), \
                mock.patch.object(run.time, "sleep", lambda _: None):
            self.assertEqual(run.write_ahead_mark()[0], 256)

    def test_the_other_two_take_writes_only_where_each_is_past_the_mark(self):
        self.assertTrue(run.past_the_mark(self.HELD, self.SERVERS[:2], 256))
        self.assertFalse(run.past_the_mark(self.HELD, self.SERVERS[:2], 506))
        self.assertFalse(run.past_the_mark(self.HELD, self.SERVERS, 256), "server 2 holds none")
        self.assertFalse(run.past_the_mark({}, self.SERVERS[:2], 0))
        found = self.looked([self.stage(held={self.SERVERS[1]: (1, 256, 256)})])
        self.assertFalse(found["took_writes"])
        self.assertEqual(found["not_holding"], [])

    def test_what_one_server_answers_tells_not_asked_from_says_none(self):
        jsz = "/jsz?accounts=true&streams=true"
        stream = {"name": run.WRITE_AHEAD_STREAM, "state": {"first_seq": 1, "last_seq": 506, "messages": 506}}
        for answer, want in (((0, "its monitoring endpoint: no port-forward within 10 s"), None),
                             ((503, "{}"), None), ((200, "not json"), None), ((200, "[]"), None),
                             ((200, json.dumps({"disabled": True})), (0, 0, 0)),
                             ((200, json.dumps({"account_details": [{"stream_detail": [{"name": "OTHER"}]}]})),
                              (0, 0, 0)),
                             ((200, json.dumps({"account_details": [{"stream_detail": [stream]}]})), (1, 506, 506))):
            with mock.patch.object(run, "monitored", lambda server, paths, answer=answer: {jsz: answer}):
                self.assertEqual(run.write_ahead_answered("s"), want, answer)

    def test_a_servers_log_is_followed_through_each_run_of_its_container_none_twice(self):
        # R1. `kubectl logs` reads the container running now and the one
        # before it: followed, each run is kept as it is said. Here a
        # kubectl that answers as the API does: the first follow ends with
        # the container, and each later one says again the lines of the
        # second it is asked from.
        import tempfile
        runs = ["2026-12-08T20:53:01.5Z first start\n2026-12-08T20:53:02.25Z opened the store\n"
                "2026-12-08T20:53:02.750000001Z ended\n",
                "2026-12-08T20:53:02.25Z opened the store\n2026-12-08T20:53:02.750000001Z ended\n"
                "2026-12-08T20:56:12.1Z second start\n"]
        with tempfile.TemporaryDirectory() as work:
            for n, said in enumerate(runs):
                with open(os.path.join(work, f"run-{n}"), "w") as kept:
                    kept.write(said)
            fake = os.path.join(work, "kubectl")
            with open(fake, "w") as script:
                script.write(f"""#!/bin/sh
case " $* " in
  *" get pod "*) n=$(cat {work}/asked 2>/dev/null || echo 0); echo $((n + 1)) > {work}/asked
                 [ "$n" -ge 2 ] && printf uid-2-again; exit 0;;
  *" logs -f "*) n=$(cat {work}/followed 2>/dev/null || echo 0); echo $((n + 1)) > {work}/followed
                 echo "$*" >> {work}/asked-for; cat {work}/run-$n 2>/dev/null; exit 0;;
esac
""")
            os.chmod(fake, 0o755)
            into = os.path.join(work, "followed.log")
            with mock.patch.dict(os.environ, {"PATH": f"{work}{os.pathsep}{os.environ['PATH']}"}):
                log = run.ServerLog(self.SERVERS[2], "broker", "uid-2", into)
                log.thread.start()
                until = time.time() + 20
                while time.time() < until and "second start" not in (open(into).read() if os.path.exists(into) else ""):
                    time.sleep(0.1)
                log.stop()
            kept = open(into).read()
            asked_for = open(os.path.join(work, "asked-for")).read().splitlines()
        lines = [line for line in kept.splitlines() if not line.startswith("== ")]
        self.assertEqual(lines, ["2026-12-08T20:53:01.5Z first start", "2026-12-08T20:53:02.25Z opened the store",
                                 "2026-12-08T20:53:02.750000001Z ended", "2026-12-08T20:56:12.1Z second start"], kept)
        self.assertIn("--tail=-1", asked_for[0])
        self.assertIn("--since-time=2026-12-08T20:53:02.750000001Z", asked_for[1])
        self.assertEqual(sum(line.startswith(f"== {self.SERVERS[2]} (uid-2-again), broker, followed from")
                             for line in kept.splitlines()), 2, kept)


class RolledBackBrokerSecondRound(unittest.TestCase):
    """What core#209's PR CI 48178530238 (upgrade, ha) met, on a deployment
    doing what it should.

    - The replaced server stopped within a second of each of eight starts
      ("Can't start JetStream: storage directory not readable"),
      CrashLoopBackOff: never a container to ask, so every look read
      "runs as unread, not 0" and "not asked".
    - The stream's first message moved on at its age limit, 10 minutes
      after the stream was made: (106, 1218, 1113) at look 3 and (1251,
      2399, 1149) after the second upgrade, none missing, against "from 1"."""

    SERVERS = RolledBackBroker.SERVERS
    looks = RolledBackBrokerLooks

    def looping(self, held=None):
        """Each read of the set: server 2 replaced and stopped between two
        starts, restarted 7 times; the others as before."""
        stage = self.looks().stage("backoff", held=held)
        stage["pods"][2]["status"]["containerStatuses"][0]["restartCount"] = 7
        return stage

    def looked(self, stages, readings, max_age, mark, clock=None):
        asked = []
        at = {"read": -1}

        def now():
            return stages[min(max(at["read"], 0), len(stages) - 1)]

        def servers():
            at["read"] += 1
            return now()["pods"]

        def said_in(pod, *_):
            asked.append(pod)
            return now()["users"].get(pod, "unread")
        patches = [mock.patch.object(run, "broker_set_servers", servers), mock.patch.object(run, "said_in", said_in),
                   mock.patch.object(run, "write_ahead_answered", lambda server: now()["held"].get(server)),
                   mock.patch.object(run, "out", lambda *_, **__: json.dumps(self.looks.STUCK)),
                   mock.patch.object(run.time, "sleep", lambda _: None)]
        if clock:
            patches.append(mock.patch.object(run.time, "time", clock))
        for patch in patches:
            patch.start()
        try:
            return run.broker_held_stopped(self.looks.WAS, self.SERVERS[2], self.SERVERS[:2], "10001", readings,
                                           max_age, mark, looks=2, apart=0, within=0.05), asked
        finally:
            for patch in patches:
                patch.stop()

    def test_a_replaced_server_that_stops_at_each_start_is_the_rollout_stopped_and_serves_nothing(self):
        found, asked = self.looked([self.looping()], [(0.0, 0)], float("inf"), 256)
        self.assertEqual((found["not_stopped"], found["touched"], found["not_asked"], found["serving"],
                          found["not_holding"]), ([], [], [], {}, []), found)
        self.assertEqual(found["between"], [1, 2])
        self.assertTrue(found["took_writes"])
        self.assertNotIn(self.SERVERS[2], asked, "a stopped container was asked its user")

    def test_stopped_never_excuses_a_replaced_server_that_is_ready_or_not_replaced(self):
        ready = self.looping()
        ready["pods"][2]["status"]["conditions"] = [{"type": "Ready", "status": "True"}]
        found, _ = self.looked([ready], [(0.0, 0)], float("inf"), 256)
        self.assertEqual(len(found["not_stopped"]), 2, found)
        same = self.looping()
        same["pods"][2]["metadata"]["uid"] = self.looks.WAS[self.SERVERS[2]]
        found, _ = self.looked([same], [(0.0, 0)], float("inf"), 256)
        self.assertEqual(len(found["not_stopped"]), 2, found)

    def test_what_the_age_limit_still_owes_is_the_earliest_reading_younger_than_it(self):
        # The run's own times, in seconds from the stream's `created`
        # (22:53:41Z), its max_age 600 s: the mark, 309, read at about 150 s.
        readings = [(0.0, 0), (150.0, 309)]
        self.assertEqual(run.owed(readings, 599.0, 600.0), 1, "inside the limit, everything from 1")
        self.assertEqual(run.owed(readings, 601.0, 600.0), 310, "past it, what was appended after the mark")
        self.assertIsNone(run.owed(readings, 751.0, 600.0), "no reading young enough says nothing")
        self.assertEqual(run.owed(readings + [(590.0, 1100)], 751.0, 600.0), 1101)
        self.assertEqual(run.owed(readings, 10 ** 9, float("inf")), 1, "a stream with no age limit")
        # Look 3 of the run, about 605 s after `created`:
        held = {self.SERVERS[0]: (106, 1218, 1113), self.SERVERS[1]: (106, 1218, 1113)}
        self.assertFalse(run.holds_to(held, self.SERVERS[:2], 1, 309), "the first form, 'from 1', on a whole stream")
        self.assertTrue(run.holds_to(held, self.SERVERS[:2], run.owed(readings, 605.0, 600.0), 309))
        # After the second upgrade, held to the mark read before it:
        kept = {server: (1251, 2399, 1149) for server in self.SERVERS}
        self.assertTrue(run.holds_to(kept, self.SERVERS, run.owed(readings + [(1100.0, 1961)], 1250.0, 600.0), 1961))
        # A front lost inside the limit, a gap, or a server short of the mark still fails.
        self.assertFalse(run.holds_to(held, self.SERVERS[:2], run.owed(readings, 599.0, 600.0), 309), "its front lost")
        self.assertFalse(run.holds_to({self.SERVERS[0]: (106, 1218, 1112)}, self.SERVERS[:1], 310, 309), "one missing")
        self.assertFalse(run.holds_to({self.SERVERS[0]: (106, 300, 195)}, self.SERVERS[:1], 310, 309), "short")
        self.assertFalse(run.holds_to(held, self.SERVERS[:2], None, 309), "nothing known of what is owed")

    def test_each_look_reads_what_is_owed_at_its_end_and_adds_its_own_reading(self):
        # Two looks, 400 s and 700 s after `created`, max_age 600 s: the
        # second is past the limit for the first reading and owes from the
        # mark's; a front that moved on to 106 holds, and one past it does not.
        ticks = iter([400.0] * 4 + [400.0, 401.0] + [700.0] * 2 + [700.0, 701.0] + [702.0] * 50)
        moved = self.looping(held={self.SERVERS[0]: (106, 1218, 1113), self.SERVERS[1]: (106, 1218, 1113)})
        readings = [(0.0, 0), (150.0, 309)]
        found, _ = self.looked([self.looping()] * 4 + [moved], readings, 600.0, 256, clock=lambda: next(ticks))
        self.assertEqual(found["not_holding"], [], found)
        self.assertEqual(found["owed"], 310)
        self.assertIn((400.0, 506), readings)

    def test_the_streams_age_limit_and_created_are_read_from_its_own_config(self):
        path = "/jsz?streams=true&config=true"
        stream = {"name": run.WRITE_AHEAD_STREAM, "created": "2026-12-08T22:53:41.5Z",
                  "config": {"max_age": 600_000_000_000}}
        said = json.dumps({"account_details": [{"stream_detail": [{"name": "OTHER"}, stream]}]})
        with mock.patch.object(run, "broker_servers", lambda: ["a", "b"]), \
                mock.patch.object(run, "monitored", lambda server, paths: {path: (0, "") if server == "a" else (200, said)}):
            created, age = run.write_ahead_limits()
        self.assertEqual((time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(created)), created % 1, age),
                         ("2026-12-08T22:53:41Z", 0.5, 600.0))
        unlimited = json.dumps({"account_details": [{"stream_detail": [{**stream, "config": {"max_age": 0}}]}]})
        with mock.patch.object(run, "broker_servers", lambda: ["a"]), \
                mock.patch.object(run, "monitored", lambda server, paths: {path: (200, unlimited)}):
            self.assertEqual(run.write_ahead_limits()[1], float("inf"))
        with mock.patch.object(run, "broker_servers", lambda: ["a"]), \
                mock.patch.object(run, "monitored", lambda server, paths: {path: (200, "not json")}):
            self.assertIsNone(run.write_ahead_limits())


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
