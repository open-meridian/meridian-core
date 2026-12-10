"""The stand-ins the failover harness's self-tests share: the run's summary
(`Checks`), kubectl with no cluster (`Unanswered`), the driver's scratch
(`Driven`) and one window's "no write refused" (`held`). Imported by
self_test.py and self_test_cluster.py; it puts the harness on the path before
`run` is imported."""

import os
import sys
from unittest import mock

os.environ.setdefault("E2E_IMAGE", "self-test")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# Appended: e2e/cluster holds a run.py of its own, which runs as it is imported.
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "cluster"))
import run  # noqa: E402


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
