"""The failover harness's own tests of the broker, its disk, the nodes and the
upgrades, no cluster. Run with the rest by self_test.py (`make e2e-harness-check`)."""

import json
import os
import sqlite3
import tempfile
import time
import unittest
from unittest import mock

from stand_ins import Checks, held  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402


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

    def __init__(self, back=lambda n: True, history="", supervised=True, found=True):
        self.crashes, self.back, self.history, self.rpo = 0, back, history, []
        self.claims = []
        # The pod's restart count: the kubelet's, which a supervised
        # restart leaves as it was.
        self.kubelet_restarts, self.supervised, self.found = 0, supervised, found
        # What its report says, by the conductor: of its supervised restarts
        # `counted` of the crashes, and the cluster's count beside them.
        self.counted = lambda crashes: crashes

    def patched(self):
        return [
            mock.patch.object(run, "pods", lambda component: [
                {"metadata": {"name": f"{run.FULL}-broker-0"},
                 "status": {"conditions": [{"type": "Ready", "status": "True"}]}}]),
            mock.patch.object(run, "crash", self.crash),
            mock.patch.object(run, "crash_server", self.crash_server),
            mock.patch.object(run, "restarts", lambda pod: self.kubelet_restarts),
            mock.patch.object(run, "served_since", lambda pod, began: self.back(self.crashes)),
            mock.patch.object(run, "answering", lambda component: {"answers": {"ok": True}}
                              if self.back(self.crashes) else None),
            mock.patch.object(run, "acked_since", lambda began_ms: self.back(self.crashes)),
            mock.patch.object(run.broker_restart, "reported", lambda h: {
                f"{run.FULL}-broker-0": (2 + self.counted(self.crashes), self.kubelet_restarts)}),
            mock.patch.object(run, "members_settled", lambda component: True),
            mock.patch.object(run, "driver_rpo_held", lambda s, after: self.rpo.append(after)),
            mock.patch.object(run, "driver_file", lambda instance, path: self.history),
            mock.patch.object(run, "claim", lambda s, *said: self.claims.append(said)),
            mock.patch.object(run, "DRIVEN", True),
            mock.patch.object(run.time, "sleep", lambda _: None),
        ]

    def crash(self, pod, component):
        raise AssertionError(f"the container's own process killed ({pod}, {component}), not its server")

    def crash_server(self, pod):
        if not self.found:
            return []
        self.crashes += 1
        if not self.supervised:
            self.kubelet_restarts += 1
        return [str(4000 + self.crashes)]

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

    def test_a_crash_the_kubelet_restarted_fails_naming_its_restart_count(self):
        """T6: a supervised restart leaves the pod's restart count as it
        was; a container the kubelet restarted is the backoff the
        supervisor is there to keep out of the loop."""
        broker, checks = Broker(supervised=False), Checks()
        broker.loop(checks)
        failed = [what for ok, what in checks.said if not ok]
        self.assertEqual(len(failed), 5, checks.said)
        self.assertIn("crash 1 of 5: started again by its supervisor, its pod's restart count not moved "
                      "(0 before, 1 after)", failed[0])

    def test_the_brokers_report_says_the_five_apart_from_the_clusters_count(self):
        """T12: what the broker says of itself is held once the loop is
        over, by its rise; a report short of it, or none, fails."""
        for counted, held in ((lambda n: n, True), (lambda n: 0, False), (lambda n: 2 * n, False)):
            broker, checks = Broker(), Checks()
            broker.counted = counted
            with mock.patch.object(run, "happens", lambda ready, seconds, every=2.0: ready()):
                broker.loop(checks)
            last = [ok for ok, what in checks.said if "the broker's report says its supervised restarts" in what]
            self.assertEqual(last, [held], checks.said)
            self.assertTrue(all(ok for ok, _ in checks.said[:-1]), checks.said)

    def test_the_report_read_is_the_brokers_servers_own_words_and_the_clusters_count(self):
        members = [
            {"component": "broker", "member": "b-0", "restarts": 1,
             "detail": "supervised restarts since this container started: 5; the last stop killed by SIGKILL"},
            {"component": "broker", "member": "b-1", "restarts": 0, "detail": ""},
            {"component": "lake", "member": "l-0", "restarts": 3, "detail": ""},
        ]
        dash = mock.Mock(**{"call.return_value": {"members": members}})
        with mock.patch.object(run, "Dashboard", lambda: dash):
            self.assertEqual(run.broker_restart.reported(run), {"b-0": (5, 1)})
        dash.call.assert_called_once_with("dashboard__read_resilience", {})
        dash.close.assert_called_once_with()

    def test_no_server_found_to_kill_fails_and_ends_the_loop(self):
        broker, checks = Broker(found=False), Checks()
        broker.loop(checks)
        failed = [what for ok, what in checks.said if not ok]
        self.assertEqual(len(failed), 1, checks.said)
        self.assertIn("crash 1 of 5: the broker's server in", failed[0])
        self.assertIn("no nats-server found", failed[0])
        self.assertEqual(broker.claims, [])

    def test_the_kill_is_the_containers_child_named_nats_server(self):
        """The server alone: a process named nats-server whose parent is
        the broker container's own process, never that process."""
        ran = []
        with mock.patch.object(run, "node_of", lambda pod: "k3d-node-0"), \
                mock.patch.object(run, "run", lambda *command, **_: ran.append(command) or
                                  mock.Mock(stdout=b"4242\n")):
            self.assertEqual(run.crash_server("meridian-broker-0"), ["4242"])
        script = ran[0][-1]
        self.assertEqual(ran[0][:5], ("docker", "exec", "k3d-node-0", "sh", "-c"))
        self.assertIn("--name '^broker$' --label io.kubernetes.pod.name=meridian-broker-0", script)
        self.assertIn('[ "$comm" = nats-server ]', script)
        self.assertIn('[ "$parent" = "$serve" ] && kill -9', script)
        self.assertNotIn("kill -9 $serve", script)
        self.assertTrue(script.endswith("exit 0"))

    def test_a_client_connect_is_a_server_started_after_the_kill_with_a_connection(self):
        began = run.rfc3339_seconds("2026-12-12T10:00:00Z")
        self.assertEqual(run.rfc3339_seconds("2026-12-12T10:00:00.25Z"), began + 0.25)
        self.assertIsNone(run.rfc3339_seconds("yesterday"))
        for start, connections, served in (("2026-12-12T10:00:01.123456789Z", 3, True),
                                           ("2026-12-12T09:59:59.9Z", 3, False),
                                           ("2026-12-12T10:00:01Z", 0, False)):
            varz = json.dumps({"start": start, "connections": connections})
            with mock.patch.object(run, "monitored", lambda pod, paths: {"/varz": (200, varz)}):
                self.assertIs(run.served_since("meridian-broker-0", began), served, start)
        with mock.patch.object(run, "monitored", lambda pod, paths: {"/varz": (0, "unanswered")}):
            self.assertFalse(run.served_since("meridian-broker-0", began))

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
            made.clear()
            with mock.patch.object(run, "shared_claim", lambda claim, takes_group=False: made.append((claim, takes_group))):
                run.upgrade_archive()
            self.assertEqual(made, [(run.UPGRADE_CLAIM, True)], "the ha upgrade's archive claim takes the group")


class Nodes:
    """`docker exec <node> crictl images` and the harness's own import
    (image-load.sh), as the upgrade run calls them: each node's listing by
    `held`, the images the import hands over added to the nodes in `arrive`."""

    def __init__(self, held, arrive=()):
        self.held, self.arrive, self.loaded = held, arrive, []

    def __call__(self, *command, input=None, check=True, quiet=False):
        import subprocess
        if command[:2] == ("docker", "exec") and command[3:] == ("crictl", "images"):
            rows = "".join(f"docker.io/library/{name} {tag} 0123456789ab 1MB\n"
                           for name, _, tag in (i.partition(":") for i in self.held[command[2]]))
            return subprocess.CompletedProcess(command, 0, f"IMAGE TAG IMAGE ID SIZE\n{rows}".encode(), b"")
        if command[:1] == ("e2e/cluster/image-load.sh",):
            self.loaded.append(command)
            for node in self.arrive:
                self.held[node] = sorted(set(self.held[node]) | set(command[3:]))
            return subprocess.CompletedProcess(command, 0, b"image-load: handed over", b"")
        raise AssertionError(f"{' '.join(command)} was not expected")


class ImagesOnEveryNode(unittest.TestCase):
    """What the K2b second-server run (base 0.1.852) met: agent-0 no longer
    held meridian-runtime:local at the second upgrade, unused there while
    rolled back to the published images, and the upgrade's preflight pod
    sat in ImagePullBackOff to its Job's deadline. Before each upgrade and
    rollback the upgrade run proves every node holds the runtime's and the
    analytics' images, hands over again what one lacks, and stops naming the
    node and the image where one still lacks it."""

    OURS = ["meridian-runtime:local", "meridian-analytics:local"]
    NODES = [{"metadata": {"name": "k3d-meridian-e2e-server-0"}}, {"metadata": {"name": "k3d-meridian-e2e-agent-0"}}]

    def held(self, nodes, load="e2e/cluster/image-load.sh k3d meridian-e2e"):
        checks = Checks()
        with mock.patch.object(run, "run", nodes), mock.patch.object(run, "IMAGE_LOAD", load), \
                mock.patch.object(run, "NODE_IMAGES", self.OURS), mock.patch.object(run, "nodes", lambda: self.NODES):
            try:
                run.images_on_every_node(checks, "before the second upgrade")
                stopped = None
            except SystemExit as said:
                stopped = str(said)
        return checks, stopped

    def test_a_node_lacking_the_image_after_it_is_handed_over_again_stops_the_run_naming_both(self):
        nodes = Nodes({"k3d-meridian-e2e-server-0": self.OURS, "k3d-meridian-e2e-agent-0": self.OURS[1:]})
        checks, stopped = self.held(nodes)
        self.assertEqual(nodes.loaded, [("e2e/cluster/image-load.sh", "k3d", "meridian-e2e", "meridian-runtime:local")])
        failed = [what for ok, what in checks.said if not ok]
        self.assertEqual(len(failed), 1, checks.said)
        self.assertIn("k3d-meridian-e2e-agent-0 lacks meridian-runtime:local", failed[0])
        self.assertIn("before the second upgrade", failed[0])
        self.assertIn("k3d-meridian-e2e-agent-0 lacks meridian-runtime:local", stopped or "")

    def test_a_node_lacking_the_image_is_handed_it_again_and_the_run_goes_on(self):
        nodes = Nodes({"k3d-meridian-e2e-server-0": self.OURS, "k3d-meridian-e2e-agent-0": self.OURS[1:]},
                      arrive=["k3d-meridian-e2e-agent-0"])
        checks, stopped = self.held(nodes)
        self.assertIsNone(stopped)
        self.assertEqual(len(nodes.loaded), 1)
        self.assertTrue(all(ok for ok, _ in checks.said) and checks.said, checks.said)
        self.assertTrue(any("k3d-meridian-e2e-agent-0 lacked meridian-runtime:local" in n for n in checks.notes),
                        checks.notes)

    def test_every_node_holding_both_hands_nothing_over(self):
        nodes = Nodes({"k3d-meridian-e2e-server-0": self.OURS, "k3d-meridian-e2e-agent-0": self.OURS})
        checks, stopped = self.held(nodes)
        self.assertIsNone(stopped)
        self.assertEqual(nodes.loaded, [])
        self.assertEqual([ok for ok, _ in checks.said], [True])

    def test_a_cluster_on_the_daemon_that_built_the_images_is_not_asked(self):
        nodes = Nodes({})
        checks, stopped = self.held(nodes, load="")
        self.assertIsNone(stopped)
        self.assertEqual((nodes.loaded, checks.said), ([], []))

    def test_each_upgrade_and_rollback_of_the_upgrade_run_is_preceded_by_it(self):
        import inspect
        for function in (run.upgraded_from_published, run.rolled_back_and_upgraded_again):
            lines = inspect.getsource(function).splitlines()
            applied = [n for n, line in enumerate(lines)
                       if "= upgrade(" in line or "= rollback(" in line or 'pins_held("helm"' in line]
            self.assertTrue(applied, function.__name__)
            for before, n in zip([0] + applied, applied):
                self.assertTrue(any("images_on_every_node(" in line for line in lines[before:n]),
                                f"{function.__name__}: {lines[n].strip()}")


class HookPodNeverRan(unittest.TestCase):
    """The same run's second upgrade: its preflight's pod never started, so
    `kubectl logs` had nothing, and the check said "the preflight said: "
    with nothing; the Job controller deleted the pod at the deadline, and
    only the Makefile's end-of-run capture held the reason. HookLog keeps
    the pod's waiting reason and the Job's and pod's events beside the log."""

    JOB = f"{run.FULL}-preflight"
    POD = f"{run.FULL}-preflight-lx6mx"

    def answer(self, pods, events):
        import subprocess

        def kubectl(*args, input=None, check=True, quiet=False):
            said, code = "", 0
            if args[0] == "logs":
                said, code = "", 1
            elif args[:2] == ("get", "pods") and f"job-name={self.JOB}" in args:
                said = json.dumps({"items": pods()})
            elif args[:2] == ("get", "events"):
                about = next(a.partition("=")[2] for a in args if a.startswith("involvedObject.name="))
                said = json.dumps({"items": [e for e in events if e["involvedObject"]["name"] == about]})
            elif args[:2] in (("get", "endpoints"), ("get", "pod")):
                said = "{}" if "json" in args else ""
            else:
                raise AssertionError(f"kubectl {' '.join(args)} was not expected")
            return subprocess.CompletedProcess(args, code, said.encode(), b"")
        return kubectl

    def test_a_pod_in_image_pull_back_off_leaves_its_reason_and_events(self):
        pod = {"metadata": {"name": self.POD}, "spec": {"nodeName": "k3d-meridian-e2e-agent-0"},
               "status": {"phase": "Pending", "containerStatuses": [{"name": "preflight", "state": {"waiting": {
                   "reason": "ImagePullBackOff", "message": 'Back-off pulling image "meridian-runtime:local"'}}}]}}
        there = [pod]
        events = [{"involvedObject": {"kind": "Pod", "name": self.POD}, "reason": "Failed",
                   "message": "pull access denied", "lastTimestamp": "2026-12-08T04:29:15Z"},
                  {"involvedObject": {"kind": "Job", "name": self.JOB}, "reason": "DeadlineExceeded",
                   "message": "Job was active longer than specified deadline", "lastTimestamp": "2026-12-08T04:34:13Z"}]
        with mock.patch.object(run, "kubectl", self.answer(lambda: list(there), events)):
            with run.HookLog("preflight") as hook:
                deadline = time.time() + 10
                while not hook.why and time.time() < deadline:
                    time.sleep(0.1)
                there.clear()  # deleted at the deadline
        told = hook.told()
        for said in ("ImagePullBackOff", "k3d-meridian-e2e-agent-0", "pull access denied", "DeadlineExceeded"):
            self.assertIn(said, told)
        self.assertEqual(hook.said, "")

    def test_a_pod_that_ran_is_told_by_its_log_alone(self):
        pod = {"metadata": {"name": self.POD}, "status": {"phase": "Running", "containerStatuses": [
            {"name": "preflight", "state": {"running": {}}}]}}
        with mock.patch.object(run, "kubectl", self.answer(lambda: [pod], [])):
            with run.HookLog("preflight") as hook:
                time.sleep(1.5)
        self.assertEqual((hook.why, hook.told()), ("", "(nothing read)"))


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

class RolledBackBrokerLooks(unittest.TestCase):
    """The read-only review of core#209's second round, before its PR CI:
    what the stream's readings passed without reading.

    - A server whose monitoring port gave no answer was taken as one that
      says it holds no stream (R3).
    - A mark no server answered for is 0, which every stream reaches (R4)."""

    SERVERS = RolledBackBroker.SERVERS
    HELD = {SERVERS[0]: (1, 506, 506), SERVERS[1]: (1, 506, 506), SERVERS[2]: (0, 0, 0)}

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

class RolledBackBrokerSecondRound(unittest.TestCase):
    """What core#209's PR CI 48178530238 (upgrade, ha) met, on a deployment
    doing what it should.

    - The stream's first message moved on at its age limit, 10 minutes
      after the stream was made: (106, 1218, 1113) at look 3 and (1251,
      2399, 1149) after the second upgrade, none missing, against "from 1"."""

    SERVERS = RolledBackBroker.SERVERS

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



class RolledBackAcrossNatsStep(unittest.TestCase):
    """The ha arm's rollback from NATS 2.14.10 onto a published chart whose
    broker is NATS 2.10, a downgrade NATS does not support (decisions log
    2026-12-11, "NATS 2.14's ha rollback arm"): what the broker does while
    rolled back is evidence, and the switch turns itself off once the
    published chart carries this checkout's NATS."""

    SERVERS = RolledBackBroker.SERVERS

    def test_a_nats_image_names_its_version_and_no_other_image_does(self):
        self.assertEqual(run.nats_version("nats:2.10.29-alpine"), (2, 10, 29))
        self.assertEqual(run.nats_version("docker.io/library/nats:2.14.10-alpine"), (2, 14, 10))
        self.assertIsNone(run.nats_version("ghcr.io/open-meridian/meridian-runtime:46c1fbc"))
        self.assertIsNone(run.nats_version("localhost:5000/nats"), "a registry's port is no tag")
        self.assertIsNone(run.nats_version("nats:latest"))
        self.assertIsNone(run.nats_version("natsy:2.10.29"))

    def test_the_brokers_nats_is_read_from_its_own_servers_pods(self):
        images = {f"{self.SERVERS[0]}/nats-server": "nats:2.10.29-alpine",
                  f"{self.SERVERS[0]}/broker": "ghcr.io/open-meridian/meridian-runtime:46c1fbc",
                  f"{self.SERVERS[1]}/nats-server": "nats:2.10.29-alpine",
                  "fo-meridian-runtime-lake-0/lake": "nats:2.14.10-alpine"}
        self.assertEqual(run.broker_nats(images, self.SERVERS), {(2, 10, 29)})
        self.assertEqual(run.broker_nats({}, self.SERVERS), set())

    def test_only_a_base_on_nats_2_10_is_excused(self):
        self.assertTrue(run.rolls_back_across_one_way({(2, 10, 29)}))
        self.assertFalse(run.rolls_back_across_one_way({(2, 14, 10)}), "the published chart on 2.14.10: whole")
        self.assertFalse(run.rolls_back_across_one_way({(2, 11, 9)}), "a downgrade NATS supports: whole")
        self.assertFalse(run.rolls_back_across_one_way(set()), "nothing read: whole")
        self.assertFalse(run.rolls_back_across_one_way({(2, 10, 29), (2, 14, 10)}), "two versions: whole")

    def test_this_checkouts_chart_as_the_base_ends_the_excuse(self):
        image = run.chart_broker_image(os.path.join(os.path.dirname(run.__file__), "..", "..", "deploy", "chart"))
        self.assertIsNotNone(run.nats_version(image), image)
        self.assertFalse(run.rolls_back_across_one_way({run.nats_version(image)}), image)

    def test_evidence_is_printed_and_kept_and_never_a_failure(self):
        s = run.Scorecard()
        with mock.patch.object(run, "ROLLED_BACK_SAID", os.path.join(self.tmp(), "said.log")):
            card = run.Evidence(s)
            card.check(False, "rolled back: the stream appended to past 256")
            card.check(True, "rolled back: the write driver acknowledged")
            kept = open(run.ROLLED_BACK_SAID).read()
        self.assertEqual(s.failures, [])
        self.assertIn("evidence, not asserted: NOT held: rolled back: the stream appended to past 256", kept)
        self.assertIn("evidence, not asserted: held: rolled back: the write driver acknowledged", kept)

    def test_across_the_grammar_change_the_arm_asks_no_store_to_serve_and_restarts_nothing(self):
        """Q80 (decisions log 2026-12-18): rolled back across the bus's
        grammar change, the settle wait leaves every Deployment to the
        judgment of its pods, each check of a store serving is asked only
        where the rollback does not cross it, nothing is restarted, and
        everything after the second upgrade is asked whatever was crossed."""
        import inspect
        up = {"metadata": {"name": "database-0", "labels": {}},
              "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        with mock.patch.object(run, "all_ready", lambda held=(): False), \
                mock.patch.object(run, "database_members", lambda: 1), \
                mock.patch.object(run, "pods", lambda component: [up] if component == "database" else []):
            self.assertEqual(run.unsettled(broker=False, members=False), "")
            self.assertIn("not every Deployment", run.unsettled(broker=False))
        back = inspect.getsource(run.rolled_back_and_upgraded_again)
        rolled, again = back.split('print("U: upgraded again', 1)
        lines = rolled.splitlines()
        for served in ('session_read(s, dash, "rolled back")', "happens(past(mark)", "acks_again(",
                       "a posting acknowledged by the book's", "epoch_now(workload)", "card.check(mark2 > mark"):
            at = [n for n, line in enumerate(lines) if served in line]
            self.assertEqual(len(at), 1, served)
            self.assertTrue(any("across" in line for line in lines[at[0] - 4:at[0] + 1]),
                            f"{served} is asked across the grammar change too")
        self.assertIn("members=not across", rolled)
        self.assertIn("across=across", rolled)
        for restarts in ('"restart"', '"delete"', "rollout restart"):
            self.assertNotIn(restarts, rolled)
        self.assertNotIn("across", again, "the second upgrade is asserted whole")

    def test_the_interim_marker_sits_beside_the_switch(self):
        with open(run.__file__, encoding="utf-8") as source:
            lines = source.read().splitlines()
        marker = "# " + "INTERIM" + "(v32): where JetStream runs"  # split: the register reads every marker
        at = [n for n, line in enumerate(lines) if line.strip().startswith(marker)]
        self.assertEqual(len(at), 1)
        self.assertIn("rolls_back_across_one_way(", lines[at[0] + 1])

    def tmp(self):
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        return made.name


class ADatabaseIsAddedToABookOfSeveralPartitions(unittest.TestCase):
    """The chart refuses a second database to a book of one partition, so the
    reconfigure run raises the partitions in an upgrade before it."""

    def test_the_partitions_are_raised_in_an_upgrade_before_the_databases(self):
        asked = []

        def upgraded(_s, _what, _groups, _held, *sets):
            asked.append(dict(value.split("=") for value in sets))
            return len(asked) == 1
        with mock.patch.object(run, "groups_upgraded", upgraded), \
                mock.patch.object(run, "no_lease_lapsed", lambda *_a, **_k: None), \
                mock.patch.object(run, "groups_lowering_refused", lambda *_a: None), \
                mock.patch.object(run, "where_now", dict):
            run.two_groups_two_databases(Checks())
        self.assertEqual(len(asked), 2, asked)
        self.assertGreater(int(asked[0].get("bor.partitions", 1)), 1, asked)
        self.assertNotIn("bor.databases", asked[0])
        self.assertEqual(asked[1].get("bor.databases"), "2")


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)


class HandedOnCounts(unittest.TestCase):
    """What PR CI 50433152347 (failover, tolerant and ha part 2) met: from
    the request tail on, a store serves a hand-on topic on its six-token
    subject (`<topic>.*.any`), and the count, which asked the broker for
    the bare topic, found no subscription at all ("0 as the broker
    counts", `{}`), while group 1 committed what was handed to it."""

    def counted(self, subs):
        said = {"/connz?subs=detail&limit=4096": (200, json.dumps({"connections": [
            {"subscriptions_list_detail": [{"subject": s, "qgroup": q, "msgs": n} for s, q, n in subs]}]}))}
        with mock.patch.object(run, "broker_servers", lambda: ["a"]), \
                mock.patch.object(run, "monitored", lambda server, paths: said):
            return run.handed_on_counts()

    def test_a_hand_on_served_on_its_six_token_subject_is_counted_under_its_topic(self):
        counts = self.counted([("platform.book.internal.command.*.any", "bor.group-1", 7),
                               ("platform.book.internal.command.*.any", "bor.group-0", 2),
                               ("platform.lake.internal.record.*.any", "lake.group-1", 5)])
        self.assertEqual(counts, {("platform.book.internal.command", "bor.group-1"): 7,
                                  ("platform.book.internal.command", "bor.group-0"): 2,
                                  ("platform.lake.internal.record", "lake.group-1"): 5})

    def test_another_row_that_begins_as_a_hand_on_topic_is_not_counted(self):
        counts = self.counted([("platform.book.internal.command-log.*.any", "bor.group-1", 3),
                               ("platform.book.internal.command.*.any.more", "bor.group-1", 3),
                               ("platform.book.internal.read-changes.*.any", "bor.group-1", 3)])
        self.assertEqual(counts, {})

    def test_the_lakes_writes_of_rows_alone_are_asked_to_be_handed_on(self):
        self.assertEqual(run.WRITES_HANDED_ON, ("platform.lake.internal.record",))

    def test_a_member_of_the_book_that_serves_its_internal_topic_is_told_by_its_group(self):
        lake = ("platform.lake.internal.record.*.any", "lake.group-1", 5)
        self.assertEqual(run.book_acts_handed_on(self.counted([lake])), {})
        self.assertEqual(run.book_acts_handed_on(self.counted(
            [lake, ("platform.book.internal.command.*.any", "bor.group-1", 7),
             ("platform.book.internal.command.*.any", "bor.group-0", 0)])), {"bor.group-1": 7, "bor.group-0": 0})


class Heads:
    """Each store's heads over two databases as the moves-home checks read
    them, in SQLite in memory, `psql` answering by the database's pod (none
    is the first): group 1's P1 and its lake range moved home to database
    1, the first's head of each let go there at the sequence it moved at,
    its epoch kept; group 1's P2 not moved, where `left` says so."""

    def __init__(self, left=False):
        self.dbs = {None: sqlite3.connect(":memory:"), 1: sqlite3.connect(":memory:")}
        for db in self.dbs.values():
            db.executescript(
                "create table book_partition_head (partition text, sequence integer, epoch integer,"
                " writer_group integer, state text);"
                "create table lake_partition (dataset text, head integer, epoch integer, writer_group integer,"
                " closed_at integer, state text);")
        self.dbs[None].executescript(
            "insert into book_partition_head values ('P1', 760, 27, 1, 'let-go'), ('P3', 12, 26, 0, 'open');"
            "insert into lake_partition values ('drive', 40, 27, 1, null, 'let-go');")
        self.dbs[1].executescript(
            "insert into book_partition_head values ('P1', 771, 29, 1, 'open');"
            "insert into lake_partition values ('drive', 44, 30, 1, null, 'open');")
        if left:
            self.dbs[None].execute("insert into book_partition_head values ('P2', 9, 27, 1, 'open')")

    def psql(self, sql, database="meridian", quiet=False, pod=None):
        return "\n".join("|".join("" if value is None else str(value) for value in row)
                         for row in self.dbs[pod].execute(sql).fetchall())


class MovedHomeReadsLetGo(unittest.TestCase):
    """A head a move between databases let go is read by its state (M2 11:
    "a moved-away head is `let-go`"), its epoch kept: read by the pointer
    epoch -1 the heads no longer carry, every partition moved home was
    still counted in the first database, and none as let go (PR CI
    50963125803, scaled: "still in the first: 5 of the book's, 5 of the
    lake's"; reconfigure: "1 still in the first")."""

    def read(self, heads, read):
        with mock.patch.object(run, "psql", heads.psql), \
                mock.patch.object(run, "database_pod", lambda component, d: d or None):
            return read()

    def test_a_partition_let_go_in_the_first_database_is_home(self):
        for component in ("bor", "lake"):
            self.assertEqual(self.read(Heads(), lambda: run.away_from_home(component)), 0, component)
            self.assertTrue(self.read(Heads(), lambda: run.moved_home(component)), component)

    def test_a_partition_still_open_in_the_first_database_is_away(self):
        self.assertEqual(self.read(Heads(left=True), lambda: run.away_from_home("bor")), 1)
        self.assertFalse(self.read(Heads(left=True), lambda: run.moved_home("bor")))

    def test_what_a_database_let_go_is_read_at_its_sequence(self):
        self.assertEqual(self.read(Heads(), lambda: run.let_go_at("bor", 0)), {"P1": 760})
        self.assertEqual(self.read(Heads(), lambda: run.let_go_at("lake", 0)), {"drive": 40})
        self.assertEqual(self.read(Heads(), lambda: run.let_go_at("bor", 1)), {})


class TheReadersCheckHoldsEveryReadAnsweredNotSomeHandedOn(unittest.TestCase):
    """M5 5.3 (the decisions log, 2026-12-26, 1226c Q3): a read that needs
    the writer's own acts is answered "not the owner" by a reader and asked
    of the writer; none is handed on."""

    def heard(self, served):
        s, files = Checks(), {"/tmp/unkept.log": f"UNKEPT answered={served} served={served} other=0",
                              "/tmp/unkept-wants.log": "WANT 1"}
        with mock.patch.multiple(run, pods=lambda component: [{"metadata": {"name": "lake-reader-0"}}],
                                 flood_entitled=lambda s: None, flood_set=lambda mode: None,
                                 happens=lambda ready, seconds, every=2.0: ready(),
                                 driver_file=lambda instance, path: files[path]):
            run.unkept_reads_answered(s)
        return [what for ok, what in s.said if not ok], s.notes

    def test_every_read_answered_and_none_handed_on_is_green_and_said(self):
        failed, notes = self.heard(26)
        self.assertEqual(failed, [])
        self.assertTrue(any("'served': '26'" in note for note in notes), notes)

    def test_too_few_reads_answered_the_price_served_is_a_fault(self):
        self.assertEqual(len(self.heard(run.UNKEPT_READS - 1)[0]), 1)

class AMembersStartIsKeptWithoutItsCredentials(unittest.TestCase):
    """PR CI 52164723681 (reconfigure, ha -> tolerant): member 0 ran on ha's
    start-only settings to the end and no line of its pod was kept. What is
    printed now is its start's, Patroni's and Postgres's lines alone, and
    never one that could hold a credential."""

    def test_the_lines_that_say_how_a_server_came_to_its_settings(self):
        log = "\n".join([
            "2026-12-27T20:38:01Z database.sh: Patroni's dynamic settings held to the chart's",
            "2026-12-27T20:38:01Z 2026-12-27 20:38:01,100 INFO: No PostgreSQL configuration items changed, nothing to reload.",
            "2026-12-27T20:38:02Z 2026-12-27 20:38:02.000 UTC [36] LOG:  parameter \"max_connections\" cannot be changed "
            "without restarting the server",
            "2026-12-27T20:38:02Z 2026-12-27 20:38:02.000 UTC [40] LOG:  statement: select 1",
            "2026-12-27T20:38:03Z 2026-12-27 20:38:03,000 INFO: running pg_rewind from dbname=postgres user=u host=h",
            "2026-12-27T20:38:03Z 2026-12-27 20:38:03,000 ERROR: could not connect to postgres://u:p@h/d",
            "2026-12-27T20:38:03Z 2026-12-27 20:38:03,000 WARNING: PATRONI_SUPERUSER_PASSWORD is set",
        ])
        lines, withheld = run.start_lines(log)
        self.assertEqual([line.split("Z ", 1)[1][:24] for line in lines],
                         ["database.sh: Patroni's d", "2026-12-27 20:38:01,100 ", "2026-12-27 20:38:02.000 "])
        self.assertEqual(withheld, 3)

    def test_bounded(self):
        lines, withheld = run.start_lines("\n".join(f"database.sh: {n} " + "x" * 400 for n in range(500)))
        self.assertEqual((len(lines), withheld, max(map(len, lines))), (run.START_LINES, 0, 300))
        self.assertTrue(lines[-1].startswith("database.sh: 499 "))


class AStartOnlySettingIsLoweredUnderStandbys(unittest.TestCase):
    """Consensus 1227v, point 2: a lowered max_connections in ha had the
    lowest-named standby restart for good, the leader waiting for it. The
    step lowers it by an upgrade and holds every member to what the cluster
    holds, to no restart over a further minute and to never two down."""

    MEMBERS = [f"{run.FULL}-database-{n}" for n in range(3)]

    @staticmethod
    def pod(name, state="running", going=False):
        meta = {"name": name, "annotations": {"status": json.dumps({"state": state, "role": "replica"})}}
        if going:
            meta["deletionTimestamp"] = "2026-12-27T00:00:00Z"
        return {"metadata": meta}

    def test_a_member_is_down_without_a_pod_with_one_going_or_where_patroni_says_another_state(self):
        a, b, c = self.MEMBERS
        self.assertEqual(run.members_down([self.pod(m) for m in self.MEMBERS], self.MEMBERS), [])
        self.assertEqual(run.members_down([self.pod(a), self.pod(b, "restarting")], self.MEMBERS), [b, c])
        self.assertEqual(run.members_down([self.pod(a, going=True), self.pod(b, "starting"), self.pod(c, "stopped")],
                                          self.MEMBERS), self.MEMBERS)
        unsaid = {"metadata": {"name": a}}
        unread = {"metadata": {"name": b, "annotations": {"status": "not json"}}}
        self.assertEqual(run.members_down([unsaid, unread, self.pod(c)], self.MEMBERS), [a, b])

    def test_patronis_settings_as_it_shows_them(self):
        shown = ("loop_wait: 2\npostgresql:\n  parameters:\n    hot_standby: 'on'\n    max_connections: 302\n"
                 "    max_locks_per_transaction: '512'\n  use_pg_rewind: true\nttl: 20\n")
        self.assertEqual(run.start_only_shown(shown), {"max_connections": "302", "max_locks_per_transaction": "512"})
        self.assertEqual(run.start_only_shown(""), {})

    BY_HAND = ("database.sh: a setting read only at start is pending here; wait: the leader runs above what the "
               "cluster holds and no handover lowers it; it is not restarted of itself: once the roll is done "
               "(kubectl -n n rollout status statefulset/d), restart it in place by hand (kubectl -n n exec %s -c "
               "postgres -- patronictl -c /etc/patroni/patroni.yml restart d %s --force); writes stop for seconds "
               "during the restart; its standbys then follow, one at a time; then upgrade again\n")
    RESTARTED = "database.sh: restarted for a setting read only at start\n"

    def lowered(self, runs=None, starts=None, readings=None, held=None, driven=True, early="", after=None):
        """`early`: what the first standby's start said before the leader
        was restarted by hand; `after`: what each member's said once it was
        (the leader's message, then each standby's one restart)."""
        """The step over a cluster stood in for: what each member's server
        runs on, each member's start and acts at the two looks a minute
        apart, the readings of the pods, and what Patroni holds."""
        import subprocess
        want = {"max_connections": "302|f", "max_locks_per_transaction": "512|f"}
        starts = iter(starts or [("20:00:00", 1)] * 6)
        readings = iter(readings or [])
        said = []

        a, b, c = self.MEMBERS
        logs = {a: self.BY_HAND % (a, a), b: early, c: ""}

        def kubectl(*args, input=None, check=True, quiet=False):
            if args[:3] == ("-n", "n", "exec"):
                said.append(args)
                logs.update(after or {b: early + self.RESTARTED, c: self.RESTARTED})
                return subprocess.CompletedProcess(args, 0, b"", b"")
            self.assertEqual(args[:2], ("get", "pods"))
            listed = next(readings, [self.pod(m) for m in self.MEMBERS])
            if listed is None:   # kubectl failed: nothing said, as check=False gives it
                return subprocess.CompletedProcess(args, 1, b"", b"the server is currently unable")
            return subprocess.CompletedProcess(args, 0, json.dumps({"items": listed}).encode(), b"")
        checks = Checks()
        with mock.patch.multiple(
                run, SHAPE="ha", DRIVEN=driven, kubectl=kubectl, start_only_given=lambda: (303, 512),
                migration_gave_up=lambda s, when: said.append("the migration gave up"),
                acks_again=lambda since, seconds: True, driver_rpo_held=lambda s, when: None,
                upgrade=lambda *sets: said.append(sets) or subprocess.CompletedProcess(sets, 0, b"", b""),
                migrated=lambda s, when: said.append("migrated"), database_rolled=lambda: True,
                start_said=lambda member: logs[member],
                happens=lambda ready, seconds, every=2.0: bool(ready()),
                member_runs=lambda member: (runs or {}).get(member, want), member_starts=lambda member: next(starts),
                cluster_holds=lambda: held if held is not None else {
                    "max_connections": "302", "max_locks_per_transaction": "512"},
                figure=lambda what, **measured: None, upgrade_rolled_out=lambda s, when: None,
                start_only_said=lambda when: said.append("said")), mock.patch.object(run.time, "sleep"):
            run.start_setting_lowered(checks)
        return checks, said

    def failed(self, checks):
        return [what.split(": ", 1)[1].split(" (")[0] for ok, what in checks.said if not ok]

    def test_every_member_lowered_none_restarting_again_never_two_down(self):
        checks, said = self.lowered()
        self.assertEqual(self.failed(checks), [])
        a = self.MEMBERS[0]
        self.assertEqual(said, [("database.brought.maxConnections=302",), "the migration gave up",
                                ("-n", "n", "exec", a, "-c", "postgres", "--", "patronictl", "-c", "/etc/patroni/patroni.yml",
                                 "restart", "d", a, "--force"),
                                ("database.brought.maxConnections=302",), "migrated"])
        self.assertTrue(any("never two members down at once" in what for _, what in checks.said))

    def test_the_upgrades_migration_is_read_from_its_job_not_from_helm(self):
        """The live run of 03923fca: Helm applied the upgrade and said
        nothing of the migration, which still waited."""
        import subprocess
        why = ("gave up waiting for the configuration store's database after 300s: the database allows 303 connections "
               "at max_locks_per_transaction 512 and this release gives it 302 connections at "
               "max_locks_per_transaction 512: the server this release starts has not taken over yet")
        for status, said, held in (({"failed": 1}, why, True), ({"succeeded": 1}, "", False), ({}, "", False),
                                   ({"failed": 1}, "permission denied", False)):
            checks = Checks()
            with mock.patch.multiple(
                    run, revision=lambda: 2, happens=lambda ready, seconds, every=2.0: bool(ready()),
                    out=lambda *args, check=True: json.dumps({"status": status}),
                    kubectl=lambda *args, **how: subprocess.CompletedProcess(args, 0, said.encode(), b"")):
                run.migration_gave_up(checks, "lowered")
            self.assertEqual([ok for ok, _ in checks.said], [held], (status, said))

    def test_a_standby_restarted_again_within_the_minute_fails_it(self):
        # As before the leader restarted first: the lowest-named standby's
        # server started again, its start saying one restart more.
        again = [("20:00:00", 1), ("20:00:05", 4), ("20:00:00", 0),
                 ("20:00:00", 1), ("20:00:55", 9), ("20:00:00", 0)]
        checks, said = self.lowered(starts=again)
        self.assertEqual(self.failed(checks), ["no member restarted again over a further 60 s"])
        self.assertIn("said", said)

    def test_a_member_still_above_what_the_cluster_holds_fails_it(self):
        above = {self.MEMBERS[1]: {"max_connections": "303|t", "max_locks_per_transaction": "512|f"}}
        checks, _ = self.lowered(runs=above)
        self.assertEqual(self.failed(checks), [
            "every member's server runs on what the cluster holds, 302 and 512, nothing pending a restart",
            "no member restarted again over a further 60 s"])

    def test_two_members_down_in_one_reading_fails_it(self):
        a, b, c = self.MEMBERS
        up = [self.pod(m) for m in self.MEMBERS]
        checks, _ = self.lowered(readings=[up, [self.pod(a), self.pod(b, "restarting"), self.pod(c, going=True)]])
        self.assertEqual(self.failed(checks), ["never two members down at once, a standby not streaming "
                                               "counted once the standbys follow"])

    def test_a_standby_that_restarted_before_the_leader_was_restarted_by_hand_fails_it(self):
        checks, _ = self.lowered(early=self.RESTARTED)
        self.assertEqual(self.failed(checks), [
            "after 0 s the leader alone says it is to be restarted by hand, its standbys wait and nobody restarted or "
            "handed over", "each standby restarted once of itself after the leader, the leader not of itself, and "
            "nobody handed over"])

    def test_a_handover_or_a_second_restart_of_a_server_fails_it(self):
        a, b, c = self.MEMBERS
        for said in ({a: "database.sh: handed the leader to a standby already restarted\n"}, {b: self.RESTARTED * 2},
                     {c: ""}):
            checks, _ = self.lowered(after=dict({a: "", b: self.RESTARTED, c: self.RESTARTED}, **said))
            self.assertEqual(self.failed(checks), ["each standby restarted once of itself after the leader, the leader "
                                                   "not of itself, and nobody handed over"], said)

    def test_a_standby_not_streaming_beside_a_member_down_counts_as_down_while_a_leader_runs(self):
        a, b, c = self.MEMBERS

        def pod(name, role="replica", state="running", streams="streaming"):
            said = {"state": state, "role": role, **({"replication_state": streams} if streams else {})}
            return {"metadata": {"name": name, "annotations": {"status": json.dumps(said)}}}
        leader = pod(a, "primary", streams=None)
        self.assertEqual(run.members_down([leader, pod(b, state="restarting"), pod(c, streams=None)], self.MEMBERS), [b, c])
        self.assertEqual(run.members_down([leader, pod(b, state="restarting"), pod(c)], self.MEMBERS), [b])
        self.assertEqual(run.members_down([leader, pod(b, streams="in archive recovery"), pod(c)], self.MEMBERS), [])
        # Both standbys running and not streaming beside a running leader:
        # nobody acknowledges a commit, though no member is stopped (the
        # review of 725a8ef7, section 4). One of them alone is not two.
        apart = [leader, pod(b, streams=None), pod(c, streams="in archive recovery")]
        self.assertEqual(run.members_down(apart, self.MEMBERS), [b, c])
        self.assertEqual(run.members_stopped(apart, self.MEMBERS), [])
        self.assertEqual(run.members_stopped([leader, pod(b, state="restarting"), pod(c, streams=None)], self.MEMBERS), [b])
        # The leader's own restart: no standby streams then, and it is the one down.
        self.assertEqual(run.members_down([pod(a, "primary", "restarting", None), pod(b, streams=None), pod(c, streams=None)],
                                          self.MEMBERS), [a])

    def test_a_standby_not_streaming_counts_only_once_the_standbys_follow_the_leader(self):
        """In the roll and as the leader is restarted by hand every standby
        reconnects, which is no fault; from the first standby's own restart
        on, two apart at once is one."""
        import subprocess
        a, b, c = self.MEMBERS

        def pod(name, role="replica", state="running", streams="streaming"):
            said = {"state": state, "role": role, **({"replication_state": streams} if streams else {})}
            return {"metadata": {"name": name, "annotations": {"status": json.dumps(said)}}}
        leader, both = pod(a, "primary", streams=None), [pod(b, streams=None), pod(c, streams=None)]
        readings = [
            ([leader, pod(c, streams=None)], [b]),                                 # the roll: b's pod replaced
            ([leader, *both], []),                                                 # ... and a new leader joined
            ([pod(a, "primary", "restarting", None), *both], [a]),                 # restarted by hand
            ([leader, *both], []),                                                 # both reconnect
            ([leader, pod(b, state="restarting"), pod(c)], [b]),                   # the first standby follows
            ([leader, *both], [b, c]),                                             # from here on, a fault
        ]
        said = iter(listed for listed, _ in readings)
        down = run.MembersDown(self.MEMBERS)
        with mock.patch.object(run, "kubectl", lambda *args, **how: subprocess.CompletedProcess(
                args, 0, json.dumps({"items": next(said)}).encode(), b"")):
            looked = []
            for at in range(len(readings)):
                down.asked = at >= 2
                looked.append(down.look())
        self.assertEqual(looked, [expected for _, expected in readings])

    def test_the_step_says_when_the_leader_is_asked_to_restart(self):
        made = []

        class Kept(run.MembersDown):
            def __init__(self, members):
                super().__init__(members)
                made.append(self)
        with mock.patch.object(run, "MembersDown", Kept):
            checks, _ = self.lowered()
        self.assertEqual((self.failed(checks), [down.asked for down in made]), ([], [True]))

    def test_a_failed_kubectl_is_a_reading_not_read_never_every_member_down(self):
        # The review's finding 3: check=False and nothing said read as no
        # pods, so as all three down.
        up = [self.pod(m) for m in self.MEMBERS]
        checks, _ = self.lowered(readings=[up, None])
        self.assertEqual(self.failed(checks), [])
        self.assertTrue(any("1 not read; the most at once: none" in what for _, what in checks.said), checks.said)

    def test_most_readings_not_read_is_not_a_pass(self):
        import subprocess
        said = iter([(0, json.dumps({"items": [self.pod(m) for m in self.MEMBERS]}).encode()), (1, b""), (1, b"")])
        down = run.MembersDown(self.MEMBERS)
        with mock.patch.object(run, "kubectl", lambda *args, **how: subprocess.CompletedProcess(args, *next(said))):
            self.assertEqual([down.look(), down.read_enough(), down.look(), down.read_enough(), down.look()],
                             [[], True, None, True, None])
        self.assertEqual((down.looks, down.unread, down.most, down.read_enough()), (1, 2, [], False))

    def test_without_the_write_driver_the_kept_writes_are_not_passed_over_in_silence(self):
        checks, _ = self.lowered(driven=False)
        self.assertEqual(self.failed(checks), ["under the write driver, so that every write acknowledged before and "
                                               "through it is read after"])

    def test_a_member_down_before_the_change_and_settings_patroni_does_not_hold_fail_it(self):
        a, b, c = self.MEMBERS
        checks, _ = self.lowered(readings=[[self.pod(a), self.pod(b)]], held={"max_connections": "303"})
        self.assertEqual(self.failed(checks), ["every member runs before the change",
                                               "the cluster holds the lowered setting"])

    def test_asked_for_by_name_and_in_no_profiles_default(self):
        self.assertIn("start-setting-lowered", run.FAILURES)
        for profile, failures in run.DEFAULT_FAILURES.items():
            self.assertNotIn("start-setting-lowered", failures, profile)
