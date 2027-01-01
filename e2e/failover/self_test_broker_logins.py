"""The harness's own tests of e2e/cluster/broker_logins.py: one planted fault
for each thing it holds of the stores' broker logins; no cluster. Run by
self_test.py."""

import json
import unittest
from functools import partial
from unittest import mock

from stand_ins import Checks  # noqa: E402  (first: it puts the harness on the path)
import run  # noqa: E402,F401
import broker_logins as logins  # noqa: E402

OLD = {".routes": "r", "runtime": "u0", "runtime-password": "p0", "broker": "u1", "broker-password": "p1"}
FOUR = {k: f"{k}!" for store in logins.STORES for k in (store, f"{store}-password")}
NEW = {**OLD, **FOUR}


def pod(component, name=None, ip=None, image="ours", ready=True, going=False):
    return {"metadata": {"name": name or f"{component}-0", "labels": {"meridian.dev/component": component},
                         **({"deletionTimestamp": "now"} if going else {})},
            "spec": {"containers": [{"image": image}]},
            "status": {"podIP": ip or f"ip-{component}",
                       "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}


def said(**users):
    return [{"connections": [{"ip": f"ip-{ip}", "authorized_user": user} for ip, user in users.items()]}]


OWN = {store: store for store in logins.STORES}


class TheStoresBrokerLogins(unittest.TestCase):
    def test_an_upgrade_keeps_each_password_and_adds_the_four_alone(self):
        self.assertEqual(logins.upgrade_faults(OLD, NEW), [])
        # An address may change with the chart: a password may not.
        self.assertEqual(logins.upgrade_faults(OLD, {**NEW, "broker": "elsewhere"}), [])
        self.assertEqual(logins.upgrade_faults(OLD, {**NEW, "runtime-password": "x"}), ["runtime-password changed"])
        self.assertEqual(logins.upgrade_faults(OLD, {**NEW, "extra": "x"}), ["extra added"])
        gone = {k: v for k, v in NEW.items() if k not in ("broker-password", "lake")}
        self.assertEqual(logins.upgrade_faults(OLD, gone), ["broker-password gone", "lake not made"])

    def test_a_stores_password_that_changed_is_named(self):
        self.assertEqual(logins.changed(NEW, dict(NEW)), [])
        self.assertEqual(logins.changed(NEW, {**NEW, "lake-password": "x"}), ["lake"])
        self.assertEqual(logins.changed(OLD, NEW, ["bor"]), ["bor"], "none held before is not unchanged")

    def test_each_store_is_signed_in_as_itself(self):
        pods = [pod(store) for store in logins.STORES]

        def faults(users, pods=pods):
            return logins.signed_in_faults(logins.signed_in(said(**users), pods), pods)
        self.assertEqual(faults(OWN), [])
        self.assertEqual(faults({**OWN, "lake": "bor"}), ["lake-0 is signed in as bor"])
        self.assertEqual(faults({k: v for k, v in OWN.items() if k != "bor"}), ["bor-0 is signed in as nobody"])
        self.assertEqual(faults(OWN, pods[1:]), ["bor has no pod"])
        other = pods + [pod("analytics")]
        self.assertEqual(faults({**OWN, "analytics": "runtime"}, other), ["analytics-0 (analytics) is signed in as runtime"])
        # A copy kept over a rollback, its login refused, beside one served.
        kept = pods + [pod("bor", "bor-kept", "ip-kept", ready=False)]
        self.assertEqual(faults(OWN, kept), ["bor-kept is signed in as nobody"])
        self.assertEqual(faults(OWN, pods + [pod("bor", "bor-old", "ip-old", going=True)]), [])

    def test_the_rolled_back_release_serves_on_the_logins_it_had(self):
        pods = [pod("bor", image="theirs"), pod("lake", image="ours")]

        def faults(pods, before=OLD, **users):
            return logins.rolled_back_faults(logins.signed_in(said(**users), pods), pods, {"theirs"}, before)
        self.assertEqual(faults(pods, bor="runtime"), [])
        self.assertEqual(faults(pods, lake="lake"), ["bor-0 is signed in as nobody"])
        self.assertEqual(faults([pod("bor", image="theirs", ready=False)], bor="runtime"), ["no store's pod is ready"])
        self.assertEqual(faults(pods, bor="bor"), ["bor-0 is signed in as bor"], "its release had no login of its own")
        # A release whose stores had their own before the upgrade: never the shared one again.
        self.assertEqual(faults(pods, NEW, bor="bor"), [])
        self.assertEqual(faults(pods, NEW, bor="runtime"), ["bor-0 is signed in as runtime"])
        self.assertEqual(faults(pods, NEW, bor="lake"), ["bor-0 is signed in as lake"])

    def test_the_two_secrets_are_read_as_one(self):
        def kubectl(kept, *asked):
            if asked[2] not in kept:
                # As kubectl says it: nothing where it is told to, or the run ends.
                self.assertIn("--ignore-not-found", asked, f"{asked[2]} is not there")
                return ""
            return json.dumps({"data": kept[asked[2]]})
        both = {"b": OLD, "b-stores": FOUR}
        self.assertEqual(logins.held(partial(kubectl, both), "b"), logins.digests(NEW))
        self.assertEqual(logins.held(partial(kubectl, {"b": OLD}), "b"), logins.digests(OLD), "the release before has one")
        with self.assertRaises(AssertionError):
            logins.held(partial(kubectl, {"b-stores": FOUR}), "b")

    def over(self, *steps, back="runtime"):
        """The checks over the two Secrets as each step finds them: before,
        upgraded, rolled back (its stores signed in as `back`, or each as
        itself), upgraded again."""
        s, turns, now = Checks(), iter(steps), {}
        pods = [pod(store, image="ghcr.io/x/meridian-runtime:1") for store in logins.STORES]
        users = [said(**OWN), said(**(dict.fromkeys(OWN, back) if back else OWN)), said(**OWN)]

        def kubectl(*asked):
            if "leases.coordination.k8s.io" in asked:
                return json.dumps({"items": []})
            if asked[2] == "b":
                now.clear()
                now.update(next(turns))
            mine = {k: v for k, v in now.items() if (k in FOUR) == (asked[2] == "b-stores")}
            return json.dumps({"data": mine}) if mine else ""
        with mock.patch.object(logins.time, "sleep"):
            each = logins.Logins(s, kubectl, lambda: users[0], lambda: pods, "b", "v9.9.9+gabc")
            each.upgraded()
            users.pop(0)
            each.rolled_back()
            users.pop(0)
            each.upgraded_again()
        self.assertIn("v9.9.9+gabc", " ".join(s.notes), "Helm's version is beside the checks")
        return [what for ok, what in s.said if not ok]

    def test_the_four_live_through_the_rollback_and_the_upgrade_after_it(self):
        self.assertEqual(self.over(OLD, NEW, NEW, NEW), [])
        taken = self.over(OLD, NEW, OLD, NEW)
        self.assertEqual(len(taken), 1, "a rollback that took them, whatever the next upgrade made")
        self.assertIn("bor, conductor, lake, street", taken[0])
        anew = {**NEW, "bor-password": "another"}
        self.assertEqual(len(self.over(OLD, NEW, NEW, anew)), 1)
        self.assertEqual(len(self.over(OLD, NEW, anew, NEW)), 1)
        self.assertEqual(len(self.over(OLD, NEW, {**NEW, "runtime": "x"}, NEW)), 1)
        self.assertEqual(len(self.over(OLD, NEW, NEW, {**NEW, "runtime-password": "x"})), 1)
        # From a release that has the four already (0.1.1057 on).
        self.assertEqual(self.over(NEW, NEW, NEW, NEW, back=None), [])
        self.assertEqual(len(self.over(NEW, NEW, NEW, NEW)), 1, "rolled back onto the shared login")

    def test_the_book_run_ahead_is_given_the_login_it_reads(self):
        held, applied = {"b": OLD, "b-stores": FOUR}, []
        env = [{"name": "MERIDIAN_BROKER_URL", "valueFrom": {"secretKeyRef": {"name": "b-stores", "key": "bor"}}}]
        book = {"spec": {"template": {"metadata": {}, "spec": {"containers": [{"name": "bor", "env": env}]}}}}

        def kubectl(*asked):
            if asked[:2] == ("get", "secret"):
                return json.dumps({"data": held[asked[2]]})
            return json.dumps(book if asked[:2] == ("get", "deployment") else {"status": {}})
        with mock.patch.object(logins.time, "sleep"):
            ahead = logins.Ahead(Checks(), kubectl, lambda text: applied.append(json.loads(text)), lambda _: "", "b", "b-bor")
            ahead._one("running", logins.AHEAD)
        self.assertEqual(applied[0]["data"], {"bor": FOUR["bor"]})
        read = applied[1]["spec"]["containers"][0]["env"][0]["valueFrom"]["secretKeyRef"]
        self.assertEqual(read, {"name": logins.AHEAD, "key": "bor"})

    def test_a_lease_is_held_by_a_pod_of_the_new_release(self):
        def judged(holder):
            lease = {"metadata": {"name": "bor"}, "spec": {"holderIdentity": holder, "leaseTransitions": 3}}
            pods = [pod("bor", "new"), pod("bor", "old", image="theirs"), pod("bor", "going", going=True)]
            return logins.seats([lease], pods, {"theirs"})
        self.assertEqual(judged("new_1"), ({"bor": 3}, []))
        for holder in ("old", "going", "gone"):
            self.assertEqual(judged(f"{holder}_1")[1], [f"bor is held by {holder}"])
        self.assertEqual(judged("")[1], ["bor is held by nobody"])

    # As a pod logs them (PR CI, 2026-12-27, .e2e-cluster.log).
    CONNECTED = "2026-12-27T03:56:14.794502Z \x1b[32m INFO\x1b[0m \x1b[2masync_nats\x1b[0m\x1b[2m:\x1b[0m event: connected"
    LOST = CONNECTED.replace("connected", "disconnected")
    REFUSED = ('2026-12-27T03:55:43.280347Z  INFO async_nats: event: server error: nats: Permissions Violation for Publish '
               'to "platform.config.query.read-owner-map.analytics.any"')
    SAID = 'Permissions Violation for Publish to "platform.config.query.read-owner-map.analytics.any"'

    def refusals(self, *lines):
        return logins.refusals_on_its_connection("\n".join(lines))

    def test_a_second_clients_connecting_ends_no_refusal_of_the_first(self):
        # In ha the lake's writer and analytics each open one.
        self.assertEqual(self.refusals(self.CONNECTED, self.REFUSED, self.CONNECTED, "INFO up"), [self.SAID])

    def test_a_pod_is_refused_nothing_after_its_last_connection(self):
        connected, refused = self.CONNECTED, self.REFUSED
        self.assertEqual(self.refusals(connected, refused, self.LOST, connected, "INFO up"), [])
        self.assertEqual(self.refusals(refused, self.LOST, connected, refused, refused.upper())[0], self.SAID)
        self.assertEqual(len(self.refusals(refused, self.LOST, connected, refused, refused.upper())), 2)
        # A log that says no connection lost is judged whole.
        self.assertEqual(len(self.refusals(refused, connected, refused)), 2)

        def of(component):
            return "analytics:ours" if component == "analytics-worker" else "ours"
        ours = pod("bor", "bor-0", image="ours")
        ours["spec"]["containers"] = [{"name": "bor", "image": "ours"}, {"name": "beside", "image": "other"}]
        old, going = pod("bor", "old", image="theirs"), pod("bor", "going", image="ours", going=True)

        def judged(text):
            return logins.refusal_faults([ours, old, going], of, {("bor-0", "bor"): text}.get)
        self.assertEqual(judged(connected), ([], 1))
        self.assertEqual(judged(f"{connected}\n{refused}")[0], [f"bor-0/bor: {self.SAID} (1 such lines)"])
        self.assertEqual(judged(None)[0], ["bor-0/bor: its log was not read"])
        self.assertEqual(logins.refusal_faults([old], of, {}.get), (["no pod runs this release"], 0))
        # Analytics has an image of its own, and is read by it.
        its = [pod("analytics-worker", "new", image="analytics:ours"), pod("analytics-worker", "old", image="analytics:theirs"),
               pod("analytics-worker", "odd", image="ours")]
        for one in its:
            one["spec"]["containers"][0]["name"] = "analytics-worker"

        def read(text):
            return logins.refusal_faults([ours, *its], of, {("bor-0", "bor"): connected, ("new", "analytics-worker"): text}.get)
        self.assertEqual(read(connected), ([], 2))
        self.assertEqual(read(f"{connected}\n{refused}")[0], [f"new/analytics-worker: {self.SAID} (1 such lines)"])
        self.assertEqual(read(None)[0], ["new/analytics-worker: its log was not read"])

    def test_a_refused_login_is_a_refusal_until_a_connection_is_made(self):
        # On no connection, so nothing is refused on one (the review of 2026-12-27, R2).
        login = ('2026-12-27T06:06:14.101Z \x1b[31mERROR\x1b[0m \x1b[2mmeridian_bus::nats::login\x1b[0m\x1b[2m:\x1b[0m '
                 "the broker refused this member's login \x1b[3muser\x1b[0m\x1b[2m=\x1b[0m\"conductor\"")
        said = "the broker refused this member's login"
        self.assertEqual([one[:len(said)] for one in self.refusals(self.CONNECTED, self.LOST, login)], [said])
        self.assertEqual(len(self.refusals(login)), 1, "at a process's first connection")
        self.assertEqual(len(self.refusals(self.CONNECTED, self.LOST, login, self.LOST)), 1, "another client's loss ends none")
        self.assertEqual(self.refusals(self.LOST, login, self.CONNECTED, "INFO up"), [], "a login taken since")
        # A subscription's refusal is read as it was: a connection made after it ends nothing.
        self.assertEqual(self.refusals(self.LOST, login, self.CONNECTED, self.REFUSED, self.CONNECTED), [self.SAID])
        launcher = pod("launcher", image="ours")
        launcher["spec"]["containers"][0]["name"] = "launcher"
        faults, read = logins.refusal_faults([launcher], lambda _: "ours",
                                             lambda _: "\n".join((self.CONNECTED, self.LOST, login)))
        self.assertEqual((len(faults), read), (1, 1))
        self.assertIn(said, faults[0])

    def test_what_the_pod_said_is_kept_without_a_url(self):
        text = "INFO up\nWARN nats://bor:secret@broker:4222 refused\nWARN nats://bor:secret@broker:4222 refused\n"
        self.assertEqual(logins.told(text), ["INFO up", "WARN nats://... refused"])


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
