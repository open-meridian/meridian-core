"""rollout.py's own tests, no cluster: `python3 e2e/cluster/rollout.py --self-test`
(make e2e-harness-check). Each helper is held to a planted violation: a
rollout unfinished, a rollback not refused as ruled, a lease not kept, a
generation floor that does not stand. Beside rollout.py, not in it, since
that file is held under the size limit (S2)."""

import json
import os
import re
import sqlite3
import sys
from unittest import mock

import ended_ahead_self_test
import moved_self_test
import rolls_lapsed_self_test
import rolls_login_self_test
import rolls_self_test
import rolls_times_self_test

from rollout import *  # noqa: F401,F403  (the helpers under test, by the names rollout.py gives them)


with open(os.path.join(CHECKOUT, "deploy", "contract", "topics.json"), encoding="utf-8") as _contract:
    TOPICS = json.load(_contract)


def across_the_grammar_each_unready_pod_is_held_to_a_named_reason(holds):
    """A rollback across the bus's grammar change (Q80; decisions log
    2026-12-18): each pod not ready is held to a schema ahead of it or to
    the upgraded broker's refusal, by what it said, planted both ways."""
    ours, theirs = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:6bd95d0"
    refusal = ('ERROR meridian_bus::nats: the broker refused a subscription error=Permissions Violation for '
               'Subscription to "platform.reference.query.read-instrument"')

    def workload(component, *args, **kwargs):
        item = deployment(component, *args, **kwargs)
        item["metadata"]["labels"] = {"meridian.dev/component": component}
        return item

    def copy(name, component, image, ready, restarts=0, phase="Running"):
        return {"metadata": {"name": name, "labels": {"meridian.dev/component": component}},
                "spec": {"containers": [{"name": component, "image": image}]},
                "status": {"phase": phase, "containerStatuses": [{"name": component, "restartCount": restarts,
                                                                  "state": {"running": {}}}],
                           "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}

    def kept(component):
        return [copy(f"{component}-new-a", component, ours, True), copy(f"{component}-new-b", component, ours, True)]

    def back(component, ready=False, **state):
        return copy(f"{component}-old-x", component, theirs, ready, **state)
    # ha, nothing moved: the instrument store's rollout stalled at its first
    # rolled-back pod, which the upgraded broker refused; the launcher's won
    # the race and rolled out; the conductor's too, so the dashboard did.
    stalled = workload("instrument", 2, 1, 2, total=3, strategy=SURGE)
    rest = [workload("launcher", 2, 2, 2, strategy=SURGE), workload("conductor", 2, 2, 2, strategy=SURGE),
            workload("dashboard", 2, 2, 2, strategy=NO_SURGE)]
    served = [back("conductor", True), back("launcher", True), back("dashboard", True)]
    state = {"deployments": rest + [stalled], "statefulsets": [], "ours": ours,
             "pods": served + kept("instrument") + [back("instrument")], "said": {"instrument-old-x": refusal}}

    def judged(want, what, moved=(), across=True, **planted):
        why = refused_as_ruled(list(moved), **{**state, **planted}, across=across)
        holds(not why, want, f"across the grammar change, {what} ({why or 'held to its reasons'})")
    judged(True, "a rolled-back pod the upgraded broker refused, by its log, its rollout stalled")
    judged(True, "every pod ready and every workload rolled out",
           deployments=rest + [workload("instrument", 2, 2, 2, strategy=SURGE)],
           pods=served + [back("instrument", True)], said={})
    judged(False, "a pod not ready for a third reason", said={"instrument-old-x": "the key could not be read"})
    judged(False, "a pod not ready whose log was not read", said={})
    # The review of PR 254's merge, F4: the published release is subscribed
    # again on its next connection (nats/refused.rs), so a refusal is a
    # reason only where the pod has lost no connection since it was said.
    again, lost = "INFO async_nats: event: connected", "INFO async_nats: event: disconnected"
    judged(False, "a pod refused once, disconnected, connected again, then not ready for another cause",
           said={"instrument-old-x": f"{refusal}\n{lost}\n{again}\nERROR the key could not be read"})
    judged(True, "a pod refused again on the connection it has now",
           said={"instrument-old-x": f"{refusal}\n{lost}\n{again}\n{refusal}"})
    # The review of 2026-12-23, F7: the lake's writer in ha opens a second
    # client once it has subscribed, which says "connected" too.
    judged(True, "a pod refused, a second client of its connected after, none lost",
           said={"instrument-old-x": f"{again}\n{refusal}\n{again}\nINFO the write-ahead stream"})
    # The third round of 2026-12-23: the kept writer, stepped down, is an
    # upgraded pod not ready, restarted exactly once, until it is removed.
    cause = 'ERROR stepping down: this member no longer writes why="the broker refuses this writer\'s subscriptions"'

    def stepped(restarts=1, exit_code=75):
        pod = copy("instrument-new-a", "instrument", ours, False, restarts=restarts)
        pod["status"]["containerStatuses"][0]["lastState"] = {"terminated": {"exitCode": exit_code}}
        return pod
    both = {"instrument-old-x": refusal, "instrument-new-a": cause}
    judged(True, "the kept writer of the upgraded release, stepped down once and not ready",
           pods=served + [stepped(), back("instrument")], said=both)
    judged(False, "an upgraded pod restarted twice", pods=served + [stepped(restarts=2), back("instrument")], said=both)
    judged(False, "an upgraded pod ended with 1", pods=served + [stepped(exit_code=1), back("instrument")], said=both)
    judged(False, "an upgraded pod that ended with 75 not saying why",
           pods=served + [stepped(), back("instrument")], said={"instrument-old-x": refusal})
    # A store that signs in as itself is refused at its login, and says that cause.
    seats = [workload("launcher", 2, 2, 2, strategy=SURGE), workload("instrument", 2, 2, 2, strategy=SURGE),
             workload("dashboard", 2, 2, 2, strategy=NO_SURGE), workload("conductor", 2, 1, 1, total=3, strategy=SURGE)]
    pod = stepped()
    pod["metadata"] = {"name": "conductor-new-a", "labels": {"meridian.dev/component": "conductor"}}
    for want, said_so in ((True, cause.replace("subscriptions", "login")), (False, cause)):
        judged(want, f"the conductor's kept writer stepped down, saying {said_so}", deployments=seats,
               pods=[back("launcher", True), back("instrument", True), back("dashboard", True), pod, back("conductor")],
               said={"conductor-old-x": refusal, "conductor-new-a": said_so})
    judged(False, "the instrument store's kept writer saying a refused login's cause",
           pods=served + [stepped(), back("instrument")], said={**both, "instrument-new-a": cause.replace("subscriptions", "login")})
    judged(False, "a pod of the upgraded release not ready",
           pods=served + [copy("instrument-new-a", "instrument", ours, False), back("instrument")])
    judged(False, "a refused pod that is not Running", pods=served + kept("instrument")
           + [back("instrument", phase="Pending")])
    judged(False, "a rollout still going, no pod of it not ready", pods=served + kept("instrument"))
    judged(False, "a StatefulSet's update unfinished",
           statefulsets=[{"metadata": {"name": "database", "generation": 3},
                          "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
                          "status": {"observedGeneration": 3, "replicas": 3, "updatedReplicas": 3,
                                     "readyReplicas": 3, "currentRevision": "a", "updateRevision": "b"}}])
    judged(False, "the same refused pod where the rollback crosses no grammar change", across=False)
    # No rolled-back copy of the conductor ready: the dashboard's copy made
    # on the rolled-back release waits on it, up and never restarted.
    waits = {**state, "deployments": [workload("conductor", 2, 1, 2, total=3, strategy=SURGE),
                                      workload("dashboard", 2, 1, 1, strategy=NO_SURGE)],
             "pods": kept("conductor") + [back("conductor"), copy("dashboard-new-a", "dashboard", ours, True),
                                          back("dashboard")],
             "said": {"conductor-old-x": refusal}}
    judged(True, "the dashboard waiting on a conductor the broker refused", **waits)
    judged(False, "the waiting dashboard restarted", **{**waits, "pods": waits["pods"][:-1]
                                                        + [back("dashboard", restarts=2)]})
    judged(False, "the conductor not ready for a third reason, the dashboard waiting on it", **{**waits, "said": {}})
    judged(False, "the dashboard not ready beside a rolled-back conductor that is",
           **{**waits, "deployments": [workload("conductor", 2, 2, 2, strategy=SURGE), waits["deployments"][1]],
              "pods": [back("conductor", True)] + waits["pods"][3:], "said": {}})
    # What crosses it: the published broker grants a request topic whole.
    topics = request_topics({"rows": [{"topic": "platform.reference.query.read-instrument", "subject_form": "request"},
                                      {"topic": "platform.lake.event.row-written", "subject_form": "event"}]})
    four = 'allow: ["platform.reference.query.read-instrument"]'
    six = 'allow: ["platform.reference.query.read-instrument.*.*"]'
    holds(topics == ["platform.reference.query.read-instrument"], True, f"the request topics are read ({topics})")
    holds(crosses_the_grammar(four, six, topics), True, "four tokens published, six here: the grammar change")
    holds(crosses_the_grammar(six, six, topics), False, "six tokens on both: no grammar change")
    holds(crosses_the_grammar("", six, topics), False, "the published broker's permissions not read: not judged across")
    crossed, read = rolls_back_across_the_grammar(f'subscribe: {{ allow: ["{request_topics(TOPICS)[0]}"] }}')
    holds(crossed, True, f"a broker granting one of this checkout's request topics whole is across it ({read})")
    with open(os.path.join(CHECKOUT, "deploy", "nats", "permissions.conf"), encoding="utf-8") as generated:
        crossed, read = rolls_back_across_the_grammar(generated.read())
    holds(crossed, False, f"this checkout's own broker is not ({read})")
    # The plain arm and host paths pass it on, restart nothing while rolled
    # back, and assert the second upgrade whatever was crossed.
    with open(os.path.join(CHECKOUT, "e2e", "cluster", "run.py"), encoding="utf-8") as source:
        harness = source.read()
    arm = harness.split("def rolled_back_to_published(", 1)[1].split("\ndef ", 1)[0]
    back, again = arm.split('"upgraded again over', 1)
    holds('moved, across=across)' in back and "conductor_down(moved, across)" in back, True,
          "the plain arm judges the rollback across the grammar change, and reads a refused conductor as down")
    holds(any(said in back for said in ('"restart"', '"delete"')), False, "the plain arm restarts nothing")
    holds("across" in again, False, "the plain arm's second upgrade is asserted whole")
    hosts = harness.split('print("H2: rolled back by', 1)[1].split('print("H3:', 1)[0]
    holds(hosts.count("across=across)") == 1 and "across=True)" in hosts
          and "conductor_down(moved, across, namespace, release)" in hosts
          and not any(said in hosts for said in ('"restart"', '"delete"')), True,
          "host paths judges it the same, and restarts nothing")
    # The wait ends on it with nothing moved, and its read takes the log of
    # a pod not ready, the lines that name its reason kept.
    half = ["instrument: 1 of 2 on the new template"]
    asked = []

    def read(*args, **more):
        asked.append(more)
        return half, [], {"instrument-old-x": refusal}
    ended, left, told = rollback_settled("ns", "fo", [], ours, 0, read=read, across=True)
    holds((ended, left, asked) == ("refused as ruled", half, [{"across": True}]), True,
          f"the wait ends held to its reasons, nothing moved ({ended!r}, {left}, {asked})")
    holds(refusal_said({"instrument-old-x": f"{refusal}\n{refusal} again"}) == [f"instrument-old-x: {refusal}"], True,
          "and a refused pod's first line saying so is kept to be said")
    login = "ERROR meridian_bus::nats::login: the broker refused this member's login user=\"conductor\""
    holds(refusal_said({"conductor-new-a": f"INFO up\n{login}\n{login} again"}) == [f"conductor-new-a: {login}"], True,
          "and so is one whose login was refused")

    class Answered:
        def __init__(self, stdout):
            self.returncode, self.stdout, self.stderr = 0, stdout, ""
    logged = []

    def cluster(args, **_):
        if args[3] == "get":
            return Answered(json.dumps({"items": {"deployments": state["deployments"], "statefulsets": [],
                                                  "pods": state["pods"]}[args[4]]}))
        logged.append(args[4])
        return Answered("\n".join([refusal] + [f"line {n}" for n in range(60)]))
    whole, why, told = rollback_read("ns", "fo", [], ours, run=cluster, across=True)
    holds(bool(whole) and not why and logged == ["instrument-old-x"]
          and told["instrument-old-x"].splitlines()[0] == refusal and len(told["instrument-old-x"].splitlines()) == 41,
          True, f"the read takes the log of the one pod not ready, its reason's line kept ({logged}; {why})")
    logged.clear()
    holds(bool(rollback_read("ns", "fo", [], ours, run=cluster)[1]) and not logged, True,
          "and across no grammar change reads no such log and holds the release to rolling out")


def a_restarted_containers_last_words_are_read_at_the_check(holds):
    """An in-place upgrade's "no container restarted" (PR CI 51298530781:
    the instrument and street stores' upgraded pods restarted once, and the
    rollback after replaced both before any log was kept): each restarted
    container is named, and what it said before it restarted is read then,
    by `kubectl logs --previous`."""
    def pod(name, restarts, init=0):
        return {"metadata": {"name": name},
                "status": {"initContainerStatuses": [{"name": "wait", "restartCount": init}],
                           "containerStatuses": [{"name": "store", "restartCount": restarts}]}}
    found = restarted([pod("street-new", 1), pod("lake-new", 0), pod("instrument-new", 2, init=1), {
        "metadata": {"name": "pending"}, "status": {}}])
    holds(found == [("instrument-new", "store", 2), ("instrument-new", "wait", 1), ("street-new", "store", 1)], True,
          f"each restarted container, an init container too, and no other ({found})")
    asked = []

    class Answered:
        def __init__(self, stdout, stderr=""):
            self.stdout, self.stderr, self.returncode = stdout, stderr, 0 if stdout else 1

    def logs(args, **_):
        asked.append(args)
        if "instrument-new" in args:
            return Answered("", "Error from server (BadRequest): previous terminated container not found")
        return Answered("\n".join(f"line {n}" for n in range(3))
                        + "\n\x1b[31mERROR\x1b[0m stepping down: this member no longer writes\n")
    said = last_words("ns", found[1:], run=logs)
    holds(asked == [["kubectl", "--namespace", "ns", "logs", name, "-c", container, "--previous", "--timestamps",
                     "--tail=40"] for name, container in (("instrument-new", "wait"), ("street-new", "store"))], True,
          f"the container before this one is asked, of each restarted container alone ({asked})")
    holds(said[-1] == "street-new/store: ERROR stepping down: this member no longer writes" and len(said) == 5, True,
          f"its last lines kept under its name, the colours gone ({said})")
    holds(said[0].startswith("instrument-new/wait: nothing read: ") and "not found" in said[0], True,
          f"one whose words are gone is said so ({said[0]})")
    holds(last_words("ns", [], run=logs) == [] and len(asked) == 2, True, "nothing restarted: nothing asked")


def the_right_to_the_floor_is_held_with_it(holds):
    """A rollback to a chart from before the floor (CI's first across the
    record, 2026-12-25): the ConfigMap kept, its Role and RoleBinding
    deleted, and the upgraded pods left up refused the floor."""
    floor = "trial-meridian-runtime-generation-floor"
    rules = [{"apiGroups": [""], "resources": ["configmaps"], "resourceNames": [floor], "verbs": ["get", "update"]}]
    manifest = "".join(f"---\n# Source: x/templates/generation-floor.yaml\napiVersion: v1\nkind: {kind}\nmetadata:\n"
                       f"  name: {floor}\n" for kind in ("ConfigMap", "Role", "RoleBinding"))

    def pod(component, account, told=True, going=False):
        return {"metadata": {"name": f"{component}-0", "labels": {"meridian.dev/component": component},
                             **({"deletionTimestamp": "now"} if going else {})},
                "spec": {"serviceAccountName": account, "containers": [
                    {"name": component, "env": [{"name": FLOOR_TOLD if told else "OTHER", "value": floor}]}]}}
    kept = [pod("lake", "trial-member"), pod("bor", "trial-member"), pod("dashboard", "default", told=False)]

    def cluster(pods=kept, gone=(), no_account=(), owner="trial", bound=("trial-member",), verbs=("get", "update"), listed=manifest,
                live=rules):
        def answered(args, **_):
            done = lambda said, code=0: type("Done", (), {"returncode": code, "stdout": said, "stderr": "" if code == 0 else said})()
            if args[1:3] == ["get", "manifest"]:
                return done(listed)
            verb, what = args[3], args[4]
            if verb == "auth":
                account, asked_for = args[-1].rsplit(":", 1)[1], args[5]
                may = args[6] == f"configmaps/{floor}" and account in bound and asked_for in verbs
                return done("yes\n") if may else done("no\n", 1)
            if verb == "create":
                return done(json.dumps({"rules": rules}))
            if what == "pods":
                return done(json.dumps({"items": list(pods)}))
            if what == "serviceaccount":
                return done("NotFound", 1) if args[5] in no_account else done(json.dumps({"metadata": {"name": args[5]}}))
            return done("NotFound", 1) if what in gone else done(json.dumps(
                {"metadata": {"annotations": {"meta.helm.sh/release-name": owner}}, "rules": live}))
        return answered

    def left(due=("bor", "lake"), adopted=False, **given):
        return floor_grant("ns", "trial-meridian-runtime", "trial", due, adopted, run=cluster(**given))
    holds(left() == ([], ["bor as trial-member", "lake as trial-member"]), True,
          f"the right kept: held, each pod asked for named, the one told no floor not ({left()})")
    holds(left(adopted=True)[0], False, "adopted, the manifest listing all three and the rules its own: held")
    for what, given, words in (
            ("the Role gone", {"gone": ("role",)}, f"no role {floor}"),
            ("the RoleBinding gone", {"gone": ("rolebinding",)}, f"no rolebinding {floor}"),
            ("another release's", {"owner": "other"}, "other release's"),
            ("a binding that names another account", {"bound": ("trial-conductor",)}, "trial-member may not get"),
            ("a Role that lost its write", {"verbs": ("get",)}, "trial-member may not update"),
            # The API server says yes of a name, whether an account has it.
            ("an account deleted, its name still granted", {"no_account": ("trial-member",)},
             "no serviceaccount trial-member is read"),
            ("no pod left up, one due", {"pods": []}, "no pod of lake is told"),
            ("the one due going", {"pods": [pod("lake", "trial-member", going=True), pod("bor", "trial-member")]},
             "no pod of lake is told"),
            ("one not told", {"pods": [pod("lake", "trial-member", told=False), pod("bor", "trial-member")]},
             "no pod of lake is told"),
            ("a manifest without the RoleBinding", {"adopted": True, "listed": manifest.rsplit("---", 1)[0]},
             f"lists no RoleBinding {floor}"),
            ("rules that are not the chart's", {"adopted": True, "live": [{**rules[0], "verbs": ["get"]}]},
             "rules are not the manifest's")):
        why = left(**given)[0]
        holds(any(words in line for line in why), True, f"{what}: named ({why})")
    holds(left(due=(), pods=[]), True, "nothing due and nothing told, as a single copy's rollback: read, no pod asked for")
    holds(left(due=(), pods=[])[0], False, "and nothing against it")


def each_pod_not_ready_is_named_with_its_last_line(holds):
    """A wait that ends names the clause that failed, a broker pod, and the
    cause was in stores it did not name (CI's rollback, 2026-12-25)."""
    def pod(name, ready, phase="Running", init=(), containers=()):
        return {"metadata": {"name": name}, "status": {
            "phase": phase, "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
            "initContainerStatuses": list(init), "containerStatuses": list(containers)}}
    waits = {"waiting": {"reason": "ImagePullBackOff", "message": "Back-off pulling image x"}}
    finished = {"terminated": {"reason": "Completed", "exitCode": 0}}
    pods = [pod("lake-0", False), pod("street-0", True), pod("bor-0", False, "Pending"),
            pod("migrate", False, "Succeeded"),
            # Its init container has ended well, and its own cannot start:
            # kubectl prints the first's line, then fails on the second.
            pod("config-0", False, "Pending", [{"name": "wait", "state": finished}], [{"name": "config", "state": waits}]),
            # Started again a moment ago, nothing said yet.
            pod("instrument-0", False, "Running", (), [{"name": "instrument", "state": {"running": {}}, "lastState": {
                "terminated": {"reason": "OOMKilled", "exitCode": 137}}}])]
    said = {"lake-0": ("[pod/lake-0/lake] may not read the floor\n[pod/lake-0/wait] done\n", "", 0),
            "bor-0": ("", "no log", 0), "instrument-0": ("", "", 0),
            "config-0": ("[pod/config-0/wait] done\n",
                         'Error from server (BadRequest): container "config" is waiting to start: image can\'t be pulled', 1)}

    def answered(args, **_):
        out, err, code = (json.dumps({"items": pods}), "", 0) if args[3] == "get" else said[args[4]]
        return type("Done", (), {"returncode": code, "stderr": err, "stdout": out})()
    found = not_ready_said("ns", "trial", run=answered)
    holds(found[:3] == ["lake-0 (Running) not ready: [pod/lake-0/lake] may not read the floor",
                        "lake-0 (Running) not ready: [pod/lake-0/wait] done",
                        "bor-0 (Pending) not ready: nothing read of it: no log"], True,
          f"each pod not ready, and its last lines; the ready one and the finished Job's not ({found})")
    holds([line for line in found if line.startswith("config-0")] == [
        "config-0 (Pending) not ready: config waits: ImagePullBackOff (Back-off pulling image x)",
        "config-0 (Pending) not ready: [pod/config-0/wait] done",
        "config-0 (Pending) not ready: its logs not all read: Error from server (BadRequest): "
        'container "config" is waiting to start: image can\'t be pulled'], True,
        f"a container that cannot start, beside an init container's line: both, and why it waits ({found})")
    holds("instrument-0 (Running) not ready: instrument ended before: OOMKilled, exit code 137" in found, True,
          f"a container started again that has said nothing yet: how its last one ended ({found})")


def self_test():
    failed = []

    def case(said, want, what):
        if bool(said) != want:
            failed.append(f"{what}: {'unfinished' if want else 'finished'} was wanted, it said {said or 'finished'}")

    # The dashboard as PR CI 44604574060 met it: two copies, one replaced
    # and ready, one old still serving -- Available, and not rolled out.
    case(unfinished([deployment("dashboard", 2, 1, 1)], []), True,
         "two copies, one on the new template")
    case(unfinished([deployment("dashboard", 2, 2, 1)], []), True,
         "both on the new template, one not yet ready")
    case(unfinished([deployment("dashboard", 2, 2, 2, total=3)], []), True,
         "an old pod left beside two new ones")
    case(unfinished([deployment("dashboard", 2, 2, 2, generation=2, observed=1)], []), True,
         "a new template its controller has not seen")
    case(unfinished([deployment("dashboard", 2, 2, 2)], []), False,
         "both copies on the new template and ready")
    set_rolling = {"metadata": {"name": "database", "generation": 3},
                   "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
                   "status": {"observedGeneration": 3, "replicas": 3, "updatedReplicas": 3, "readyReplicas": 3,
                              "currentRevision": "a", "updateRevision": "b"}}
    case(unfinished([], [set_rolling]), True, "a StatefulSet whose update is not finished")
    on_delete = {**set_rolling, "spec": {"replicas": 3, "updateStrategy": {"type": "OnDelete"}}}
    case(unfinished([], [on_delete]), False, "an OnDelete StatefulSet, which rolls only as its pods are deleted")
    case(unfinished([], [{**set_rolling, "status": {**set_rolling["status"], "currentRevision": "b"}}]), False,
         "a StatefulSet rolled out")

    def pod(name, component, ready, uid="u", revision="a", phase="Running", restarts=0, state=None):
        return {"metadata": {"name": name, "uid": uid,
                             "labels": {"meridian.dev/component": component, "controller-revision-hash": revision}},
                "status": {"phase": phase, "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                           "containerStatuses": [{"name": component, "restartCount": restarts,
                                                  "state": state or {"running": {}}}]}}

    def holds(said, want, what):
        if bool(said) != want:
            failed.append(f"{what}: {want} was wanted, it said {said!r}")

    # The enforced install as PR CI 48154522731 met it, no wizard answered:
    # no database member, and bor, instrument, lake and street waiting on
    # its address. Not Ready; nor is one whose pods are all Ready with no
    # database member, which no first run has reached.
    before_first_run = ([pod(f"trial-{c}-x", c, False) for c in ("bor", "instrument", "lake", "street")]
                        + [pod(f"trial-{c}-x", c, True) for c in ("conductor", "dashboard", "broker")])
    holds(every_pod_ready(before_first_run, ("database",)), False, "four pods waiting on the database's address")
    holds(every_pod_ready([p for p in before_first_run if pod_ready(p)], ("database",)), False,
          "every pod Ready, and no member of the database")
    through = [pod(f"trial-{c}-x", c, True) for c in ("bor", "lake", "conductor", "database")]
    holds(every_pod_ready(through + [pod("trial-first-run-x", "first-run", False, phase="Succeeded")],
                          ("database",)), True, "through first run, its Job ended")
    holds(every_pod_ready(through + [pod("trial-migrate-x", "migrate", False, phase="Failed")], ("database",)),
          False, "a Job's pod that failed")
    wanted = {"conductor": "10001", "database": "70"}
    holds(own_users({("conductor", "c-1"): "10001", ("database", "d-0"): "70"}, wanted), True,
          "the conductor as 10001 and the database as 70")
    holds(own_users({("conductor", "c-1"): "10001", ("database", "d-0"): "0"}, wanted), False,
          "the database as root")
    holds(own_users({("conductor", "c-1"): "10001"}, wanted), False, "no member of the database to ask")
    # A conductor first run's rollout replaced, still listed while it goes:
    # asked, it reads "unread", and the install is not held to it.
    listed = [pod("c-1", "conductor", True), pod("c-0", "conductor", False),
              pod("c-9", "conductor", False, phase="Pending")]
    listed[1]["metadata"]["deletionTimestamp"] = "2026-12-08T21:00:00Z"
    said = {"c-1": "10001", "c-0": "unread", "c-9": "unread"}
    holds(own_users({("conductor", p["metadata"]["name"]): said[p["metadata"]["name"]] for p in listed}
                    | {("database", "d-0"): "70"}, wanted), False, "a going conductor asked with the one that stays")
    holds(own_users({("conductor", p["metadata"]["name"]): said[p["metadata"]["name"]] for p in staying(listed)}
                    | {("database", "d-0"): "70"}, wanted), True, "only the conductor that stays asked")
    holds(own_users({("conductor", "c-1"): "unread", ("database", "d-0"): "70"}, wanted), False,
          "a conductor that could not be asked")

    # The same run's plain upgrade and host paths.
    # A Job the harness made from the release's CronJob, left, is a Job
    # from before the revision; the harness's own are the ones it sweeps.
    holds(harness_made(["e2e-backup-before", "trial-meridian-runtime-migrate-4", "e2e-push-after", "e2e-upload",
                        "trial-meridian-runtime-backup-29417280"]),
          True, "the harness's own Jobs are named")
    holds(harness_made(["e2e-backup-before", "trial-meridian-runtime-migrate-4", "e2e-push-after"])
          == ["e2e-backup-before", "e2e-push-after"], True, "and only those")
    holds(harness_made(["trial-meridian-runtime-migrate-4", "trial-meridian-runtime-backup-29417280"]), False,
          "none of the release's is the harness's")
    # backup.keep 1 is also how many base backups the archive keeps: the
    # one taken now is there in place of the one taken before.
    holds(expired_in_place(["20261208-230258F"], ["20261208-230604F"]), True, "the new base backup in place of the old")
    holds(expired_in_place(["20261208-230258F"], ["20261208-230258F", "20261208-230604F"]), False,
          "the one taken before still listed: not expired")
    holds(expired_in_place(["20261208-230258F"], ["20261208-230258F"]), False, "no new base backup")
    holds(expired_in_place([], ["20261208-230604F"]), False, "none taken before")
    holds(expired_in_place(["20261208-230258F"], []), False, "none now")
    holds(expired_in_place([], []), False, "none at all, as before first run")
    # Helm 4 applies a release as it last applied it, and refuses
    # --force-conflicts over a revision a Helm 3 made ("forceConflicts
    # enabled when serverSideApply disabled").
    holds(applied_on_server('{"name": "trial", "applyMethod": "ssa"}'), True, "a revision applied on the server")
    holds(applied_on_server('{"name": "trial", "applyMethod": "csa"}'), False, "a revision merged on the client")
    holds(applied_on_server('{"name": "trial"}'), False, "a revision a Helm 3 made, which records no method")
    for unread in ("", "not json", "[]", '{"applyMethod": 3}'):
        try:
            applied_on_server(unread)
            failed.append(f"helm's metadata {unread!r} was read as an answer")
        except ValueError:
            pass
    # An image the upgrade's checks read is pushed before the upgrade, by
    # the run's own order (e2e/cluster/run.py, the upgrade arm of main).
    arm = ["published_again(s)", "pushed_before(s)", "upgraded(s)", "registry_after_the_upgrade(s)"]
    holds(first_before(arm, "pushed_before(", "upgraded("), True, "the push comes before the upgrade")
    holds(first_before(["upgraded(s)", "registry_after_the_upgrade(s)"], "pushed_before(", "upgraded("), False,
          "no push before the upgrade, as PR CI 48178530238 ran it")
    holds(first_before(["upgraded(s)", "pushed_before(s)"], "pushed_before(", "upgraded("), False,
          "the push after the upgrade")
    import os
    harness = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.py")).read()

    def part(begins, ends):
        return harness.partition(begins)[2].partition(ends)[0]
    arm = part("    if UPGRADE_FROM:\n        # A plugin as the launcher leaves one", "return verdict(s)").splitlines()
    holds(first_before(arm, "pushed_before(", "upgraded("), True, "run.py pushes e2e/busybox:1 before its upgrade")
    holds("e2e/busybox:1" in part("def pushed_before(", "\ndef "), True,
          "and what it pushes there is the tag the upgrade's check reads")
    # Host paths goes through first run by the wizard: no address the
    # platform is not at, and no member of the database scaled by hand.
    hostpath = part("def on_host_paths(", "\ndef rolled_back(s)")
    holds("http://127.0.0.1:9" in hostpath, False, "host paths installs with the platform's address")
    holds('"scale", "statefulset"' in hostpath, False, "host paths never scales the database by hand")
    holds("/first-run/apply" in hostpath, True, "host paths answers the wizard")
    # Root wrote its volumes: the published chart is installed with the
    # conductor and the database kept as root, the first upgrade leaves that
    # out, reusing no value, and the second puts it back.
    helms = [hostpath.partition(begins)[2].partition(")\n")[0] for begins in (
        'installed = helm("install"', 'up = helm("upgrade", release, CHART', 'kept = helm("upgrade", release, CHART')]
    holds(["*kept_as_root" in said for said in helms] == [True, False, True], True,
          "host paths keeps root at its install and its last upgrade, not at the upgrade between")
    holds('"--reset-values"' in helms[1] and "reuse" not in helms[1], True, "and that one reuses no value")
    kept = hostpath.partition("kept_as_root = [")[2].partition("]")[0]
    holds(all(f'"{value}"' in kept for value in (
        "conductor.runAsUser=0", "database.runAsUser=0", "podSecurityContext.runAsNonRoot=false")), True,
        "host paths' root: the conductor, the database, and no pod held to runAsNonRoot")
    makefile = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "Makefile")).read()
    target = makefile.partition("\ne2e-cluster-host-paths:\n")[2].partition("\n\n")[0]
    holds("E2E_UPGRADE_FROM=$(E2E_PUBLISHED_CHART)" in target and "E2E_UPGRADE_VERSION" not in target, True,
          "host paths starts from the chart the other upgrade runs start from")

    # A store moved that is not ruled ends the arm before its rollback, every
    # moved store said first (amendment 5 of 2026-12-12; debug-236): each
    # harness's moved_by_the_upgrade, run on what the database answers.
    class Card:
        def __init__(self):
            self.notes, self.failed = [], []

        def note(self, line):
            self.notes.append(line)

        def check(self, ok, line):
            if not ok:
                self.failed.append(line)
    this = sys.modules["rollout"]
    failover = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "failover", "run.py")).read()
    for name, text, ends in (("cluster", harness, "\ndef rolled_back_as_ruled("),
                             ("failover", failover, "\n# A page the dashboard gives")):
        for after, want, what in (
                ("book|17\nconfig|36\ndashboard|18\nlake|32\nsignal|4", None,
                 "a store with no ruling moved: the arm ends"),
                ("book|18\nconfig|36\ndashboard|18\nlake|33\nsignal|3", ["book", "config", "dashboard", "lake"],
                 "the book, config, the dashboard and the lake, ruled"),
                ("book|17\nconfig|35\ndashboard|17\nlake|32\nsignal|3", [], "nothing moved")):
            def ask(sql, now=after):
                return now if sql == SCHEMAS_SQL else "1 rows, newest 18"
            space = {"rollout": this, "psql": ask, "schemas_now": lambda ask=ask: schemas_read(ask(SCHEMAS_SQL))}
            exec("def moved_by_the_upgrade" + text.partition("\ndef moved_by_the_upgrade")[2].partition(ends)[0],
                 space)
            card = Card()
            answer = space["moved_by_the_upgrade"](card, {"book": 17, "config": 35, "dashboard": 17, "lake": 32,
                                                          "signal": 3})
            holds((sorted(answer) if answer is not None else None) == want, True,
                  f"{name}'s moved_by_the_upgrade, {what} ({answer})")
            holds(bool(card.failed) == (want is None), True, f"{name}: {what}, failed by name only where not ruled "
                  f"({card.failed})")
            if want != []:
                holds(any("the upgrade moved:" in line and "dashboard 17 to 18" in line for line in card.notes), True,
                      f"{name}: {what}, every moved store said ({card.notes})")
    for name, text, arm in (("cluster", harness, "def rolled_back_to_published("),
                            ("cluster", harness, "def on_host_paths("),
                            ("failover", failover, "def rolled_back_and_upgraded_again(")):
        body = text.partition(arm)[2].partition("\ndef ")[0]
        ended = body.find("if moved is None:\n")
        holds(0 < ended < min(at for at in (body.find('"rollback"'), body.find("rollback-deployment\","),
                                             body.find("rollback(installed)")) if at > 0), True,
              f"{name} {arm[4:-1]}: an unruled store ends it before its rollback")
    # Host paths across a config migration (amendment 3): H2 reads the key on
    # the node's host path and the rows through the database's pod, and does
    # not wait on a conductor that is refused.
    h2 = hostpath.partition('print("H2:')[2].partition('print("H3:')[0]
    holds("if down:\n            # No conductor serves" in h2 and "after = held_on_the_node()" in h2
          and "settled(conductor=not down)" in h2, True,
          "host paths H2: with no conductor serving, read on the node, no wait on the conductor")
    holds(h2.find("held_on_the_node()") < h2.find('wait_for("the conductor as root"'), True,
          "and the wait for the conductor as root only where one serves")
    holds("rollout.held_back(moved)" in h2, True, "the CLI's wait held to the workloads held back, and no other")
    # The K2b second-server run (base 0.1.852): agent-0 held
    # meridian-runtime:local at the first upgrade and not at the second,
    # unused there while rolled back to the published images; the second
    # upgrade's preflight pod pulled it from Docker Hub, was refused, and its
    # Job met its deadline with nothing in its log.
    listing = ("IMAGE                                     TAG      IMAGE ID       SIZE\n"
               "docker.io/library/meridian-runtime        local    1a2b3c4d5e6f   120MB\n"
               "docker.io/library/meridian-analytics      local    2b3c4d5e6f7a   90MB\n"
               "ghcr.io/open-meridian/meridian-runtime    dff42a4  3c4d5e6f7a8b   118MB\n")
    collected = ("IMAGE                                     TAG      IMAGE ID       SIZE\n"
                 "docker.io/library/meridian-analytics      local    2b3c4d5e6f7a   90MB\n"
                 "ghcr.io/open-meridian/meridian-runtime    dff42a4  3c4d5e6f7a8b   118MB\n")
    ours = ["meridian-runtime:local", "meridian-analytics:local"]
    holds(images_lacking({"server-0": listing, "agent-0": collected}, ours)
          == [("agent-0", "meridian-runtime:local")], True, "agent-0 lacks the runtime's image and no other")
    holds(images_lacking({"server-0": listing, "agent-0": listing}, ours), False, "every node holds both")
    holds(images_lacking({"agent-1": None}, ours) == [("agent-1", i) for i in ours], True,
          "a node that could not be asked holds none")
    holds(images_lacking({"a": listing}, ["meridian-runtime"]), True, "no tag is :latest, which none holds")
    holds(images_lacking({"a": listing}, ["ghcr.io/open-meridian/meridian-runtime:dff42a4"]), False,
          "a registry's image held under its own name")
    holds(images_lacking({"a": listing.replace("meridian-runtime  ", "xmeridian-runtime")}, ours[:1]), True,
          "a name that only ends in the image's is not it")
    handed = []

    def listed_after(loaded):
        return lambda node: listing if node != "agent-0" or handed and loaded else collected
    first, still = images_held(["server-0", "agent-0"], ours, listed_after(True), handed.append)
    holds((first, still, handed) == ([("agent-0", "meridian-runtime:local")], [], [["meridian-runtime:local"]]),
          True, "the lacking image handed over again, once, and then held")
    handed.clear()
    first, still = images_held(["server-0", "agent-0"], ours, listed_after(False), handed.append)
    holds(still == [("agent-0", "meridian-runtime:local")] and handed == [["meridian-runtime:local"]], True,
          "handed over and still lacking: the node and the image named")
    handed.clear()
    holds(images_held(["server-0", "agent-0"], ours, lambda node: listing, handed.append) == ([], [])
          and not handed, True, "nothing handed over where every node holds both")

    job = "fo-meridian-runtime-preflight"
    pulling = {"metadata": {"name": f"{job}-lx6mx"},
               "spec": {"nodeName": "k3d-meridian-e2e-agent-0"},
               "status": {"phase": "Pending", "containerStatuses": [{
                   "name": "preflight", "restartCount": 0, "started": False,
                   "state": {"waiting": {"reason": "ImagePullBackOff",
                                         "message": 'Back-off pulling image "meridian-runtime:local"'}}}]}}
    events = [
        {"involvedObject": {"kind": "Job", "name": job}, "reason": "DeadlineExceeded",
         "message": "Job was active longer than specified deadline", "lastTimestamp": "2026-12-08T04:34:13Z"},
        {"involvedObject": {"kind": "Pod", "name": f"{job}-lx6mx"}, "reason": "Failed",
         "message": 'Failed to pull image "meridian-runtime:local": pull access denied',
         "lastTimestamp": "2026-12-08T04:29:15Z", "count": 3},
        {"involvedObject": {"kind": "Pod", "name": "fo-meridian-runtime-lake-0"}, "reason": "Started",
         "message": "Started container lake", "lastTimestamp": "2026-12-08T04:29:14Z"},
        {"involvedObject": {"kind": "Pod", "name": f"{job}-lx6mx"}, "reason": "Failed",
         "message": 'Failed to pull image "meridian-runtime:local": pull access denied',
         "lastTimestamp": "2026-12-08T04:29:15Z", "count": 3},
    ]
    names = {job, f"{job}-lx6mx"}
    why = hook_never_ran(names, [pulling], events)
    holds(all(said in why for said in ("ImagePullBackOff", "k3d-meridian-e2e-agent-0", "pull access denied",
                                       "DeadlineExceeded")), True, "a pod in ImagePullBackOff: its reason and events")
    holds(why.count("pull access denied") == 1 and "Started container lake" not in why, True,
          "each event once, and only the Job's and its pods'")
    holds(why.find("pull access denied") < why.find("DeadlineExceeded"), True, "the events oldest first")
    holds("DeadlineExceeded" in hook_never_ran(names, [], events), True,
          "the pod deleted at the deadline: the events still say why")
    unscheduled = {"metadata": {"name": f"{job}-q"}, "status": {"phase": "Pending", "conditions": [
        {"type": "PodScheduled", "status": "False", "reason": "Unschedulable",
         "message": "0/4 nodes are available"}]}}
    holds("0/4 nodes are available" in hook_never_ran({job}, [unscheduled], []), True, "a pod never placed")
    ran = {**pulling, "status": {"phase": "Failed", "containerStatuses": [{
        "name": "preflight", "state": {"terminated": {"exitCode": 1}}}]}}
    holds(hook_never_ran(names, [ran], events), False, "a pod that ran: its log says why, nothing more here")
    holds(container_started(pulling), False, "a container waiting has not started")
    holds(container_started({"status": {"initContainerStatuses": [{"state": {"running": {}}}],
                                        "containerStatuses": [{"state": {"waiting": {"reason": "PodInitializing"}}}]}}),
          True, "an init container running has")
    holds(hook_never_ran(names, [], []), False, "nothing to say")
    # Each upgrade and rollback of the plain upgrade and host paths runs is
    # preceded by the proof that every node holds this checkout's images.
    for arm in ("published_again", "co_owned", "upgraded", "rolled_back_to_published", "on_host_paths"):
        lines = part(f"def {arm}(", "\ndef ").splitlines()
        applied = [n for n, line in enumerate(lines) if any(said in line for said in (
            '"upgrade", RELEASE', 'helm("upgrade"', '"rollback", RELEASE', '"rollback-deployment"'))]
        holds(bool(applied), True, f"{arm} upgrades or rolls back")
        for before, n in zip([0] + applied, applied):
            holds(any("images_on_every_node(" in line for line in lines[before:n]), True,
                  f"{arm}: {lines[n].strip()[:80]} preceded by images_on_every_node")
    # A rollback across a migration, as PR CI 48633212230 met it in three
    # arms: the upgrade applied the dashboard's migration 18, and the
    # published release's dashboard, at 17, refuses the schema and exits 1.
    def ruled(want, what, moved=("dashboard",), **state):
        why = refused_as_ruled(list(moved), **{**refused, **state})
        if bool(why) == want:
            failed.append(f"a rollback across a migration, {what}: {'as ruled' if want else 'not as ruled'} was "
                          f"wanted, it said {why or 'as ruled'}")

    def labelled(item, component):
        item["metadata"]["labels"] = {"meridian.dev/component": component}
        return item

    def copy(name, image, ready, restarts=0, exits=(), waiting=True, component="dashboard"):
        state = {"waiting": {"reason": "CrashLoopBackOff"}} if waiting else {"running": {}}
        status = {"name": component, "restartCount": restarts, "state": state}
        if exits:
            status["lastState"] = {"terminated": {"exitCode": exits[-1]}}
        return {"metadata": {"name": name, "labels": {"meridian.dev/component": component}},
                "spec": {"containers": [{"name": component, "image": image}]},
                "status": {"phase": "Running", "containerStatuses": [status],
                           "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}
    ours, theirs = "meridian-runtime:local", "ghcr.io/open-meridian/meridian-runtime:46c1fbc"
    sentence = ("ERROR meridian_dashboard: the dashboard's tables are at schema version 18, which is newer than "
                "this binary understands (17). Run the release that migrated them, or restore a database at 17.")
    others = [labelled(deployment("conductor", 2, 2, 2), "conductor"), labelled(deployment("lake", 2, 2, 2), "lake")]
    one_of_two = labelled(deployment("dashboard", 2, 1, 1, strategy=NO_SURGE), "dashboard")
    crashed = copy("dashboard-old-wpsmt", theirs, False, restarts=3, exits=(1,))
    serving = copy("dashboard-new-qshcv", ours, True, waiting=False)
    refused = {"deployments": others + [one_of_two], "statefulsets": [], "pods": [crashed, serving], "ours": ours,
               "said": {"dashboard-old-wpsmt": sentence}}
    ruled(True, "two copies: one refused with exit 1 and the sentence, the other serving on the upgraded release")
    ruled(False, "a workload that is not the dashboard's unfinished",
          deployments=[labelled(deployment("conductor", 2, 1, 1), "conductor"), one_of_two])
    ruled(False, "a StatefulSet's update unfinished", statefulsets=[set_rolling])
    ruled(False, "the refused copy has not said the sentence",
          said={"dashboard-old-wpsmt": "the key could not be read"})
    ruled(False, "the refused copy's log not read", said={})
    ruled(False, "the copy on the rolled-back release ended with another exit",
          pods=[copy("dashboard-old-wpsmt", theirs, False, restarts=3, exits=(137,)), serving])
    ruled(False, "the copy on the rolled-back release has ended once and not started again",
          pods=[copy("dashboard-old-wpsmt", theirs, False, restarts=0, exits=(1,)), serving])
    ruled(False, "the copy on the rolled-back release still starting, never ended",
          pods=[copy("dashboard-old-wpsmt", theirs, False, waiting=False), serving])
    ruled(False, "the copy on the upgraded release not ready",
          pods=[crashed, copy("dashboard-new-qshcv", ours, False, waiting=False)])
    ruled(False, "the copy on the upgraded release gone", pods=[crashed],
          deployments=others + [labelled(deployment("dashboard", 2, 1, 0, strategy=NO_SURGE), "dashboard")])
    ruled(False, "both copies on the rolled-back release, refused",
          pods=[crashed, copy("dashboard-old-b", theirs, False, restarts=2, exits=(1,))],
          deployments=others + [labelled(deployment("dashboard", 2, 2, 0, strategy=NO_SURGE), "dashboard")],
          said={"dashboard-old-wpsmt": sentence, "dashboard-old-b": sentence})
    ruled(False, "the rolled-back template not yet seen by its controller",
          deployments=others + [labelled(deployment("dashboard", 2, 1, 1, generation=2, observed=1, strategy=NO_SURGE), "dashboard")])
    going = copy("dashboard-new-going", ours, True, waiting=False)
    going["metadata"]["deletionTimestamp"] = "2026-12-10T20:07:00Z"
    ruled(True, "a copy of the upgraded release still going beside them", pods=[crashed, serving, going])
    # One copy, as the plain arm and host paths run it (Recreate): the
    # dashboard does not serve, and everything else rolled out.
    alone = labelled(deployment("dashboard", 1, 1, 0, strategy=RECREATE), "dashboard")
    ruled(True, "one copy: refused with exit 1 and the sentence, the dashboard not serving",
          deployments=others + [alone], pods=[crashed])
    ruled(False, "one copy, and a copy of the upgraded release still there",
          deployments=others + [alone], pods=[crashed, serving])
    ruled(False, "one copy, ready on a schema ahead of it, its log a restart's",
          deployments=others + [labelled(deployment("dashboard", 1, 1, 1, strategy=RECREATE), "dashboard")],
          pods=[copy("dashboard-old-wpsmt", theirs, True, restarts=1, exits=(1,), waiting=False)])
    ruled(False, "no pod of the dashboard's at all", deployments=others + [alone], pods=[])
    # Only the dashboard's migration is ruled: no other store's workload is
    # excused, and a store that is not ruled is named.
    ruled(False, "nothing moved, the dashboard unfinished", moved=())
    ruled(True, "nothing moved, everything rolled out", moved=(),
          deployments=others + [labelled(deployment("dashboard", 2, 2, 2, strategy=NO_SURGE), "dashboard")], pods=[serving])
    holds(not_ruled(["dashboard"]), False, "the dashboard's migration is ruled")
    holds(not_ruled(["config", "dashboard", "lake", "street"]), False,
          "the configuration store's is ruled (Q70), and the lake's and the street store's (Q78)")
    holds(not_ruled(["config", "dashboard", "signal"]) == ["signal"], True,
          "a store with no ruling is not ruled, and is named")
    holds(not_ruled(["config", "dashboard", "signal"], ruled_stores(False)) == ["config", "signal"], True,
          "with the config switch off, the configuration store's is not ruled either")
    try:
        refused_as_ruled(["signal"], **refused)
        failed.append("a rollback across a migration of a store with no ruling was judged as if it were ruled")
    except ValueError:
        pass
    # What a rollout whose new pods never start leaves, by the strategy the
    # chart gives (amendment 1 of 2026-12-12): a member set with a standby
    # surges, every upgraded copy kept and one made; none keeps one fewer.
    for strategy, replicas, want, what in (
            (SURGE, 2, (2, 1), "a standby (maxSurge 1, maxUnavailable 0): both kept, one made"),
            (NO_SURGE, 2, (1, 1), "two copies, no surge: one kept, one made"),
            (NO_SURGE, 1, (0, 1), "one copy, no surge: none kept"),
            (RECREATE, 1, (0, 1), "Recreate, one copy: none kept"),
            (RECREATE, 2, (0, 2), "Recreate, two copies: none kept, both made"),
            (None, 2, (2, 1), "no strategy given: Kubernetes's 25% and 25%, one surged, none unavailable"),
            ({"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "50%", "maxUnavailable": "50%"}}, 3, (2, 3),
             "50% and 50% of three: two surged, one unavailable"),
            ({"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 0}}, 2, (1, 1),
             "both 0, which the API refuses: one unavailable")):
        holds(left_by_a_stalled_rollout(deployment("x", replicas, 0, 0, strategy=strategy)) == want, True, what)
    # The book (bor): ruled by consensus (2026-12-12). With a standby, both
    # upgraded copies serve and the one made on the rolled-back release is
    # refused; alone, the book does not serve.
    book_sentence = ("ERROR meridian_bor: the book's tables are at schema version 18, which is newer than this "
                     "binary understands (17). Run the release that migrated them, or restore a database at 17.")
    writer, standby = (copy(f"bor-new-{n}", ours, True, waiting=False, component="bor") for n in "ab")
    book_refused = copy("bor-old-x", theirs, False, restarts=2, exits=(1,), component="bor")
    rest = others + [labelled(deployment("dashboard", 2, 2, 2, strategy=NO_SURGE), "dashboard")]
    book = {"moved": ("book",), "pods": [writer, standby, book_refused], "said": {"bor-old-x": book_sentence},
            "deployments": rest + [labelled(deployment("bor", 2, 1, 2, total=3, strategy=SURGE), "bor")]}
    ruled(True, "the book with a standby: both upgraded copies serving, the one made refused", **book)
    ruled(False, "the book with a standby: one upgraded copy gone, as if it did not surge",
          **{**book, "pods": [writer, book_refused],
             "deployments": rest + [labelled(deployment("bor", 2, 1, 1, strategy=SURGE), "bor")]})
    ruled(False, "the book with a standby: a copy on the upgraded release not ready",
          **{**book, "pods": [writer, copy("bor-new-b", ours, False, waiting=False, component="bor"), book_refused],
             "deployments": rest + [labelled(deployment("bor", 2, 1, 1, total=3, strategy=SURGE), "bor")]})
    ruled(False, "the book's refused pod saying another thing", **{**book, "said": {"bor-old-x": "panicked"}})
    ruled(True, "the book alone: refused, the book not serving", moved=("book",), pods=[book_refused],
          said={"bor-old-x": book_sentence},
          deployments=rest + [labelled(deployment("bor", 1, 1, 0, strategy=NO_SURGE), "bor")])
    ruled(False, "a book migration, the dashboard's workload refused instead", moved=("book",))
    holds(not_ruled(["book", "dashboard"]), False, "the book's migration is ruled")
    holds(held_back(["book"]) == ["bor"], True, "across the book's, the bor workload alone is held back")
    # The book's reader (the ha profile's bor.readers; the chart's readers
    # helper): the bor Deployment again in a reads-only mode, labelled
    # bor-reader, on the same store and the same strategy. PR CI 49038635563
    # (ha, book 17 to 18): its copy on the upgraded release served and the
    # one made on the rolled-back release was refused, and the arm, holding
    # it to rolling out, said "bor-reader: old pods still being replaced".
    reader_new = copy("bor-reader-new-c", ours, True, waiting=False, component="bor-reader")
    reader_refused = copy("bor-reader-old-r", theirs, False, restarts=6, exits=(1,), component="bor-reader")
    reader_set = labelled(deployment("bor-reader", 1, 1, 1, total=2, strategy=SURGE), "bor-reader")
    read = {**book, "pods": book["pods"] + [reader_new, reader_refused],
            "said": {**book["said"], "bor-reader-old-r": book_sentence},
            "deployments": book["deployments"] + [reader_set]}
    ruled(True, "the book with a reader: the reader's upgraded copy serving, the one made refused", **read)
    ruled(False, "the book's reader refused, saying another thing",
          **{**read, "said": {**book["said"], "bor-reader-old-r": "panicked"}})
    ruled(False, "the book's reader: its upgraded copy gone",
          **{**read, "pods": book["pods"] + [reader_refused],
             "deployments": book["deployments"]
             + [labelled(deployment("bor-reader", 1, 1, 0, strategy=SURGE), "bor-reader")]})
    ruled(False, "the book's reader rolled out and ready on a schema ahead of it",
          **{**read, "pods": book["pods"] + [copy("bor-reader-old-r", theirs, True, waiting=False,
                                                  component="bor-reader")],
             "deployments": book["deployments"]
             + [labelled(deployment("bor-reader", 1, 1, 1, strategy=SURGE), "bor-reader")]})
    ruled(False, "the book's reader's copy on the rolled-back release never restarted",
          **{**read, "pods": book["pods"] + [reader_new, copy("bor-reader-old-r", theirs, False,
                                                              component="bor-reader")]})
    ruled(False, "a book migration, the lake's reader not rolled out: another store's reader is not the book's",
          **{**book, "deployments": book["deployments"]
             + [labelled(deployment("lake-reader", 1, 1, 1, total=2, strategy=SURGE), "lake-reader")]})
    ruled(False, "a dashboard migration, the book's reader not rolled out", pods=[crashed, serving],
          deployments=others + [one_of_two, reader_set])
    holds(held_back(["book"]) == ["bor"], True, "and the reader is not held back by name: its strategy's surge "
          "keeps it Available")

    class Answered:
        def __init__(self, stdout, returncode=0, stderr=""):
            self.returncode, self.stdout, self.stderr = returncode, stdout, stderr

    def reads(args, **_):
        kind = args[4] if args[3] == "get" else None
        listed = {"deployments": read["deployments"], "statefulsets": [], "pods": read["pods"]}
        return Answered(json.dumps({"items": listed[kind]}) if kind else book_sentence)
    whole, why, told = rollback_read("ns", "fo", ["book"], ours, run=reads)
    holds(not why and sorted(told) == ["bor-old-x", "bor-reader-old-r"], True,
          f"the rollback's read takes the reader's refused copy's log with the book's ({sorted(told)}; {why})")
    # A lease kept across a rollback (amendment 1 of 2026-12-12: no lease
    # changes hands because of the rollback). PR CI 49038371918 and
    # 49038635563 (ha): the rollback rolled the database's set, Patroni
    # promoted a member, and the same holder raised its epoch on the new
    # timeline (the resilience spec's section 3), recorded with that cause:
    # "at 6 before; at 7 now", the same copy. That is not a takeover.
    timeline = f"conductor-new-a|{ON_A_NEW_TIMELINE}"
    for before, now, raised, want, what in (
            (("conductor-new-a", 6), ("conductor-new-a", 6), {}, True, "the same copy at the same epoch"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: timeline}, True,
             "the same copy, its epoch raised once on a new database timeline, recorded as its own"),
            (("conductor-new-a", 4), ("conductor-new-a", 6), {5: timeline, 6: timeline}, True,
             "the same copy, raised on two new timelines"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: "conductor-new-a|the writer's lease lapsed"}, False,
             "the same copy took its own lease again after a lapse"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: "conductor-new-a|the writer released its lease"},
             False, "the same copy took a released lease"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: f"conductor-old-x|{ON_A_NEW_TIMELINE}"}, False,
             "the epoch raised by another copy, the refused one"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {}, False, "the epoch raised with no record of it"),
            (("conductor-new-a", 6), ("conductor-new-a", 7), {7: ""}, False, "the epoch raised, its record empty"),
            (("conductor-new-a", 5), ("conductor-new-a", 7),
             {6: timeline, 7: "conductor-new-a|the writer's lease lapsed"}, False,
             "raised twice, once on a timeline and once on a lapse"),
            # One sequence mints every store's epochs, with gaps
            # (ownership-is-one-record 2.3): an epoch between that this
            # store recorded nothing at was never its own.
            (("conductor-new-a", 5), ("conductor-new-a", 7), {7: timeline}, True,
             "raised once on a new timeline, the epoch between another store's"),
            (("conductor-new-a", 103), ("conductor-new-a", 169), {136: timeline, 169: timeline}, True,
             "raised on two new timelines, the sequence 33 on at each promotion"),
            (("conductor-new-a", 103), ("conductor-new-a", 169), {136: timeline}, False,
             "the epoch answered at now has no record"),
            (("conductor-new-a", 103), ("conductor-new-a", 169),
             {120: "conductor-old-x|the writer's lease lapsed", 169: timeline}, False,
             "another copy took over between, epochs apart"),
            (("conductor-new-a", 6), ("conductor-new-b", 7), {7: f"conductor-new-b|{ON_A_NEW_TIMELINE}"}, False,
             "the lease changed hands"),
            (("conductor-new-a", 6), ("conductor-new-b", 6), {}, False, "the lease changed hands at the same epoch"),
            (("conductor-new-a", 6), ("conductor-new-a", 5), {}, False, "the epoch went back"),
            (("conductor-new-a", 6), ("conductor-new-a", 0), {}, False, "the holder did not answer"),
            (("", 6), ("", 6), {}, False, "no holder before"),
            (("conductor-new-a", 6), ("", 6), {}, False, "no holder now")):
        why = lease_kept(before, now, raised)
        if bool(why) == want:
            failed.append(f"a lease across a rollback, {what}: {'kept' if want else 'not kept'} was wanted, it "
                          f"said {why or 'kept'}")
    # The config store (the conductor): the PO's word (Q70). Off, it is not
    # ruled and is named; on, the two shapes PR CI 49017863672 showed
    # (debug-236) and the one a standby gives are the state ruled.
    holds(CONFIG_RULED, True, "the config store's ruling is on: the PO's yes to Q70")
    holds(RULED_AHEAD == ruled_stores(True), True, "and RULED_AHEAD carries the config store")
    holds(not_ruled(["config", "book"], ruled_stores(False)) == ["config"], True,
          "off, a config migration is named, not ruled")
    on = ruled_stores(True)
    holds(on == {**ruled_stores(False), "config": "conductor"}, True,
          "switched on, the map gains config: conductor and nothing else")
    holds(ruled_stores(False) == {"dashboard": "dashboard", "book": "bor", "lake": "lake", "street": "street"}, True,
          "the map without it: the dashboard, the book, and the lake and the street store (Q78)")
    holds(held_back(["lake", "street"], on) == ["lake", "street"], True,
          "across the lake's and the street store's, their own workloads are held back and no other")
    holds(not_ruled(["config", "book", "dashboard"], on), False, "on, the config migration is ruled")
    holds(not_ruled(["config", "lake", "street"], on), False, "on, the lake's and the street store's are ruled too")
    holds(not_ruled(["config", "signal"], on) == ["signal"], True, "on, a store with no ruling is still not")
    holds(held_back(["config"], on) == ["conductor", "dashboard"], True,
          "across config's, the conductor and the dashboard that waits on it are held back")
    conductor_sentence = ("ERROR meridian_conductor: the configuration store's database is at schema version 36, "
                          "which is newer than this binary understands (35). Run the release that migrated it, or "
                          "restore a database at 35.")

    def configured(want, what, **state):
        why = refused_as_ruled(**{**config, **state}, ruled=on)
        if bool(why) == want:
            failed.append(f"a rollback across a config migration, {what}: {'as ruled' if want else 'not as ruled'} "
                          f"was wanted, it said {why or 'as ruled'}")
    conductor_refused = copy("conductor-old-x", theirs, False, restarts=7, exits=(1,), component="conductor")
    # The single-copy upgrade: the conductor alone (Recreate) refused, the
    # dashboard Running and not ready, never restarted, not refusing.
    up_not_ready = copy("dashboard-old-u", theirs, False, waiting=False)
    lake = labelled(deployment("lake", 1, 1, 1), "lake")
    config = {"moved": ["config"], "statefulsets": [], "ours": ours,
              "deployments": [lake, labelled(deployment("conductor", 1, 1, 0, strategy=RECREATE), "conductor"),
                              labelled(deployment("dashboard", 1, 1, 0, strategy=RECREATE), "dashboard")],
              "pods": [conductor_refused, up_not_ready],
              "said": {"conductor-old-x": conductor_sentence,
                       "dashboard-old-u": "WARN the access records could not be read: no handler is serving"}}
    configured(True, "one conductor refused; the dashboard up, not ready, never restarted, not refusing")
    try:
        refused_as_ruled(**config, ruled=ruled_stores(False))
        failed.append("a rollback across a config migration was judged as ruled with the switch off")
    except ValueError:
        pass
    holds(not refused_as_ruled(**config), True, "on, RULED_AHEAD judges the single-copy shape as ruled")
    configured(False, "the dashboard waiting on it restarted, exit 1",
               pods=[conductor_refused, copy("dashboard-old-u", theirs, False, restarts=1, exits=(1,))])
    configured(False, "the dashboard waiting on it says its own schema is ahead",
               said={**config["said"], "dashboard-old-u": sentence})
    configured(False, "the dashboard waiting on it has no pod", pods=[conductor_refused])
    configured(False, "the dashboard waiting on it still starting",
               pods=[conductor_refused, {**up_not_ready, "status": {**up_not_ready["status"], "phase": "Pending"}}])
    configured(False, "the lake not rolled out", deployments=[labelled(deployment("lake", 1, 0, 0), "lake")]
               + config["deployments"][1:])
    configured(False, "the conductor's copy ready on a schema ahead of it",
               pods=[copy("conductor-old-x", theirs, True, restarts=1, exits=(1,), waiting=False,
                          component="conductor"), up_not_ready])
    # Host paths (base 0.1.852): both stores moved, the conductor and the
    # dashboard each refused by name, exit 1.
    dashboard_refused = copy("dashboard-old-wpsmt", theirs, False, restarts=3, exits=(1,))
    configured(True, "host paths: the conductor and the dashboard each refused by name", moved=["config", "dashboard"],
               pods=[conductor_refused, dashboard_refused],
               said={"conductor-old-x": conductor_sentence, "dashboard-old-wpsmt": sentence})
    configured(False, "host paths: the dashboard refused, saying nothing of its schema", moved=["config", "dashboard"],
               pods=[conductor_refused, dashboard_refused], said={"conductor-old-x": conductor_sentence})
    # With a standby (a key in key.existingSecret): both upgraded
    # conductors serve, one made and refused, and the dashboard rolls back.
    serving_conductors = [copy(f"conductor-new-{n}", ours, True, waiting=False, component="conductor") for n in "ab"]
    standing = {"pods": serving_conductors + [conductor_refused, serving],
                "deployments": [lake, labelled(deployment("conductor", 2, 1, 2, total=3, strategy=SURGE), "conductor"),
                                labelled(deployment("dashboard", 1, 1, 1, strategy=RECREATE), "dashboard")]}
    configured(True, "a standby: both upgraded conductors serving, one refused, the dashboard rolled back", **standing)
    configured(False, "a standby: the dashboard not ready though a conductor serves",
               **{**standing, "pods": serving_conductors + [conductor_refused, up_not_ready],
                  "deployments": standing["deployments"][:2]
                  + [labelled(deployment("dashboard", 1, 1, 0, strategy=RECREATE), "dashboard")]})
    holds(none_serving(["config"], config["deployments"], on) == ["conductor"], True,
          "one conductor, Recreate: none serving while rolled back")
    holds(none_serving(["config"], standing["deployments"], on), False, "a standby: the conductor still serves")
    holds(none_serving(["config"], config["deployments"], ruled_stores(False)), False,
          "the switch off: nothing is ruled to stop")
    holds(none_serving(["dashboard"], config["deployments"]) == ["dashboard"], True, "one dashboard: none serving")
    try:
        told = none_serving(["config"], [], on)
    except SystemExit as stopped:
        told = str(stopped)
    holds("copy of conductor serving: no Deployment of it was read" in str(told), True,
          f"the Deployments not read: no copy is taken to serve ({told})")
    # The rollback's read names the StatefulSets excused (the ha arm's broker
    # set across NATS's one-way step), never the moved stores' workloads in
    # their place.
    broker_set = {"metadata": {"name": "fo-broker-jetstream", "labels": {"meridian.dev/component": "broker"}},
                  "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
                  "status": {"replicas": 3, "updatedReplicas": 1, "readyReplicas": 2,
                             "currentRevision": "a", "updateRevision": "b"}}

    def cluster(args, **_):
        kind = args[4] if args[3] == "get" else None
        listed = {"deployments": others + [one_of_two], "statefulsets": [broker_set], "pods": [crashed, serving]}
        return Answered(json.dumps({"items": listed[kind]}) if kind else sentence)
    whole, why, told = rollback_read("ns", "fo", ["dashboard"], ours, excused=["fo-broker-jetstream"], run=cluster)
    holds(not why and not any("broker" in line for line in whole), True,
          f"the broker's set excused by name, read across a dashboard migration ({whole}; {why})")
    holds(bool(told.get("dashboard-old-wpsmt")), True, "and the refused copy's log read")
    # Host paths, PR CI 50963125803: 0044 applied with no conductor to raise,
    # so the street store's upgraded pod was never ready. Its published pod
    # went on writing then, because its Deployment surged, and that state was
    # admitted. A seat holder with no lease no longer surges (the chart's
    # memberStrategy; tools/chart_no_surge.py; CI run 51298530781, where the
    # surge restarted the instrument and street stores at every roll), so
    # the admission is gone: nothing here can be told a store served through,
    # and the street store is held as the book is, by its Deployment's own
    # strategy.
    import inspect
    import rollout as module
    holds([name for name in ("SERVES_THROUGH", "not_served_through") if hasattr(module, name)], False,
          "no workload is named as serving through an upgrade whose new pod waits")
    holds([call.__name__ for call in (refused_as_ruled, rollback_read) if "waited" in inspect.signature(call).parameters],
          False, "no caller can admit a published pod that never stopped")
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.py")) as source:
        holds(re.search(r"SERVES_THROUGH|waited=|never stopped and still serving", source.read()), False,
              "and no arm of the run asks for it")

    holds(stamp_s("2026-12-22T03:44:41Z") - stamp_s("2026-12-22T03:43:02Z") == 99 and stamp_s("1970-01-01T00:00:01Z") == 1,
          True, "a time as the API says it, in seconds")

    def published(ready=True, restarts=0, component="street"):
        return copy(f"{component}-old-fb79t", theirs, ready, restarts=restarts, waiting=False, component=component)
    surge = {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "25%", "maxUnavailable": "25%"}}
    said_so = (f"INFO meridian_member: waiting for street's seat in the ownership record: the record names no raise "
               f"answering it yet: {WAITS_FOR_THE_RAISE}; the member told the floor (the conductor) raises for it")
    waiting_pod = copy("street-new-kt5xf", ours, False, waiting=False, component="street")
    ahead = ("ERROR meridian_street: the street store's tables are at schema version 15, which is newer than this "
             "binary understands (14).")

    def street(want, what, strategy=NO_SURGE, ready=0, **state):
        back = {"moved": ["street"], "statefulsets": [], "ours": ours, "said": {"street-old-fb79t": ahead},
                "deployments": [labelled(deployment("street", 1, 1, ready, strategy=strategy), "street")], **state}
        why = refused_as_ruled(**back)
        if bool(why) == want:
            failed.append(f"the street store rolled back across its migration, {what}: {'as ruled' if want else 'a fault'} "
                          f"was wanted, it said {why or 'as ruled'}")
    refused_pod = copy("street-old-fb79t", theirs, False, restarts=2, exits=(1,), component="street")
    street(True, "no surge: its one pod on the rolled-back release, refused, and none serving", pods=[refused_pod])
    street(False, "no surge: a published pod serving on the schema ahead of it", ready=1, pods=[published()])
    street(False, "no surge: an upgraded pod left beside the refused one", pods=[refused_pod, waiting_pod])
    street(True, "a chart before this one, which surges: the upgraded copy kept and serving beside the refused pod",
           strategy=surge, ready=1, pods=[refused_pod, copy("street-new-kt5xf", ours, True, waiting=False, component="street")])
    street(False, "a chart before this one, which surges: a published pod alone, serving", strategy=surge, ready=1,
           pods=[published()])
    # PR CI 51326284684 (host paths): the published chart's street Deployment
    # surges, so the rollback keeps the upgraded pod, and with the conductor
    # refused too that pod still waits for the raise: unready before the
    # rollback and after it. Held to that, and only where it was shown to
    # wait before the rollback; each condition failing by itself is a fault.
    still = {"strategy": surge, "unraised": ["street"], "pods": [refused_pod, waiting_pod],
             "said": {"street-old-fb79t": ahead, "street-new-kt5xf": said_so}}
    street(True, "surging, its upgraded pod kept, still waiting for the raise", **still)
    street(False, "surging, its upgraded pod unready and not shown to wait before", **{**still, "unraised": []})
    street(False, "surging, another workload shown to wait before", **{**still, "unraised": ["bor"]})
    street(False, "surging, the kept pod not saying what it waits for", **{**still, "said": {"street-old-fb79t": ahead}})
    street(False, "surging, the kept pod restarted", **{**still, "pods": [
        refused_pod, copy("street-new-kt5xf", ours, False, restarts=1, waiting=False, component="street")]})
    street(False, "surging, the kept pod serving with no conductor to raise", ready=1, **{**still, "pods": [
        refused_pod, copy("street-new-kt5xf", ours, True, waiting=False, component="street")]})
    street(False, "surging, the kept pod gone", **{**still, "pods": [refused_pod]})
    street(False, "surging, a published pod serving beside the one that waits", ready=1,
           **{**still, "pods": [published(), waiting_pod]})
    street(False, "surging, the pod on the rolled-back release not refused for its schema",
           **{**still, "said": {"street-new-kt5xf": said_so, "street-old-fb79t": "panicked"}})
    # The same where the rollback also crosses the bus's grammar change: a
    # moved store's kept copy is held as above, never by what the broker says.
    # The conductor's rolled-back pod is ready here, so nothing waits on it.
    conducts = copy("conductor-old-x", theirs, True, waiting=False, component="conductor")
    still["pods"] = still["pods"] + [conducts]
    street(True, "surging, its upgraded pod still waiting for the raise, across the grammar change", across=True, **still)
    street(False, "surging, its upgraded pod not shown to wait before, across the grammar change", across=True,
           **{**still, "unraised": []})
    street(False, "surging, the kept pod not saying what it waits for, across the grammar change", across=True,
           **{**still, "said": {"street-old-fb79t": f"{ahead}\n{BROKER_REFUSED}", "street-new-kt5xf": BROKER_REFUSED}})

    def kept_waiting(args, **_):
        kind = args[4] if args[3] == "get" else None
        listed = {"deployments": [labelled(deployment("street", 1, 1, 0, strategy=surge), "street")], "statefulsets": [],
                  "pods": [refused_pod, waiting_pod, conducts]}
        return Answered(json.dumps({"items": listed[kind]}) if kind else
                        f"started\n{said_so}\nanother line" if args[4] == "street-new-kt5xf" else ahead)
    _, why, told = rollback_read("ns", "trial", ["street"], ours, unraised=["street"], run=kept_waiting)
    holds(not why and told.get("street-new-kt5xf") == said_so, True,
          f"the rollback's read takes the kept pod's words with the refused one's ({sorted(told)}; {why})")
    _, why, told = rollback_read("ns", "trial", ["street"], ours, unraised=["street"], run=kept_waiting, across=True)
    holds(not why and told.get("street-new-kt5xf") == said_so, True,
          f"and across the grammar change the same ({sorted(told)}; {why})")
    passed = []
    rollback_settled("ns", "trial", ["street"], ours, 0, read=lambda *args: passed.append(args[5]) or ([], [], {}),
                     unraised=["street"])
    holds(passed == [["street"]], True, "the wait passes the workloads shown to wait to each read")
    holds(none_serving(["street"], [labelled(deployment("street", 1, 1, 0, strategy=NO_SURGE), "street")]) == ["street"],
          True, "and with no surge and one copy, a rollback across its migration leaves no street store serving")
    holds(not_waiting("street", [waiting_pod], ours, {"street-new-kt5xf": said_so}), False,
          "the upgraded pod unready and saying what it waits for")
    holds(not_waiting("street", [published()], ours, {}), True, "no upgraded pod")

    def three(args, **_):
        if args[3] == "get":
            return Answered(json.dumps({"items": [published()] + [
                copy(f"{workload}-new", ours, False, waiting=False, component=workload) for workload in WAITING]}))
        return Answered("" if args[4] == "lake-new" else f"started\n{said_so}\nanother line")
    left, told = waiting_read("ns", "trial", ours, run=three)
    holds({workload: bool(why) for workload, why in left.items()} == {"street": False, "bor": False, "lake": True}, True,
          f"the three read, the one that says nothing named ({left})")
    holds(told == {"street-new": said_so, "bor-new": said_so, "lake-new": ""}, True, "and each one's words kept")
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "crates", "member", "src",
                           "floor.rs")) as source:
        holds(WAITS_FOR_THE_RAISE in re.sub(r"\\\n\s*", "", source.read()), True, "the words are the member's own")
    # Upgraded again: its upgraded pod takes over from that one, above the
    # token it wrote at, and nothing of the published pod's comes after.
    kept = sqlite3.connect(":memory:")
    kept.executescript(
        "create table partition_head (partition text, generation integer, epoch integer);"
        "create table street_writer_took_over (generation integer, epoch integer, member text, at_ns integer);"
        "create table street_change (partition text, sequence integer, epoch integer, kind text, committed_at_ns integer);"
        "insert into partition_head values ('street', 2, 9), ('control', 2, 9);"
        "insert into street_writer_took_over values (0, 4, 'street-old-fb79t', 100), (2, 9, 'street-new-2', 200);"
        "insert into street_change values ('street', 1, 4, 'statement.insert', 110), ('street', 2, 4, 'statement.insert', 120),"
        "('control', 1, 9, 'meridian.v1.WriterTookOver', 200), ('street', 3, 9, 'statement.insert', 210);")

    def one(sql):
        return "|".join(str(value) for value in kept.execute(sql).fetchone())
    now = street_take(one(STREET_TAKE_SQL))
    holds(now == {"head": (2, 9), "took": (2, 9), "member": "street-new-2", "recorded": 1, "last_below": 2, "first_at": 3},
          True, f"the street store's take read ({now})")
    holds((one(STREET_HEAD_SQL), one(street_below_sql(9))) == ("2|9|3", "2"), True,
          "its head and its last commit, and its last below the take")
    holds(not_taken_over((0, 4), now, ["street-new-2"]), False, "taken over by its upgraded pod")
    for want, what in ((None, "nothing read"), ({"took": (0, 4), "head": (0, 4)}, "no takeover above the published pod's token"),
                       ({"head": (2, 10)}, "its head at another token"), ({"member": "street-old-fb79t"}, "another pod's takeover"),
                       ({"recorded": 0}, "no WriterTookOver in its log"),
                       ({"last_below": 4}, "a commit of the published pod after the first under the take")):
        holds(not_taken_over((0, 4), want and {**now, **want}, ["street-new-2"]), True, f"upgraded again, {what}")
    holds(not_taken_over((), now, ["street-new-2"]), True, "upgraded again, the published pod's token not read")
    # What it committed past its last read before the upgrade, below the
    # take's epoch: stamped before the take began, its own to make; from
    # then on, a fault, whether it came before the takeover was looked at or
    # after: nothing writes a statement to that store there.
    def since(after):
        return stale_commits("\n".join(line[0] for line in kept.execute(street_since_sql(9, after)).fetchall()))
    holds(since(0) == ([], [1, 2]), True, "both of its commits stamped before the take, and said")
    holds(since(2) == ([], []), True, "none past the last read before the upgrade, and that was read")
    # A read that failed answers nothing, and is no answer that there is none
    # (the second review of 2026-12-22, 4).
    for unread in ("", "error: unable to upgrade connection"):
        holds(stale_commits(unread) == (["not read"], []), True, f"answered {unread!r}: not read, a fault")
    kept.executescript("delete from street_change where partition = 'street' and epoch = 9;"
                       "insert into street_change values ('street', 3, 4, 'statement.insert', 200);")
    looked = street_take(one(STREET_TAKE_SQL))
    holds(not_taken_over((0, 4), looked, ["street-new-2"]) or one(street_below_sql(9)) != str(looked["last_below"]), False,
          "a stale commit before the look, none under the take yet: the look takes it in")
    holds(since(2) == ([3], []), True, "a commit of the published pod's stamped as the take began: stale")
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.py")) as source:
        arm = source.read()
    holds(0 <= arm.find("asked(rollout.STREET_HEAD_SQL)") < arm.find("kept = helm(") < arm.find(
        "asked(rollout.street_since_sql(epoch, wrote[2]))"), True, "the arm's baseline is read before the upgrade that takes it over")
    # The generation floor, held through a rollback where the chart has it.
    import tempfile
    with tempfile.TemporaryDirectory() as chart:
        holds(floor_carried(chart), False, "a chart without generation-floor.yaml: the floor is not checked")
        os.makedirs(os.path.join(chart, "templates"))
        open(os.path.join(chart, FLOOR_TEMPLATE), "w").close()
        holds(floor_carried(chart), True, "a chart with it: the floor is checked")
    kept_floor = {"metadata": {"annotations": {"meta.helm.sh/release-name": "trial"}}, "data": dict(FLOOR_HELD)}
    at_one, at_two = "73/00000001", "73/00000002"
    holds(floor_stands(json.dumps(kept_floor), "trial", None, [at_one]), False,
          "the floor stands, its data and its release's")
    holds(bool(floor_stands(json.dumps(kept_floor), "trial", None, [])), True,
          "the config database's identity not read: the floor is not said to stand")
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": {}}), "trial", None, [at_one])), True,
          "the floor's data gone")
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": {**FLOOR_HELD, "floor": "0"}}), "trial", None,
                            [at_one])), True, "the floor lowered")
    holds(bool(floor_stands(json.dumps({**kept_floor, "metadata": {}}), "trial", None, [at_one])), True,
          "the floor no release's")
    holds(bool(floor_stands('Error from server (NotFound): configmaps "x" not found', "trial", None, [at_one])),
          True, "the floor gone")
    ran = []

    def asked(data):
        data = dict(data)

        def run(args, **_):
            ran.append(args[3])
            if args[3] == "patch":
                data.update(json.loads(args[args.index("-p") + 1])["data"])
            return Answered(json.dumps({**kept_floor, "data": data, "metadata": {
                **kept_floor["metadata"], "resourceVersion": "7"}}))
        return run
    holds(floor_stands(floor_asked("ns", "trial-meridian-runtime", write=True, run=asked({})), "trial", None,
                       [at_one]) == []
          and ran == ["get", "patch", "get"], True, f"an empty floor written once, then read, and standing ({ran})")
    holds("not written without one" in floor_asked("ns", "trial-meridian-runtime", write=True, run=lambda *a, **k:
          Answered(json.dumps({**kept_floor, "data": {}}))), True, "a floor read with no version is not written")
    # The write is conditional on what was read (review-b1-pr2-r2-b F3): a
    # member's first raise landing between the read and the write is never
    # merged over, and the floor it wrote is read again instead.
    one = {"generation": 2, "cause": FIRST_IDENTITY, "database_identity": "73/00000001", "by": "c", "at": "t"}
    leased = {"floor": "2", "deployment": "DEP-1", "raises": json.dumps([one])}
    raced, bodies = [], []

    def racing(args, **_):
        raced.append(args[3])
        if args[3] == "patch":
            bodies.append(json.loads(args[args.index("-p") + 1]))
            return Answered("", 1, 'Error from server (Conflict): Operation cannot be fulfilled on configmaps '
                            '"trial-meridian-runtime-generation-floor": the object has been modified')
        read = {**kept_floor, "data": {} if raced.count("get") == 1 else leased}
        return Answered(json.dumps({**read, "metadata": {**kept_floor["metadata"], "resourceVersion": "41"}}))
    said = floor_asked("ns", "trial-meridian-runtime", write=True, run=racing)
    holds(bodies and bodies[0].get("metadata", {}).get("resourceVersion") == "41", True,
          f"the floor's write names the version it read, so the API refuses it over a raise since ({bodies})")
    holds(raced == ["get", "patch", "get"] and floor_data(said)[0] == leased, True,
          f"a write refused as a conflict is not made again over the raise: the floor is read again ({raced})")
    raced.clear()
    floor_asked("ns", "trial-meridian-runtime", write=True, run=lambda args, **_: racing(
        ["", "", "", args[3], *args[4:]]) if args[3] == "patch" else (raced.append("get") or Answered(json.dumps(
            {**kept_floor, "data": {}, "metadata": {**kept_floor["metadata"], "resourceVersion": "41"}}))))
    holds(raced.count("patch") == FLOOR_WRITES and raced[-1] == "get", True,
          f"a floor still empty after a conflict is written again from a new read at most ({raced})")
    # The first leased start's raise (M2 6.4): 1 to 2, the floor not written over.
    ran.clear()
    said = floor_asked("ns", "trial-meridian-runtime", write=True, run=asked(leased))
    holds(ran == ["get"], True, "a floor a raise wrote is not written over")
    held = floor_data(said)[0]
    holds(floor_first_raised(held, [at_one]), False, "the first leased start raised for the first identity, 1 to 2")
    holds(bool(floor_first_raised({**held, "raises": "[]"}, [at_one])), True, "no raise at a leased start")
    holds(bool(floor_first_raised({**held, "raises": json.dumps([{**one, "cause": NEW_TIMELINE}])}, [at_one])), True,
          "the first raise said as a timeline's")
    holds(bool(floor_first_raised(held, [])), True, "the config database's identity not read at a leased start")
    # review-b1-pr2-r2-b H1: the ruling's own words, floor 2 with one entry,
    # held against the identity the config database is read at.
    again = {**one, "generation": 3, "cause": NEW_TIMELINE}
    twice = {"floor": "3", "deployment": "DEP-1", "raises": json.dumps([one, again])}
    holds(bool(floor_first_raised(twice, [at_one])), True,
          "floor 3 with two entries for one identity is not the first leased start's floor 2 with one entry")
    holds(bool(floor_first_raised(twice, [at_one, at_two])), True, "nor where the database moved: one identity twice")
    holds(bool(floor_first_raised(held, [at_two])), True,
          "floor 2 with one entry, for an identity the config database was not at")
    holds(bool(floor_first_raised({**held, "floor": "3"}, [at_one])), True, "one entry to 2 under a floor at 3")
    moved = {"floor": "3", "deployment": "DEP-1", "raises": json.dumps([one, {**again, "database_identity": at_two}])}
    holds(bool(floor_first_raised(moved, [at_one])), True,
          "two entries where the config database stayed at one identity")
    holds(floor_first_raised(moved, [at_one, at_two]), False,
          "the database's set rolled under the upgrade: the first identity's raise, then the new timeline's")
    holds(floor_first_raised({**moved, "floor": "4", "raises": json.dumps([{**one, "database_identity": at_two}, {
        **again, "database_identity": "73/00000003"}, {**again, "generation": 4, "database_identity":
                                                       "73/00000004"}])}, [at_one, "73/00000004"]), False,
          "a timeline between two reads, which no read met, is one the database was at (PR CI 49121789549)")
    holds(bool(floor_first_raised(moved, ["74/00000001", at_two])), True,
          "no timeline is spanned between two systems' identities")
    holds(bool(floor_first_raised({**moved, "raises": json.dumps([one, {**again, "generation": 2,
          "database_identity": at_two}])}, [at_one, at_two])), True, "a later raise not above the one before")
    holds(identities_spanned([at_one, "", "73/00000004", "73/00000004", "x"]) == [
        at_one, at_two, "73/00000003", "73/00000004", "x"], True, "the identities spanned by the reads, in order")
    holds(identities_spanned(["73/0000000A", "73/0000000C"])[1] == "73/0000000B", True,
          "a timeline is said as the database says it: eight hex digits, upper case")
    stray = {**leased, "floor": "3", "raises": json.dumps([one, {**again, "database_identity": "73/00000009"}])}
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": stray}), "trial", held, [at_one])), True,
          "a raise added for an identity the config database was never seen at")
    holds(bool(floor_stands(json.dumps({**kept_floor, "data": stray}), "trial", held, [at_one, at_two])), True,
          "nor one past every identity it was seen at")

    def stands(data, seen=(at_one,), current=None):
        return floor_stands(json.dumps({**kept_floor, "data": data}), "trial", held, list(seen), current)
    holds(stands(leased), False, "the second upgrade on the identity answered raises nothing")
    newer = {**one, "generation": 3, "cause": NEW_TIMELINE, "database_identity": at_two}
    timeline = {**leased, "floor": "3", "raises": json.dumps([one, newer])}
    holds(stands(timeline, [at_one, at_two]), False, "a raise for a new control timeline seen since, added")
    holds(bool(stands(timeline)), True, "a raise added and the control timeline not seen to move: raises nothing")
    holds(bool(stands({**leased, "floor": "3", "raises": json.dumps([one, {**newer, "database_identity":
          at_one}])})), True, "raised again for the identity answered")
    holds(bool(stands({**leased, "floor": "3", "raises": json.dumps([one, {**newer, "cause": FIRST_IDENTITY}])},
                      [at_one, at_two])), True, "a second first identity")
    holds(bool(stands({**leased, "raises": json.dumps([newer])}, [at_one, at_two])), True, "the first raise gone")
    holds(bool(stands({**leased, "floor": "1"})), True, "lowered below a raise it lists")
    holds(bool(stands({**leased, "deployment": "DEP-2"})), True, "written with no raise added")
    holds(stands(leased, current=at_one), False, "a member with a lease writes: the identity now is one listed")
    holds(bool(stands(leased, [at_one, at_two], current=at_two)), True,
          "a member with a lease writes on a timeline the floor lists no raise for")
    holds(stands(timeline, [at_one, at_two], current=at_two), False, "and on one it does")
    holds(bool(stands(leased, [], current="")), True, "the identity now not read")
    holds(floor_stands(json.dumps({**kept_floor, "data": {**FLOOR_HELD, "floor": "2", "deployment": "DEP-1",
          "raises": json.dumps([one])}}), "trial", None, [at_one]), False,
          "the harness's floor, then a leased start's first raise, under the first identity")
    # An arm's floor, held with the identity read before it and at each look.
    arm = FloorHeld()
    arm.saw(at_one)
    after = json.dumps({**kept_floor, "data": timeline})
    holds(arm.faults(after, "trial", at_two, written=True, leased=True), False,
          "after an upgrade that rolled the database's set: both identities' raises, the one now listed")
    holds(arm.faults(after, "trial", at_two), False, "rolled back on the same timeline: nothing added")
    third = {**newer, "generation": 4, "database_identity": "73/00000003"}
    rolled = json.dumps({**kept_floor, "data": {**timeline, "floor": "4", "raises": json.dumps([one, newer, third])}})
    holds(bool(arm.faults(rolled, "trial", at_two)), True, "a raise added with the database still where it was")
    arm.since.pop()
    holds(arm.faults(rolled, "trial", "73/00000003", leased=True), False,
          "upgraded again after the rollback rolled the set: the new timeline's raise, listed")
    holds(bool(arm.faults(rolled, "trial", "73/00000004", leased=True)), True,
          "a member with a lease writes at an identity the floor does not list")
    holds(bool(arm.faults(rolled, "trial", "")), True, "an identity not read at a look")
    fresh = FloorHeld()
    holds(fresh.faults(json.dumps({**kept_floor, "data": leased}), "trial", at_one, written=True, leased=True), False,
          "the first leased start with the database at one identity throughout: floor 2 with one entry")
    holds(bool(FloorHeld().faults(after, "trial", at_two, written=True, leased=True)), True,
          "two entries, and the database read at one identity only")
    # The one repeat ruled (2026-12-21; PR CI 50963125803, ha upgrade): the
    # upgrade that applies config's 0044 finds a record that names no
    # identity answered, and its first leased start raises once more for the
    # one the floor lists. Its floor there: 2, then 3 for one identity, then
    # a raise for each timeline the upgrade's roll of the set made.
    arms = []

    def upgraded_floor(raises, before=(one,), config=(40, 44), seen=(at_one, at_one), floor=None):
        """An arm's faults after an upgrade: `before` listed before it
        (None: the floor not read), config's schema `config`, the database
        at `seen` before it and since, and `raises` listed now."""
        kept = FloorHeld()
        kept.found("not found" if before is None else json.dumps({**kept_floor, "data": {
            **leased, "floor": str(before[-1]["generation"]) if before else "1", "raises": json.dumps(list(before))}}),
            {"config": config[0]} if config[0] else {})
        for identity in seen[:-1]:
            kept.saw(identity)
        arms.append(kept)
        now = {**leased, "floor": str(floor or raises[-1]["generation"]), "raises": json.dumps(raises)}
        return kept.faults(json.dumps({**kept_floor, "data": now}), "trial", seen[-1], written=True, leased=True,
                           schemas={"config": config[1]} if config[1] else {})
    holds(upgraded_floor([one, again]), False, "0044 applied: the identity answered before it raised for once more")
    rolls = [one, again, *({**again, "generation": generation, "database_identity": f"73/{generation - 2:08d}"}
                           for generation in (4, 5, 6))]
    holds(upgraded_floor(rolls, seen=(at_one, "73/00000004")), False,
          "that run's floor: the repeat, then the raises of the three timelines the set's roll made")
    holds(upgraded_floor([one, newer, {**newer, "generation": 4}], before=(one, newer), seen=(at_one, at_two)), False,
          "the last of two identities listed before 0044, raised for once more")
    # Condition 3, "otherwise it raises": where the floor listed a raise, the
    # upgrade applied 0044 and the database's identity did not move, a repeat
    # that is missing is a fault (ruled 2026-12-21).
    holds(bool(upgraded_floor([one])), True, "0044 applied, the identity as it was, and nothing raised again")
    holds(arms[-1].unread, False, "judged on what was read")
    holds(upgraded_floor([one], config=(44, 45)), False, "0044 applied before: nothing raised again, as ruled")
    holds(upgraded_floor([one], before=()), False, "nothing listed before the upgrade: its first raise alone")
    holds(upgraded_floor([one], before=(), config=(None, 44)) or arms[-1].unread, False,
          "nor is anything said of a floor that listed nothing")
    holds(upgraded_floor([one, newer], seen=(at_one, at_two)), False,
          "the identity moved: the new one's raise stands in the repeat's place")
    for what, missing in {"floor": dict(before=None), "schema before": dict(config=(None, 44)),
                          "schema after": dict(config=(40, None)), "identity": dict(seen=(at_one,))}.items():
        holds(upgraded_floor([one], **missing), False, f"nothing raised again, the {what} not read: not a fault")
        holds(what.split()[0] in " ".join(arms[-1].unread), True,
              f"but said: the {what} was not read ({arms[-1].unread})")
    for what, faults in {
        "a second repeat": upgraded_floor([one, again, {**again, "generation": 4}]),
        "a second repeat, after a timeline's raise": upgraded_floor(
            [one, again, {**newer, "generation": 4}, {**again, "generation": 5}], seen=(at_one, at_two)),
        "a repeat of the new timeline's raise": upgraded_floor(
            [one, again, {**newer, "generation": 4}, {**newer, "generation": 5}], seen=(at_one, at_two)),
        "a repeat for an identity that is not the last listed before": upgraded_floor(
            [one, newer, {**again, "generation": 4}], before=(one, newer), seen=(at_one, at_two)),
        "a repeat that is not the first raise after those listed before": upgraded_floor(
            [one, newer, {**again, "generation": 4}], seen=(at_one, at_two)),
        "a repeat where 0044 was applied before": upgraded_floor([one, again], config=(44, 45)),
        "a repeat where 0044 was applied before, no migration since": upgraded_floor([one, again], config=(44, 44)),
        "a repeat where 0044 is not applied yet": upgraded_floor([one, again], config=(40, 43)),
        "a repeat, config's schema not read before": upgraded_floor([one, again], config=(None, 44)),
        "a repeat, config's schema not read after": upgraded_floor([one, again], config=(40, None)),
        "a repeat a generation too far": upgraded_floor([one, {**again, "generation": 4}]),
        "a repeat a generation too far, before a timeline's raise": upgraded_floor(
            [one, {**again, "generation": 4}, {**newer, "generation": 5}], seen=(at_one, at_two)),
        "a repeat at the generation it repeats": upgraded_floor([one, {**again, "generation": 2}]),
        "a repeat under the first identity's cause": upgraded_floor([one, {**again, "cause": FIRST_IDENTITY}]),
        "a repeat, no floor read before": upgraded_floor([one, again], before=None),
        "a repeat, nothing listed before": upgraded_floor([one, again], before=()),
        "a repeat, and an entry held before it changed": upgraded_floor([{**one, "by": "d"}, again]),
        "the floor above the repeat": upgraded_floor([one, again], floor=4),
    }.items():
        holds(bool(faults), True, f"{what} is a fault")
    # What the floor listed before the upgrade begins what it lists after it,
    # and the floor is never lower (the review of 2026-12-22, E): a floor
    # whose raises are gone lists none, and read as one no lease raised.
    def after_it(data, before=None, leased_start=False):
        """An arm's faults after an upgrade over the floor `before` (None:
        the one raise listed; "" not read), `data` the floor's now."""
        kept = FloorHeld()
        kept.found("no answer" if before == "" else json.dumps({**kept_floor, "data": before or leased}), {"config": 44})
        kept.saw(at_one)
        arms.append(kept)
        return kept.faults(json.dumps({**kept_floor, "data": data}), "trial", at_one, written=True, leased=leased_start,
                           schemas={"config": 44})
    bare = {key: value for key, value in leased.items() if key != "raises"}
    for what, data in {"the raises gone": bare, "the raises emptied": {**leased, "raises": "[]"},
                       "a raise listed before changed": {**leased, "raises": json.dumps([{**one, "by": "d"}])},
                       "the raises not reading": {**leased, "raises": "{"},
                       "the floor lowered": {**leased, "floor": "1"}}.items():
        holds(bool(after_it(data)), True, f"after an upgrade, {what}: a fault")
    holds(after_it(leased), False, "after an upgrade that raised nothing, the floor as it was")
    holds(after_it({**bare, "floor": "1"}, before={**bare, "floor": "1"}), False, "a floor that listed none before lists none")
    holds(after_it(bare, before=""), False, "the floor before the upgrade not read: not a fault")
    holds("no answer" in getattr(arms[-1], "unheld", ""), True, f"but said ({getattr(arms[-1], 'unheld', '')})")
    holds(after_it(leased, before={**leased, "raises": "{"}), False, "the raises before the upgrade not reading: not a fault")
    # What `carried_on` passes over is said (the second review, 10).
    for floor in ("", "two"):
        holds(after_it(leased, before={**leased, "floor": floor}), False, "the floor before the upgrade no number: not a fault")
        holds(f"the floor before the upgrade is {floor or 'none'}, no number" in arms[-1].unheld, True,
              f"but said ({arms[-1].unheld})")
    many = [{**one, "generation": generation, "database_identity": f"73/{generation:08d}"} for generation in range(2, 66)]
    full = {**leased, "floor": "65", "raises": json.dumps(many)}
    after_it({**full, "floor": "66", "raises": json.dumps([*many[1:], {**many[-1], "generation": 66}])}, before=full)
    holds("64 raises before the upgrade, the most it keeps" in arms[-1].unheld, True,
          f"a floor that lists all it keeps drops its oldest: said, not judged ({arms[-1].unheld})")
    after_it(leased, before={**leased, "raises": "{"})
    holds("do not read" in arms[-1].unheld, True, f"but said ({arms[-1].unheld})")
    for what, text, name in (("the cluster's", harness, "arm"), ("the failover harness's", failover, "UPGRADE_FLOOR")):
        holds(f"if written and {name}.unheld:" in text, True, f"{what} arm says so")
    kept = FloorHeld()
    kept.found(json.dumps({**kept_floor, "data": leased}), {"config": 40})
    kept.faults(json.dumps({**kept_floor, "data": twice}), "trial", at_one, written=True, leased=True,
                schemas={"config": 44})
    holds(kept.faults(json.dumps({**kept_floor, "data": twice}), "trial", at_one, leased=True), False,
          "the second upgrade, on the identity the record names now, raises nothing")
    holds(bool(kept.faults(json.dumps({**kept_floor, "data": {**twice, "floor": "4", "raises": json.dumps(
        [one, again, {**again, "generation": 4}])}}), "trial", at_one, leased=True, schemas={"config": 44})), True,
          "nor may it: the repeat is the first upgrade's alone")
    # Every upgrade arm reads the floor and config's schema before its
    # upgrade, and the schema again where it holds the floor after it.
    for what, text, found, upgrade in (
            ("the cluster's", harness, "floor_found(schemas)\n", "        upgraded(s)\n"),
            ("host paths'", harness, "floor_found(schemas, namespace, full, asked)\n",
             'up = helm("upgrade", release, CHART, "--reset-values"'),
            ("the failover harness's", failover, "UPGRADE_FLOOR.found(rollout.floor_asked(NAMESPACE, FULL), "
             "schemas)\n", '    began = time.time()\n    repository, _, tag = IMAGE.rpartition(":")')):
        holds(0 <= text.find(found) < text.find(upgrade, text.find(found)) < text.find(found) + 1500, True,
              f"{what} arm reads the floor before its upgrade")
    holds("schemas_now(ask) if written else None)" in harness and "schemas=schemas_now() if written else None)"
          in failover, True, "and the stores' schemas again as it holds the floor after it")
    # The right to the floor is held wherever the floor is, and a wait that
    # ends unsettled names every pod not ready.
    for what, text, call in (
            ("the cluster's", harness, 'floor_grant(*where, release or RELEASE, () if rolled_back else ("conductor",),'),
            ("the failover harness's", failover, "floor_grant(NAMESPACE, FULL, RELEASE, due, not rolled_back)")):
        held = text[text.find("def floor_held("):]
        holds(call in held[:held.find("\ndef ", 1)], True, f"{what} arm holds the right to the floor with it")
    holds("rolled_back=True, due=sorted(leases))" in failover, True, "after a rollback, of each copy left up")
    unsettled = failover[failover.find("def not_settled("):]
    holds("rollout.not_ready_said(NAMESPACE, RELEASE)" in unsettled[:unsettled.find("\ndef ", 1)], True,
          "a wait that ends unsettled names each pod not ready")
    # Which stores an upgrade moved, from each store's schema version read
    # before and after it (SCHEMAS_SQL's answer, `store|version` a line).
    holds("= 'schema_migration' then 'street'" in SCHEMAS_SQL and "or c.relname = 'schema_migration'" in SCHEMAS_SQL,
          True, "the street store's migration table, which carries no prefix, is read as the street store's")
    holds(migrations_sql("street").endswith(" from schema_migration") and "street_schema_migration" not in
          migrations_sql("street"), True,
          "the street store's migration rows are read from schema_migration, which carries no prefix (PR CI "
          "49121789549: relation \"street_schema_migration\" does not exist)")
    holds(migrations_sql("book").endswith(" from book_schema_migration"), True,
          "every other store's from its own <store>_schema_migration")
    holds("= 'instrument_schema_version' then 'instrument'" in SCHEMAS_SQL and "or c.relname = "
          "'instrument_schema_version'" in SCHEMAS_SQL, True, "the instrument store's version, which has no migration table")
    holds(not_ruled(schemas_moved(schemas_read("instrument|19"), schemas_read("instrument|20"))) == ["instrument"], True,
          "and an upgrade that moves it ends the arm by its name: no rollback across one is ruled")
    before = schemas_read("book|17\nconfig|35\ndashboard|17\nlake|32\nstreet|14")
    holds(before == {"book": 17, "config": 35, "dashboard": 17, "lake": 32, "street": 14}, True,
          "each store's version read")
    holds(schemas_moved(before, {**before, "dashboard": 18}) == ["dashboard"], True, "the dashboard moved, alone")
    holds(schemas_moved(before, before), False, "nothing moved")
    holds(schemas_moved(before, {**before, "config": 36, "dashboard": 18}) == ["config", "dashboard"], True,
          "two stores moved")
    holds(schemas_moved({}, before), False, "nothing read before the upgrade is nothing known to have moved")
    holds(schemas_moved(before, schemas_read("")), False, "nothing read after it, the same")
    holds(schemas_read("psql: error: connection refused\ndashboard|x\n|3"), False, "what is not a version is not read")
    # `meridian rollback-deployment`, as host paths ran it there: exit 1
    # after its limit, still waiting for the dashboard and nothing else.
    gave_up = ("  waiting: deployment/trial-hostpath-meridian-runtime-lake: 0 of 1 ready\n"
               "meridian rollback-deployment: after 10m, still waiting for:\n"
               "  - deployment/trial-hostpath-meridian-runtime-dashboard: 0 of 1 ready; "
               "pod/trial-hostpath-meridian-runtime-dashboard-6c8fb6cf48-j8kfk dashboard CrashLoopBackOff\n"
               "Revision 4 is applied. `meridian status -n meridian-e2e-hostpath` says where each component is.\n")
    dashboards = ["trial-hostpath-meridian-runtime-dashboard"]
    holds(waited_only_for(gave_up, dashboards), True, "the CLI gave up waiting for the dashboard alone")
    holds(waited_only_for(gave_up.replace(
        "Revision 4", "  - statefulset/trial-hostpath-meridian-runtime-broker: 0 of 1 ready\nRevision 4"), dashboards),
        False, "it was waiting for the broker too")
    holds(waited_only_for(gave_up.replace("-dashboard:", "-conductor:"), dashboards), False,
          "it was waiting for the conductor")
    holds(waited_only_for("Rolled back to revision 2.\n", dashboards), False, "it gave up on nothing")
    holds(waited_only_for(gave_up, []), False, "no workload is excused")
    # The wait: rolled out is rolled out; refused as ruled ends the wait
    # where a migration moved, and never where none did; neither, at the
    # limit, says what was left. No look sleeps before it, and none after
    # the limit.
    def waited(looks, moved, seconds=600):
        slept, reads = [], iter(looks)
        return rollback_settled("ns", "trial", moved, ours, seconds, read=lambda *_: next(reads),
                                sleep=slept.append) + (slept,)
    half = ["dashboard: 1 of 2 on the new template"]
    holds(waited([(half, ["not yet"], {}), ([], [], {})], ["dashboard"])[:2] == ("rolled out", []), True,
          "rolled out at the second look")
    state, left, told, slept = waited([(half, ["x: not refused"], {}), (half, [], {"x": sentence})], ["dashboard"])
    holds((state, left, slept) == ("refused as ruled", half, [5]), True, "refused as ruled at the second look")
    holds(refusal_said(told) == [f"x: {sentence}"], True, "and the pod's sentence is kept to be said")
    state, left, _, slept = waited([(half, half, {})] * 120, [])
    holds((state, left, len(slept)) == ("", half, 119), True, "nothing moved: never excused, 600 s and no longer")
    state, left, _, slept = waited([(half, ["x: ended with exit 1, not saying"], {})] * 120, ["dashboard"])
    holds(state == "" and left == ["x: ended with exit 1, not saying"] and len(slept) == 119, True,
          "a crash that is not the refusal is waited for to the limit and fails")
    holds(waited([(half, [], {})], ["dashboard"], seconds=0)[:2] + (waited([(half, half, {})], [], seconds=0)[3],)
          == ("refused as ruled", half, []), True, "read once, with no wait, where the limit is 0")
    # The ha arm's rollback across NATS's one-way step: the broker's
    # JetStream set is not waited for, every other set is, and nothing is
    # excused unless named.
    broker = {"metadata": {"name": "fo-meridian-runtime-broker-jetstream"},
              "spec": {"replicas": 3, "updateStrategy": {"type": "RollingUpdate"}},
              "status": {"replicas": 3, "updatedReplicas": 1, "readyReplicas": 2,
                         "currentRevision": "a", "updateRevision": "b"}}
    database = {**broker, "metadata": {"name": "fo-meridian-runtime-database"}}
    excused = ["fo-meridian-runtime-broker-jetstream"]
    holds(unfinished([], excusing([broker], excused)), False, "the broker's set excused: not waited for")
    holds(bool(unfinished([], excusing([broker, database], excused))), True, "the database's set still is")
    holds(bool(unfinished([], excusing([broker], ()))), True, "nothing excused: the broker's set is waited for")
    asked = []
    rollback_settled("ns", "trial", [], ours, 0, read=lambda *args: asked.append(args[4]) or ([], [], {}),
                     excused=excused)
    holds(asked == [excused], True, "the wait passes the excused sets to each read")
    # An upgrade as it went forward (PR 247): the broker's last server, each
    # member, and the stop for serving, from the upgrade's start.
    def pod_at(name, at):
        conditions = [] if at is None else [{"type": "Ready", "status": "True", "lastTransitionTime": at}]
        return {"metadata": {"name": name}, "status": {"conditions": conditions}}
    start = 1766027400  # 2025-12-18T03:10:00Z
    lines, measured = rolled_forward(
        start, [pod_at("broker-0", "2025-12-18T03:12:33Z"), pod_at("broker-1", "2025-12-18T03:12:29Z")],
        [("street", [pod_at("street-a", "2025-12-18T03:12:40Z"), pod_at("street-b", None)]),
         ("launcher", [pod_at("launcher-a", "2025-12-18T03:00:00Z")])],
        [("order", "bor", [(start + 100) * 1000, (start + 103) * 1000, (start + 160) * 1000, (start + 30) * 1000]),
         ("price", "lake", [])])
    holds(lines == [
        "the broker: its last server ready +153s after the upgrade began (broker-0 ready +153s, broker-1 ready +149s)",
        "street: street-a ready +160s, street-b not ready",
        "launcher: launcher-a ready since before the upgrade began",
        "the stop for serving, order (bor): writes not answered from +100s to +103s, 3.0s, the longest of 3 "
        "run(s) and 4 write(s) not answered",
        "the stop for serving, price (lake): every write was answered"], True,
        f"an upgrade's forward times, each from its start: {lines}")
    holds(measured == {"broker_last_server_ready_s": 153, "street_first_ready_s": 160, "bor_stop_s": 3.0,
                       "lake_stop_s": 0}, True, f"and the same as a figure: {measured}")
    holds(rolled_forward(start, [pod_at("broker-0", None)], [], [])[0]
          == ["the broker: not every server is ready (broker-0 not ready)"], True,
          "a broker server not ready is said, and no time given for the last")
    across_the_grammar_each_unready_pod_is_held_to_a_named_reason(holds)
    a_restarted_containers_last_words_are_read_at_the_check(holds)
    the_right_to_the_floor_is_held_with_it(holds)
    each_pod_not_ready_is_named_with_its_last_line(holds)
    # The stores of these cases are refused what they ask on a connection, as
    # the instrument store is; rolls_login_self_test.py has the refused login.
    with mock.patch.object(rolls_self_test.rolls, "by_its_own_login", lambda component: False):
        rolls_self_test.self_test(holds)
        rolls_times_self_test.self_test(holds)
    rolls_lapsed_self_test.self_test(holds)
    rolls_login_self_test.self_test(holds)
    ended_ahead_self_test.self_test(holds)
    moved_self_test.self_test(holds)
    for line in failed:
        print(f"rollout self-test: {line}", file=sys.stderr)
    if not failed:
        print("rollout: self-test OK")
    return 1 if failed else 0
