"""The cluster jobs' own scripts, tested with stand-ins and no network: part
of `make e2e-harness-check`.

- tools/ci-k3s-images.sh: k3d's own images are fetched, saved and loaded
  beside the node image, k3s's system images loaded from the airgap tarball
  alone, which the bring-up hands CoreDNS to every node from before it
  restarts it, and the airgap tarball's fetch backs off between
  tries, a bounded number of them, within the 300 s that bounded it before
  (queue run 45307348738: a 403 on all seven tries inside one minute).
- tools/ci-watchdog.sh proof pulls: the host pulled nothing while the
  cluster was made, or the job fails (run 45300919431 died on k3d's pull);
  a pull by kube-system is a warning naming the image, as on main, where it
  was said and never failed a job (a known gap: CoreDNS, 4 of 52
  three-agent jobs).
- tools/ci-watchdog.sh verdict: a failed job's last line names the failed
  check, or the step that died where no check ran (v31a item 11).
- e2e/cluster/nodes-steady.sh: the cluster is ready only when every node is
  Ready and no node container is restarting, its restart count steady
  (v31a item 11; queue run 45395079443's agent-2 restart-looped while every
  ready wait passed).
- e2e/cluster/image-load.sh: an image that never reached a node says that
  node's container state (restarts, exit code, OOMKilled) and its log's first
  and last 200 lines (e2e/cluster/node-state.sh), as the watchdog's evidence does for
  every node (v31a item 11).
- tools/store-suites.sh: a CI leg's share of every store suite reaches
  nextest, and a run of no leg asks for whole suites.
- the Makefile's e2e-cluster-k3d: a failed run says every node container's
  state and its log's last 200 lines into .e2e-k3d-nodes.log before the
  cluster is removed (PR CI 49179482006: a node's k3s restarted mid-run and
  nothing kept said why).
- tools/ci-watchdog.sh kernel-again: the kernel's log read again at the end
  for stall lines, which a hung task writes about two minutes after it
  blocks, after the proof's read; said, and never failing (v31a item 11).
- tools/ci-sdk.sh: interop reads the SDK release tools/ci-sdk.txt pins, and
  another ref only where a run names it, said as a warning (v31a item 11).
  The pin is a release wherever the change goes into main; it may name a
  branch, said as a warning, only where the change goes into another branch
  (a contract's stage branch), read from PRE_PUSH_BASE here and from the
  pull request's or the merge group's base in CI, and main where neither
  says (P31a-4, 2026-12-04).
- tools/ci-upgrade-chart.sh: the upgrade runs start from the chart published
  last, or from the one a stage branch pins, whose commit the branch must
  hold; a pin on a change going into main fails.
- tools/release-candidate.sh tag --proof and read: the proof of a tree goes
  on its candidate as the list's annotations, and none without it; read
  says the list's annotations and its images' version, and fails where
  there is no list.
- tools/release-candidate.sh version: the version names the commit the
  branch carried by its first 7 characters, as publish does, whatever
  length git would choose.
- tools/release-candidate.sh withdraw: the list tagged again from the same
  images with no proof and read back; none to withdraw passes; a proof
  still there after the tries fails, naming the tree.
- publish.yaml's "Promote the tested images" step, run as publish runs it,
  and tools/release-candidate.sh promote: both candidates of a tree are
  read before a tag moves, and promoted by the digests read, only where
  they say one version; a pair read while a run of ci was tagging them
  again, one repository after the other, is read again, a bounded number
  of tries (publish run 48302014575: the runtime's said 0.1.856 and the
  analytics' 0.1.858, found after both `latest` tags had moved).
"""

import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import tempfile
import unittest

TOOLS = os.path.dirname(os.path.abspath(__file__))


def stub(directory, name, body):
    path = os.path.join(directory, name)
    with open(path, "w") as f:
        f.write("#!/bin/sh\n" + body)
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)


class K3sImages(unittest.TestCase):
    """ci-k3s-images.sh in a copy of tools/, with curl, docker and sleep
    stood in for: each records its calls."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="c4a-k3s-")
        self.tools = os.path.join(self.root, "tools")
        self.bin = os.path.join(self.root, "bin")
        self.calls = os.path.join(self.root, "calls")
        os.makedirs(self.tools)
        os.makedirs(self.bin)
        shutil.copy(os.path.join(TOOLS, "ci-k3s-images.sh"), self.tools)
        shutil.copy(os.path.join(TOOLS, "ci-tools.txt"), self.tools)
        self.payload = b"the airgap tarball"
        digest = hashlib.sha256(self.payload).hexdigest()
        with open(os.path.join(self.tools, "ci-k3s-images.txt"), "w") as f:
            for arch in ("x86_64", "aarch64"):
                f.write(f"v1.0.0-k3s1 {arch} {digest}\n")
        with open(os.path.join(self.root, "payload"), "wb") as f:
            f.write(self.payload)
        # curl fails (exit 22) while $CURL_FAILS counts down, then writes the
        # payload to its -o file.
        stub(self.bin, "curl", f"""
echo "curl $*" >>{self.calls}
n=$(cat {self.root}/fails 2>/dev/null || echo 0)
if [ "$n" -gt 0 ]; then echo $((n - 1)) >{self.root}/fails; exit 22; fi
while [ $# -gt 0 ]; do [ "$1" = -o ] && cp {self.root}/payload "$2"; shift; done
""")
        stub(self.bin, "sleep", f'echo "sleep $1" >>{self.calls}\n')
        stub(self.bin, "docker", f"""
echo "docker $*" >>{self.calls}
case "$1" in
  save) while [ $# -gt 0 ]; do [ "$1" = -o ] && echo image >"$2"; shift; done ;;
esac
""")

    def tearDown(self):
        shutil.rmtree(self.root)

    def run_script(self, *args, fails=0, env=None):
        with open(os.path.join(self.root, "fails"), "w") as f:
            f.write(str(fails))
        environ = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", **(env or {}))
        return subprocess.run(["sh", os.path.join(self.tools, "ci-k3s-images.sh"), *args],
                              capture_output=True, text=True, env=environ)

    def said(self, prefix):
        with open(self.calls) as f:
            return [line.split(" ", 1)[1].strip() for line in f if line.startswith(prefix + " ")]

    def k3d(self):
        with open(os.path.join(TOOLS, "ci-tools.txt")) as f:
            for line in f:
                if "/k3d-io/k3d/releases/download/v" in line:
                    return line.split("/download/v")[1].split("/")[0]
        raise AssertionError("tools/ci-tools.txt pins no k3d")

    def test_k3d_s_own_images_are_fetched_saved_and_loaded_beside_the_node_image(self):
        images = os.path.join(self.root, "images")
        done = self.run_script("fetch", images, "v1.0.0-k3s1")
        self.assertEqual(done.returncode, 0, done.stderr)
        k3d = self.k3d()
        want = ["rancher/k3s:v1.0.0-k3s1", f"ghcr.io/k3d-io/k3d-proxy:{k3d}", f"ghcr.io/k3d-io/k3d-tools:{k3d}"]
        self.assertEqual([c.split()[-1] for c in self.said("docker") if c.startswith("pull")], want)
        loaded = self.run_script("load", images, "v1.0.0-k3s1")
        self.assertEqual(loaded.returncode, 0, loaded.stderr)
        # Three saved images, and k3s's system images from the airgap tarball.
        self.assertEqual(len([c for c in self.said("docker") if c.startswith("load")]), 4)
        self.assertEqual([c.split()[-1] for c in self.said("docker") if c.startswith("image inspect")], want)
        # A second fetch finds all three kept, and pulls nothing more.
        again = self.run_script("fetch", images, "v1.0.0-k3s1")
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertEqual(len([c for c in self.said("docker") if c.startswith("pull")]), 3)

    def test_load_puts_k3s_s_system_images_in_docker_from_the_airgap_tarball_alone(self):
        # So the bring-up can hand CoreDNS to every node before it restarts
        # it, the host pulling nothing (the Makefile's e2e-cluster-k3d).
        images = os.path.join(self.root, "images")
        self.assertEqual(self.run_script("fetch", images, "v1.0.0-k3s1").returncode, 0)
        stub(self.bin, "zstd", f'echo "zstd $*" >>{self.calls}\ncat "$2"\n')
        loaded = self.run_script("load", images, "v1.0.0-k3s1")
        self.assertEqual(loaded.returncode, 0, loaded.stderr)
        tarball = os.path.join(images, "k3s-airgap-images-" + ("arm64" if os.uname().machine in ("arm64", "aarch64")
                                                               else "amd64") + ".tar.zst")
        self.assertEqual(self.said("zstd"), [f"-dc {tarball}"])
        self.assertEqual(len([c for c in self.said("docker") if c.startswith("pull")]), 3)

    def test_the_cache_key_names_k3d_s_version(self):
        done = self.run_script("key", "v1.0.0-k3s1")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertTrue(done.stdout.strip().endswith(f"-k3d-{self.k3d()}"), done.stdout)

    def test_a_refused_fetch_is_tried_again_after_waits_that_grow(self):
        done = self.run_script("fetch", os.path.join(self.root, "images"), "v1.0.0-k3s1", fails=2)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(len(self.said("curl")), 3)
        self.assertEqual(self.said("sleep")[:3], ["0", "15", "45"])
        self.assertIn("try 2 for", done.stderr)
        self.assertIn("(curl exit 22)", done.stderr)

    def test_a_fetch_refused_every_time_stops_after_a_bounded_number_of_tries(self):
        done = self.run_script("fetch", os.path.join(self.root, "images"), "v1.0.0-k3s1", fails=99)
        self.assertEqual(done.returncode, 1)
        self.assertEqual(len(self.said("curl")), 4)
        self.assertEqual(self.said("sleep"), ["0", "15", "45", "120"])
        self.assertIn("was not fetched in 4 tries, within 300s", done.stderr)
        self.assertEqual([c for c in self.said("docker") if c.startswith("pull")], [])

    def test_no_try_begins_past_the_bound(self):
        done = self.run_script("fetch", os.path.join(self.root, "images"), "v1.0.0-k3s1", fails=99,
                               env={"FETCH_WITHIN": "50"})
        self.assertEqual(done.returncode, 1)
        self.assertEqual(self.said("sleep"), ["0", "15", "45"])

    def test_each_try_ends_a_stalled_transfer(self):
        self.run_script("fetch", os.path.join(self.root, "images"), "v1.0.0-k3s1")
        self.assertIn("--speed-time 60", self.said("curl")[0])


class Watchdog(unittest.TestCase):
    """ci-watchdog.sh's file-only facts, in a directory of their own, so no
    .e2e-*.log of this checkout is read."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="c4a-watchdog-")
        self.make = os.path.join(self.dir, "make.log")

    def tearDown(self):
        shutil.rmtree(self.dir)

    READY = ("e2e-cluster-k3d: the cluster is ready, 41s after it was made\n"
             "e2e-cluster-k3d: images pulled while it was made: {system}\n"
             "e2e-cluster-k3d: images the host pulled while it was made: {host}\n")

    def run_watchdog(self, *args, log=None, steps=None, path=None):
        if log is not None:
            with open(self.make, "w") as f:
                f.write(log)
        env = {k: v for k, v in os.environ.items() if k not in ("GITHUB_STEP_SUMMARY", "GITHUB_OUTPUT")}
        if path is not None:
            env["PATH"] = f"{path}:{env['PATH']}"
        if steps is not None:
            env["STEPS"] = json.dumps(steps)
        return subprocess.run(["bash", os.path.join(TOOLS, "ci-watchdog.sh"), *args, self.make],
                              capture_output=True, text=True, cwd=self.dir, env=env)

    def ended(self, worker_name):
        """`end` run as a step's script under a stand-in worker named
        worker_name, which then sleeps: the stand-in's exit, and what it said."""
        step = f"bash {shlex.quote(os.path.join(TOOLS, 'ci-watchdog.sh'))} end {shlex.quote(self.make)}"
        worker = subprocess.Popen(["bash", "-c", f"exec -a {worker_name} bash -c {shlex.quote(step + '; sleep 5')}"],
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd=self.dir)
        try:
            said, _ = worker.communicate(timeout=40)
        finally:
            if worker.poll() is None:
                worker.kill()
        return worker.returncode, said

    def test_a_stalled_runner_s_job_ends_with_its_worker_killed(self):
        # The runs that died from 2026-12-05 hung in their first post step
        # until the job's limit: `end` kills the Runner.Worker above it, so
        # the job fails at once and no post step runs.
        code, said = self.ended("Runner.Worker")
        self.assertEqual(code, -9, said)
        self.assertIn("::error title=The job ends here::", said)

    def test_no_worker_above_kills_nothing_and_says_so(self):
        code, said = self.ended("Other.Process")
        self.assertEqual(code, 0, said)
        self.assertIn("::warning title=The job ends at its limit::", said)

    def last_line(self, *args, **kwargs):
        done = self.run_watchdog("verdict", *args, **kwargs)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout.strip().splitlines()[-1]

    # P-5's S-1 (PO 2026-12-11): the make never said the cluster was ready,
    # so the target that installs and tests never began. Red only then; a
    # log that cannot be read is a warning on a passing step, so it never
    # counts towards a signature.
    def test_ready_said_passes(self):
        done = self.run_watchdog("proof", "ready", log=self.READY.format(system="none", host="none")
                                 + "    FAILED: a check of ours\n")
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("::notice title=the cluster was made ready", done.stdout)

    def test_never_ready_fails(self):
        done = self.run_watchdog("proof", "ready", log=(
            "e2e-cluster-k3d: waiting for every node Ready, at most 300s\n"
            "e2e-cluster-k3d: gave up on kube-system's deployments to be available after 300s. It said:\n"
            "  the product said: e2e-cluster-k3d: the cluster is ready\n"))
        self.assertEqual(done.returncode, 1, done.stdout)
        self.assertIn("::error title=the cluster was never made ready", done.stdout)

    def test_ready_unreadable_is_a_warning(self):
        done = self.run_watchdog("proof", "ready", log="")
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("::warning title=ready: unreadable", done.stdout)

    # A log that holds the ready line but cannot be read is not its
    # absence: grep's own status decides (0 said, 1 not said, 2 or more a
    # warning that passes), so a read error never reads as "never made
    # ready" (review of ci-theme-1, finding 1).
    def grep_that_errs(self):
        stand_in = os.path.join(self.dir, "bin")
        os.makedirs(stand_in, exist_ok=True)
        stub(stand_in, "grep", 'echo "grep: make.log: Input/output error" >&2\nexit 2\n')
        return stand_in

    def test_ready_line_in_a_log_that_cannot_be_read_is_a_warning(self):
        with open(self.make, "w") as f:
            f.write(self.READY.format(system="none", host="none"))
        os.chmod(self.make, 0)
        try:
            # root reads a file of mode 000: there, grep's read error is
            # stood in for, as in the test below.
            path = self.grep_that_errs() if os.access(self.make, os.R_OK) else None
            done = self.run_watchdog("proof", "ready", path=path)
        finally:
            os.chmod(self.make, 0o644)
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("::warning title=ready: unreadable", done.stdout)
        self.assertNotIn("never made ready", done.stdout)

    def test_ready_when_grep_errs_is_a_warning(self):
        done = self.run_watchdog("proof", "ready", log=self.READY.format(system="none", host="none"),
                                 path=self.grep_that_errs())
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("::warning title=ready: unreadable", done.stdout)
        self.assertNotIn("never made ready", done.stdout)

    def test_pulls_none_from_either_passes(self):
        done = self.run_watchdog("proof", "pulls", log=self.READY.format(system="none", host="none"))
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("pulled nothing", done.stdout)

    def test_a_pull_by_the_host_fails(self):
        done = self.run_watchdog("proof", "pulls", log=self.READY.format(
            system="none", host="ghcr.io/k3d-io/k3d-proxy:5.9.0"))
        self.assertEqual(done.returncode, 1)
        self.assertIn("k3d-proxy", done.stdout)

    def test_a_pull_by_kube_system_is_a_warning_naming_the_image(self):
        done = self.run_watchdog("proof", "pulls", log=self.READY.format(
            system='"rancher/mirrored-coredns-coredns:1.14.7"; ', host="none"))
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("::warning ", done.stdout)
        self.assertIn("mirrored-coredns-coredns:1.14.7", done.stdout)
        self.assertNotIn("::error", done.stdout)

    def test_a_pull_by_both_fails_on_the_host_s_and_names_each(self):
        done = self.run_watchdog("proof", "pulls", log=self.READY.format(
            system='"rancher/mirrored-coredns-coredns:1.14.7"; ', host="ghcr.io/k3d-io/k3d-tools:5.9.0"))
        self.assertEqual(done.returncode, 1)
        self.assertIn("::error", done.stdout)
        self.assertIn("k3d-tools", done.stdout)
        self.assertIn("mirrored-coredns-coredns", done.stdout)

    def test_a_host_line_that_is_missing_fails(self):
        done = self.run_watchdog("proof", "pulls", log=(
            "e2e-cluster-k3d: images pulled while it was made: none\n"))
        self.assertEqual(done.returncode, 1)

    def test_a_cluster_never_ready_has_no_pulls_to_judge(self):
        done = self.run_watchdog("proof", "pulls", log="e2e-cluster-k3d: gave up on x after 300s. It said:\n")
        self.assertEqual(done.returncode, 0)
        self.assertIn("nothing to judge", done.stdout)

    def test_the_last_line_names_the_first_failed_check_and_how_many(self):
        line = self.last_line(log="    ok: the API answers\n"
                                  "    FAILED: broker: its servers restarted one at a time\n"
                                  "    FAILED: analytics: every copy has JetStream's work queue\n"
                                  "e2e-cluster-failover FAILED (ha): 2\n"
                                  "make[1]: *** [Makefile:1300: e2e-cluster-failover] Error 1\n",
                              steps={"make": {"outcome": "failure"}})
        self.assertEqual(line, "FAILED: broker: its servers restarted one at a time (the first of 2 failed checks)")

    def test_the_last_line_names_a_ready_wait_that_gave_up(self):
        line = self.last_line(log="e2e-cluster-k3d: waiting for kube-system's deployments, at most 300s\n"
                                  "e2e-cluster-k3d: gave up on kube-system's deployments to be available after 300s. It said:\n"
                                  "make: *** [Makefile:1080: e2e-cluster-k3d] Error 1\n",
                              steps={"make": {"outcome": "failure"}})
        self.assertEqual(line, "FAILED: making the cluster: gave up on kube-system's deployments to be available after 300s")

    def test_the_last_line_names_the_make_s_step_that_died_before_any_check(self):
        line = self.last_line(log="e2e-cluster: installing the chart\n"
                                  "Error: INSTALLATION FAILED: context deadline exceeded\n"
                                  "make[1]: *** [Makefile:1500: e2e-cluster] Error 1\n"
                                  "make: *** [Makefile:1093: e2e-cluster-k3d] Error 2\n",
                              steps={"make": {"outcome": "failure"}})
        self.assertEqual(line, "FAILED: the make's step Makefile:1500: e2e-cluster died before any check failed "
                               "(Error 1); its last line: Error: INSTALLATION FAILED: context deadline exceeded")

    def test_the_last_line_names_a_step_before_the_make(self):
        line = self.last_line(log="", steps={"images-built": {"outcome": "success"},
                                             "k3s-images": {"outcome": "failure"},
                                             "make": {"outcome": "skipped"}})
        self.assertEqual(line, "FAILED: the step k3s-images (failure), before the make ran")

    def test_the_last_line_names_a_make_cut_off_by_the_job_s_limit(self):
        line = self.last_line(log="e2e-cluster-failover: the driver writes\n",
                              steps={"make": {"outcome": "cancelled"}})
        self.assertEqual(line, "FAILED: the make was cancelled (the job's time limit) before any check failed; "
                               "its last line: e2e-cluster-failover: the driver writes")

    def test_the_last_line_names_a_make_that_failed_with_no_check_and_no_step_named(self):
        # A make killed before it could say which step died (no "make: ***"
        # line) is the make's failure, not a step after it.
        line = self.last_line(log="e2e-cluster-failover: the driver writes\n",
                              steps={"make": {"outcome": "failure"}})
        self.assertEqual(line, "FAILED: the make failed before any check failed, naming no step; "
                               "its last line: e2e-cluster-failover: the driver writes")

    def test_the_last_line_names_a_step_after_the_make(self):
        line = self.last_line(log=self.READY.format(system="none", host="x:1"),
                              steps={"make": {"outcome": "success"}, "pulls": {"outcome": "failure"}})
        self.assertEqual(line, "FAILED: the step pulls (failure), after the make")


class KernelAgain(unittest.TestCase):
    """ci-watchdog.sh kernel-again, with sudo, dmesg and journalctl stood
    in for: the kernel's log is a file the test writes."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="c4b2-kernel-")
        self.bin = os.path.join(self.dir, "bin")
        os.makedirs(self.bin)
        self.make = os.path.join(self.dir, "make.log")
        self.dmesg = os.path.join(self.dir, "dmesg")
        stub(self.bin, "sudo", "exit 1\n")
        stub(self.bin, "dmesg", f"cat {self.dmesg}\n")
        stub(self.bin, "journalctl", "exit 1\n")

    def tearDown(self):
        shutil.rmtree(self.dir)

    def again(self, kernel):
        with open(self.dmesg, "w") as f:
            f.write(kernel)
        env = {k: v for k, v in os.environ.items() if k not in ("GITHUB_STEP_SUMMARY", "GITHUB_OUTPUT")}
        env["PATH"] = f"{self.bin}:{env['PATH']}"
        return subprocess.run(["bash", os.path.join(TOOLS, "ci-watchdog.sh"), "kernel-again", self.make],
                              capture_output=True, text=True, cwd=self.dir, env=env)

    HUNG = ("[  1.0] NET: Registered PF_NETLINK/PF_ROUTE protocol family\n"
            "[ 245.1] INFO: task containerd:4242 blocked for more than 120 seconds.\n"
            "[ 245.2] hung_task: blocked tasks\n")

    def test_a_hung_task_logged_after_the_proof_is_said_and_fails_nothing(self):
        done = self.again(self.HUNG)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("kernel, read again: matched, 2 blocked-task", done.stdout)
        self.assertIn("::warning title=kernel, read again: matched", done.stdout)
        with open(os.path.join(self.dir, "proof.log")) as f:
            self.assertIn("INFO: task containerd:4242 blocked", f.read())

    def test_a_clean_kernel_is_said_clean(self):
        done = self.again("[  1.0] NET: Registered PF_NETLINK/PF_ROUTE protocol family\n")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("kernel, read again: clean, 1 lines read by dmesg", done.stdout)
        self.assertNotIn("::warning", done.stdout)

    def test_an_unreadable_kernel_is_said_unreadable(self):
        done = self.again("")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("kernel, read again: unreadable", done.stdout)

    def test_the_evidence_and_its_beacon_read_it_again(self):
        with open(os.path.join(TOOLS, "ci-watchdog.sh")) as f:
            watchdog = f.read()
        evidence = watchdog[watchdog.index("\n  evidence)"):watchdog.index("\n  beacon)")]
        beacon = watchdog[watchdog.index("\n  beacon)"):watchdog.index("\n  kernel-again)")]
        self.assertIn('kernel-again "$file"', evidence)
        self.assertIn("kernel_scan", beacon)


E2E = os.path.join(TOOLS, "..", "e2e", "cluster")


class NodesSteady(unittest.TestCase):
    """nodes-steady.sh with docker, kubectl and date stood in for, each
    answering from a file the test writes."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="c4b2-steady-")
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        self.state = os.path.join(self.root, "state")
        # docker: `ps` lists the node files' names; `inspect` answers a node's
        # file: running restarting restarts exit-code oomkilled.
        stub(self.bin, "docker", f"""
case "$1" in
  ps) ls {self.root}/node | sed 's/^/x/;s/^x//'; echo k3d-c-serverlb ;;
  inspect) eval last=\\${{$#}}; cat {self.root}/node/$last ;;
  logs) echo "the log of $3" ;;
esac
""")
        stub(self.bin, "kubectl", f"cat {self.root}/ready\n")
        stub(self.bin, "date", f"cat {self.root}/now\n")
        os.makedirs(os.path.join(self.root, "node"))

    def tearDown(self):
        shutil.rmtree(self.root)

    def nodes(self, now, ready=True, **nodes):
        """Each node keyword: (running, restarting, restarts)."""
        for name in os.listdir(os.path.join(self.root, "node")):
            os.remove(os.path.join(self.root, "node", name))
        lines = []
        for name, (running, restarting, restarts) in nodes.items():
            node = "k3d-c-" + name.replace("_", "-")
            with open(os.path.join(self.root, "node", node), "w") as f:
                f.write(f"{str(running).lower()} {str(restarting).lower()} {restarts} 0 false\n")
            lines.append(f"{node} {'True' if ready is True or (ready and name not in ready) else 'False'}")
        with open(os.path.join(self.root, "ready"), "w") as f:
            f.write("\n".join(lines) + "\n")
        with open(os.path.join(self.root, "now"), "w") as f:
            f.write(f"{now}\n")

    def ask(self):
        env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", E2E_K3D_STEADY_SECONDS="30")
        return subprocess.run(["sh", os.path.join(E2E, "nodes-steady.sh"), "c", self.state],
                              capture_output=True, text=True, env=env)

    def test_nodes_ready_and_never_restarted_pass_once_steady_for_long_enough(self):
        self.nodes(1000, server_0=(True, False, 0), agent_0=(True, False, 0))
        self.assertEqual(self.ask().returncode, 1)
        self.nodes(1020, server_0=(True, False, 0), agent_0=(True, False, 0))
        early = self.ask()
        self.assertEqual(early.returncode, 1)
        self.assertIn("have held for 20s of 30s", early.stdout)
        self.nodes(1031, server_0=(True, False, 0), agent_0=(True, False, 0))
        done = self.ask()
        self.assertEqual(done.returncode, 0, done.stdout)
        self.assertIn("has not restarted for 31s", done.stdout)

    def test_a_node_restart_looping_never_passes(self):
        # Agent-2's loop of queue run 45395079443: running at every look,
        # its count higher at each.
        for turn in range(12):
            self.nodes(1000 + 18 * turn, server_0=(True, False, 0), agent_2=(True, False, turn))
            done = self.ask()
            self.assertEqual(done.returncode, 1, f"turn {turn}: {done.stdout}")
        self.assertIn("a node container restarted", done.stdout)
        self.assertIn("were k3d-c-agent-2=10 k3d-c-server-0=0, now k3d-c-agent-2=11 k3d-c-server-0=0", done.stdout)

    def test_a_node_container_restarting_or_stopped_fails_and_starts_the_clock_again(self):
        self.nodes(1000, server_0=(True, False, 0), agent_0=(True, False, 1))
        self.ask()
        self.nodes(1040, server_0=(True, False, 0), agent_0=(False, True, 1))
        down = self.ask()
        self.assertEqual(down.returncode, 1)
        self.assertIn("k3d-c-agent-0 (running false, restarting true, restarts 1, last exit 0, OOMKilled false)", down.stdout)
        # Up again with its count unchanged: the clock started again.
        self.nodes(1050, server_0=(True, False, 0), agent_0=(True, False, 1))
        self.assertEqual(self.ask().returncode, 1)
        self.nodes(1081, server_0=(True, False, 0), agent_0=(True, False, 1))
        self.assertEqual(self.ask().returncode, 0)

    def test_a_node_not_ready_fails_though_its_container_is_steady(self):
        self.nodes(1000, ready={"agent_1"}, server_0=(True, False, 0), agent_1=(True, False, 0))
        self.ask()
        self.nodes(1100, ready={"agent_1"}, server_0=(True, False, 0), agent_1=(True, False, 0))
        done = self.ask()
        self.assertEqual(done.returncode, 1)
        self.assertIn("a node is not Ready: k3d-c-agent-1 (Ready False)", done.stdout)
        # Ready later: steady since the first look, so it passes at once.
        self.nodes(1101, server_0=(True, False, 0), agent_1=(True, False, 0))
        self.assertEqual(self.ask().returncode, 0)

    def test_no_node_container_fails(self):
        self.nodes(1000)
        done = self.ask()
        self.assertEqual(done.returncode, 1)
        self.assertIn("no node container", done.stdout)

    def test_the_bring_up_hands_coredns_to_every_node_before_it_restarts_it(self):
        # With the airgap tarball, every node imports k3s's system images
        # itself, and a restarted CoreDNS placed on a node whose import had
        # not ended pulled its image from Docker Hub (4 of 52 three-agent
        # jobs): handed over first, as the chart's images are, it is pulled
        # by none.
        with open(os.path.join(TOOLS, "..", "Makefile")) as f:
            make = f.read()
        recipe = make[make.index("\ne2e-cluster-k3d:"):]
        recipe = recipe[:recipe.index("the cluster is ready, ")]
        handed = recipe.index("e2e/cluster/image-load.sh $(K3D) $(E2E_K3D_CLUSTER)")
        self.assertLess(recipe.index('ready "kube-system\'s deployments to exist'), handed)
        self.assertLess(handed, recipe.index("rollout restart deploy/coredns"))
        # Only with the tarball: without it, k3s pulls its images as before.
        self.assertGreater(recipe.rindex("$(if $(E2E_K3S_AIRGAP),", 0, handed),
                           recipe.index("every API group to be discoverable"))

    def test_the_bring_up_asks_it_as_the_cluster_is_made_and_in_its_last_wait(self):
        with open(os.path.join(TOOLS, "..", "Makefile")) as f:
            make = f.read()
        recipe = make[make.index("\ne2e-cluster-k3d:"):]
        recipe = recipe[:recipe.index("the cluster is ready, ")]
        first = recipe.index("e2e/cluster/nodes-steady.sh")
        self.assertLess(first, recipe.index('ready "the API server'))
        self.assertIn('ready "every node Ready, its container running and not restarting', recipe)


class TestDatabaseDown(unittest.TestCase):
    """test-store and the fast gate's store stage take their test database
    down after the run, passed or failed: left up, it holds its port, and
    another checkout's run is refused its own."""

    def test_each_store_run_takes_its_test_database_down_passed_or_failed(self):
        with open(os.path.join(TOOLS, "..", "Makefile")) as f:
            make = f.read()
        for target, ran in (("test-store", "run --rm -T tests store-suites"),
                            ("store-suites", "--target store")):
            recipe = make[make.index(f"\n{target}:"):]
            recipe = recipe[:recipe.index("\n\n")]
            after = recipe[recipe.index(ran):]
            self.assertIn("$(COMPOSE_TEST) down", after, f"{target} leaves its test database up")
            between = after[:after.index("$(COMPOSE_TEST) down")]
            self.assertNotRegex(between, r"\bexit\b", f"{target} ends a failed run before its test database is down")
            self.assertNotIn(" -v", after[after.index("$(COMPOSE_TEST) down"):].split("\n")[0])


class StoreShares(unittest.TestCase):
    """tools/store-suites.sh and tools/run-tests.sh with cargo-nextest stood
    in for: a CI leg asks for its share of every suite, and a run of no leg
    for whole suites."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="store-shares-")
        self.suites = subprocess.run(["bash", os.path.join(TOOLS, "store-suites.sh"), "list"], check=True,
                                     capture_output=True, text=True).stdout.split()
        with open(os.path.join(self.root, "manifest.tsv"), "w") as f:
            f.writelines(f"{suite}\ttest\tpostgres\t/w\t/w/target/{suite}\n" for suite in self.suites)
        os.symlink(os.path.join(TOOLS, "run-tests.sh"), os.path.join(self.root, "run-tests"))
        # Each run writes its JUnit where nextest keeps it.
        stub(self.root, "cargo-nextest", f'''
echo "$@" >>"{self.root}/asked"
mkdir -p "{self.root}/target/nextest/ci"
sleep 0.01
echo "<testsuites/>" >"{self.root}/target/nextest/ci/junit.xml"
''')
        os.mkdir(os.path.join(self.root, "junit"))

    def tearDown(self):
        shutil.rmtree(self.root)

    def asked(self, *args):
        env = dict(os.environ, PATH=f"{self.root}:{os.environ['PATH']}", MERIDIAN_TESTS_DIR=self.root,
                   MERIDIAN_JUNIT_DIR=os.path.join(self.root, "junit"), NEXTEST_PROFILE="ci")
        done = subprocess.run(["bash", os.path.join(TOOLS, "store-suites.sh"), *args], capture_output=True,
                              text=True, env=env)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        with open(os.path.join(self.root, "asked")) as f:
            lines = f.read().splitlines()
        os.remove(os.path.join(self.root, "asked"))
        return lines

    def test_a_leg_asks_for_its_share_of_every_suite(self):
        lines = self.asked("--leg", "2/3")
        self.assertEqual(len(lines), len(self.suites))
        for suite, line in zip(self.suites, lines):
            self.assertIn(f"binary_id({suite}::postgres) --partition slice:2/3", line)
        # The filters stay filters, after nextest's own options.
        self.assertRegex(lines[self.suites.index("meridian-member")], r"slice:2/3 -- grants:: ")

    def test_a_run_of_no_leg_asks_for_whole_suites(self):
        self.assertEqual(len(self.asked()), len(self.suites))
        named = self.asked("meridian-bor", "meridian-lake")
        self.assertEqual(len(named), 2)
        self.assertNotIn("--partition", "".join(self.asked() + named))

    def test_the_legs_of_one_checkout_keep_a_junit_each(self):
        self.asked("--leg", "1/3", "meridian-bor")
        self.asked("--leg", "2/3", "meridian-bor")
        self.assertEqual(sorted(os.listdir(os.path.join(self.root, "junit"))),
                         ["meridian-bor.test.postgres.1.xml", "meridian-bor.test.postgres.2.xml"])


class ImageLoad(unittest.TestCase):
    """image-load.sh with k3d and docker stood in for: the import exits 0
    and agent-1's containerd never holds the image."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="c4b2-load-")
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        stub(self.bin, "k3d", "echo imported\n")
        stub(self.bin, "sleep", "")
        stub(self.bin, "docker", """
case "$1" in
  ps) printf 'k3d-c-server-0\nk3d-c-agent-1\nk3d-c-serverlb\n' ;;
  image) exit 0 ;;
  exec) echo "IMAGE TAG ID SIZE"; [ "$2" = k3d-c-agent-1 ] || echo "docker.io/library/app 1 x 1MB" ;;
  inspect) echo "running true, restarting false, restarts 3, last exit 137, OOMKilled true, started a, finished b" ;;
  logs) for n in $(seq 1 "${NODE_LOG_LINES:-250}"); do echo "line $n of $3"; done ;;
esac
""")

    def tearDown(self):
        shutil.rmtree(self.root)

    def test_an_image_that_never_reached_a_node_says_what_docker_says_of_that_node(self):
        env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}")
        done = subprocess.run(["sh", os.path.join(E2E, "image-load.sh"), "k3d", "c", "app:1"],
                              capture_output=True, text=True, env=env)
        self.assertEqual(done.returncode, 1, done.stdout)
        self.assertIn("image-load: app:1 never arrived in k3d-c-agent-1", done.stderr)
        self.assertIn("node-state: k3d-c-agent-1: running true, restarting false, restarts 3, last exit 137, "
                      "OOMKilled true", done.stderr)
        self.assertIn("node-state: k3d-c-agent-1, its log's last 200 lines:", done.stderr)
        said = [line for line in done.stderr.splitlines() if line.startswith("    line ")]
        # Its first lines too, those the last 200 do not hold already.
        self.assertIn("node-state: k3d-c-agent-1, its log's first 50 lines:", done.stderr)
        self.assertEqual([line.strip() for line in said],
                         [f"line {n} of k3d-c-agent-1" for n in range(1, 251)])
        self.assertNotIn("node-state: k3d-c-server-0", done.stderr)

    def test_every_image_the_chart_takes_from_docker_hub_is_handed_to_the_cluster(self):
        # A node that pulls one itself is refused by Docker Hub's rate limit
        # as often as the runner's address has been; handed over, the pull
        # is the host's, once, tried again, and said where it fails.
        root = os.path.dirname(TOOLS)
        with open(os.path.join(root, "deploy", "chart", "values.yaml")) as f:
            named = set(re.findall(r"^ +image: ([^\s/]+:[^\s/]+)$", f.read(), re.M))
        self.assertTrue({"nats", "registry", "postgres"} <= {image.split(":")[0] for image in named}, named)
        with open(os.path.join(root, "Makefile")) as f:
            makefile = f.read()
        handed = re.search(r"^E2E_CHART_IMAGES := (.*)$", makefile, re.M)
        self.assertIsNotNone(handed, "the Makefile names no E2E_CHART_IMAGES")
        self.assertEqual(set(handed.group(1).split()), named)
        loads = [line for line in makefile.splitlines() if "$(E2E_IMAGE_LOAD) " in line]
        self.assertEqual(len(loads), 3, loads)
        for line in loads:
            self.assertIn("$(E2E_CHART_IMAGES)", line)

    def test_every_image_the_harness_takes_from_docker_hub_is_handed_to_the_cluster(self):
        # PR CI 49206071613's k3s v1.33.13 run: the R step's upload copied
        # busybox:1.36 from Docker Hub inside a pod, every try of the Job was
        # refused, 429, and the upload never happened. What a pod of
        # e2e/cluster/run.py runs from Docker Hub is handed over with the
        # chart's images, and what its crane copies comes from a registry
        # with no such limit.
        root = os.path.dirname(TOOLS)
        with open(os.path.join(E2E, "run.py")) as f:
            run = f.read()
        hub = {image for image in re.findall(r"^ +image: ([^\s{]+)$", run, re.M)
               if "." not in image.split("/")[0] and not image.startswith("localhost")}
        self.assertIn("curlimages/curl:8.10.1", hub)
        with open(os.path.join(root, "Makefile")) as f:
            makefile = f.read()
        handed = re.search(r"^E2E_HARNESS_IMAGES := (.*)$", makefile, re.M)
        self.assertIsNotNone(handed, "the Makefile names no E2E_HARNESS_IMAGES")
        self.assertEqual(set(handed.group(1).split()), hub)
        recipe = makefile[makefile.index("\ne2e-cluster:"):]
        load = next(line for line in recipe.splitlines() if "$(E2E_IMAGE_LOAD) " in line)
        self.assertIn("$(E2E_HARNESS_IMAGES)", load)
        source = re.search(r'^PUSHED_FROM = "([^"]+)"$', run, re.M)
        self.assertIsNotNone(source, "run.py names no PUSHED_FROM")
        host = source.group(1).split("/")[0]
        self.assertIn(".", host, "the image the registry checks push is Docker Hub's")
        self.assertNotIn(host, ("docker.io", "index.docker.io", "registry-1.docker.io"))
        copied = re.findall(r'copy"?, "?--insecure"?, ([^ ]+),', run)
        self.assertEqual(sorted(copied), ['"{PUSHED_FROM}"', "PUSHED_FROM"], copied)

    def test_the_watchdog_s_evidence_says_every_node_container(self):
        with open(os.path.join(TOOLS, "ci-watchdog.sh")) as f:
            watchdog = f.read()
        evidence = watchdog[watchdog.index("\n  evidence)"):watchdog.index("\n  beacon)")]
        self.assertIn("nodes_said", evidence)
        self.assertIn("e2e/cluster/node-state.sh\" 200 $bad", watchdog)

    def test_a_failed_cluster_run_says_every_node_container_before_the_cluster_is_removed(self):
        # PR CI 49179482006's host paths run: the one node's k3s restarted
        # mid-run, the make removed the cluster as it failed, and nothing
        # kept said the container's exit code or k3s's last lines.
        with open(os.path.join(os.path.dirname(TOOLS), "Makefile")) as f:
            makefile = f.read()
        recipe = makefile[makefile.index("\ne2e-cluster-k3d:\n"):]
        failed = recipe[recipe.index("if [ $$held -ne 0 ]; then"):recipe.index("exit $$held")]
        said = failed.find("e2e/cluster/node-state.sh 200 ")
        self.assertGreater(said, -1, "a failed run says no node container's state")
        line = failed[said:failed.index("\n", said)]
        # Every node the cluster has, one that exited among them, into a log
        # CI keeps (.e2e-*.log), before anything asks the API server.
        self.assertIn("docker ps -a --filter label=k3d.cluster=$(E2E_K3D_CLUSTER)", line)
        self.assertIn(".e2e-k3d-nodes.log", line)
        self.assertLess(said, failed.index("kubectl get pods -A"))
        self.assertLess(said, failed.index("$(K3D) cluster delete $(E2E_K3D_CLUSTER)"))
        # And one a run before left is gone before the cluster is made.
        self.assertIn(".e2e-k3d-pulls.log .e2e-k3d-nodes.log;", recipe[:recipe.index("if [ $$held -ne 0 ]; then")])

    def test_what_a_failed_run_says_of_its_nodes_is_their_state_and_k3s_s_last_lines(self):
        env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}")
        done = subprocess.run(["sh", os.path.join(E2E, "node-state.sh"), "200", "k3d-c-server-0", "k3d-c-agent-1"],
                              capture_output=True, text=True, env=env)
        self.assertEqual(done.returncode, 0, done.stderr)
        for node in ("k3d-c-server-0", "k3d-c-agent-1"):
            self.assertIn(f"node-state: {node}: running true, restarting false, restarts 3, last exit 137", done.stdout)
            self.assertIn(f"    line 250 of {node}", done.stdout)

    def test_a_node_that_restarted_many_times_keeps_its_first_lines(self):
        # PR CI 49206071613's reconfigure run: agent-0 was on its eighth
        # start, the last 200 lines began at the seventh, and why k3s exited
        # the first time was nowhere.
        env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", NODE_LOG_LINES="1000")
        done = subprocess.run(["sh", os.path.join(E2E, "node-state.sh"), "200", "k3d-c-agent-1"],
                              capture_output=True, text=True, env=env)
        self.assertEqual(done.returncode, 0, done.stderr)
        said = done.stdout.splitlines()
        first = said.index("node-state: k3d-c-agent-1, its log's first 200 lines:")
        last = said.index("node-state: k3d-c-agent-1, its log's last 200 lines:")
        self.assertEqual([line.strip() for line in said[first + 1:last]],
                         [f"line {n} of k3d-c-agent-1" for n in range(1, 201)])
        self.assertEqual([line.strip() for line in said[last + 1:]],
                         [f"line {n} of k3d-c-agent-1" for n in range(801, 1001)])

    def test_a_node_with_a_short_log_says_it_once(self):
        env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", NODE_LOG_LINES="120")
        done = subprocess.run(["sh", os.path.join(E2E, "node-state.sh"), "200", "k3d-c-agent-1"],
                              capture_output=True, text=True, env=env)
        self.assertNotIn("its log's first", done.stdout)
        self.assertEqual(len([line for line in done.stdout.splitlines() if line.startswith("    line ")]), 120)
        none = subprocess.run(["sh", os.path.join(E2E, "node-state.sh"), "0", "k3d-c-agent-1"],
                              capture_output=True, text=True, env=env)
        self.assertEqual(len(none.stdout.splitlines()), 1, none.stdout)


RELEASE = r"^v[0-9]+\.[0-9]+\.[0-9]+$"


def change_target(env):
    """The branch the change under test goes into: in CI, a pull request's
    base (GITHUB_BASE_REF) or a merge group's (its event's
    merge_group.base_ref); here, the pre-push gate's PRE_PUSH_BASE without
    its remote. Main wherever none of these says: a run by hand, a push, a
    gate with no base, an event that can't be read."""
    if env.get("GITHUB_ACTIONS") == "true":
        event = env.get("GITHUB_EVENT_NAME", "")
        if event == "pull_request":
            return env.get("GITHUB_BASE_REF", "").strip() or "main"
        if event == "merge_group":
            try:
                with open(env.get("GITHUB_EVENT_PATH", "")) as f:
                    base = json.load(f)["merge_group"]["base_ref"]
            except (OSError, ValueError, KeyError, TypeError):
                return "main"
            return re.sub(r"^refs/heads/", "", str(base).strip()) or "main"
        return "main"
    base = env.get("PRE_PUSH_BASE", "").strip()
    return re.sub(r"^(refs/remotes/)?origin/", "", base) or "main"


class SdkRef(unittest.TestCase):
    """ci-sdk.sh: which meridian-python ref interop reads."""

    def holds_the_pin(self, done, ref, target):
        """A release pin is read with no warning, whatever the target; a
        branch pin only where the change goes into another branch than
        main, and said there as a warning naming tools/ci-sdk.txt."""
        self.assertEqual(done.returncode, 0, done.stdout)
        if re.match(RELEASE, (ref or "").removeprefix("ref=")):
            self.assertNotIn("::warning", done.stdout)
            self.assertIn("the release tools/ci-sdk.txt names", done.stdout)
            return
        self.assertNotEqual(
            target, "main",
            f"tools/ci-sdk.txt pins {ref!r}, no release, on a change going into main",
        )
        self.assertIn("::warning", done.stdout)
        self.assertIn("tools/ci-sdk.txt", done.stdout)

    def choose(self, *args, pin=None):
        root = tempfile.mkdtemp(prefix="c4b2-sdk-")
        self.addCleanup(shutil.rmtree, root)
        shutil.copy(os.path.join(TOOLS, "ci-sdk.sh"), root)
        if pin is None:
            shutil.copy(os.path.join(TOOLS, "ci-sdk.txt"), root)
        else:
            with open(os.path.join(root, "ci-sdk.txt"), "w") as f:
                f.write("# a comment naming main\n\n" + pin + "\n")
        out = os.path.join(root, "out")
        env = dict(os.environ, GITHUB_OUTPUT=out)
        done = subprocess.run(["sh", os.path.join(root, "ci-sdk.sh"), *args], capture_output=True, text=True, env=env)
        ref = None
        if os.path.exists(out):
            with open(out) as f:
                ref = f.read().strip()
        return done, ref

    def test_the_pin_is_read_by_default_and_a_release_where_the_change_goes_into_main(self):
        done, ref = self.choose()
        self.holds_the_pin(done, ref, change_target(os.environ))

    def test_a_branch_pinned_on_a_change_into_main_fails(self):
        for target in ("main", change_target({}), change_target({"PRE_PUSH_BASE": "origin/main"})):
            done, ref = self.choose(pin="contract-31")
            with self.assertRaises(AssertionError, msg=target):
                self.holds_the_pin(done, ref, target)

    def test_a_branch_pinned_on_a_change_into_a_stage_branch_passes_with_a_warning(self):
        done, ref = self.choose(pin="contract-31")
        self.holds_the_pin(done, ref, change_target({"PRE_PUSH_BASE": "origin/contract-31"}))

    def test_a_release_pinned_passes_whatever_the_target(self):
        for target in ("main", "contract-31"):
            done, ref = self.choose(pin="v1.2.3")
            self.holds_the_pin(done, ref, target)

    def test_the_target_is_read_from_the_gate_or_ci_and_is_main_where_none_says(self):
        root = tempfile.mkdtemp(prefix="c4b2-target-")
        self.addCleanup(shutil.rmtree, root)

        def event(base_ref):
            path = os.path.join(root, base_ref.replace("/", "-") + ".json")
            with open(path, "w") as f:
                json.dump({"merge_group": {"base_ref": base_ref}}, f)
            return path

        ci = {"GITHUB_ACTIONS": "true", "PRE_PUSH_BASE": "origin/contract-31"}
        cases = [
            ({}, "main"),
            ({"PRE_PUSH_BASE": "origin/main"}, "main"),
            ({"PRE_PUSH_BASE": "origin/contract-31"}, "contract-31"),
            ({**ci, "GITHUB_EVENT_NAME": "pull_request", "GITHUB_BASE_REF": "main"}, "main"),
            ({**ci, "GITHUB_EVENT_NAME": "pull_request", "GITHUB_BASE_REF": "contract-31"}, "contract-31"),
            ({**ci, "GITHUB_EVENT_NAME": "pull_request", "GITHUB_BASE_REF": ""}, "main"),
            ({**ci, "GITHUB_EVENT_NAME": "merge_group", "GITHUB_EVENT_PATH": event("refs/heads/main")}, "main"),
            ({**ci, "GITHUB_EVENT_NAME": "merge_group", "GITHUB_EVENT_PATH": event("refs/heads/contract-31")},
             "contract-31"),
            ({**ci, "GITHUB_EVENT_NAME": "merge_group", "GITHUB_EVENT_PATH": os.path.join(root, "none")}, "main"),
            ({**ci, "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REF": "refs/heads/contract-31"}, "main"),
        ]
        for env, target in cases:
            self.assertEqual(change_target(env), target, env)

    def test_an_empty_input_reads_the_pin(self):
        done, ref = self.choose("", pin="v1.2.3")
        self.assertEqual((done.returncode, ref), (0, "ref=v1.2.3"), done.stdout)

    def test_a_run_s_input_is_read_and_said_where_it_is_no_release(self):
        done, ref = self.choose("main", pin="v1.2.3")
        self.assertEqual((done.returncode, ref), (0, "ref=main"), done.stdout)
        self.assertIn("::warning title=interop reads no release::", done.stdout)
        self.assertIn("sdk_ref input", done.stdout)

    def test_a_branch_pinned_is_said_on_every_run(self):
        done, ref = self.choose(pin="contract-31")
        self.assertEqual((done.returncode, ref), (0, "ref=contract-31"), done.stdout)
        self.assertIn("::warning", done.stdout)
        self.assertIn("tools/ci-sdk.txt", done.stdout)

    def test_a_ref_with_other_characters_fails(self):
        done, ref = self.choose("main;id")
        self.assertEqual((done.returncode, ref), (1, None), done.stdout)
        self.assertIn("::error::", done.stdout)

    def test_a_pin_file_naming_nothing_fails(self):
        done, ref = self.choose(pin="")
        self.assertEqual((done.returncode, ref), (1, None), done.stdout)

    def test_ci_reads_no_sdk_branch_by_the_pull_request_s_name(self):
        for workflow in ("ci.yaml", "failover-repeat.yaml"):
            with open(os.path.join(TOOLS, "..", ".github", "workflows", workflow)) as f:
                text = f.read()
            self.assertIn("tools/ci-sdk.sh", text, workflow)
            self.assertNotIn("git ls-remote --exit-code --heads \"$SDK\"", text, workflow)


class UpgradeChart(unittest.TestCase):
    """ci-upgrade-chart.sh in a repository of its own of two commits, one on
    a side branch, with helm stood in for: it answers the version asked, or
    0.1.9, and the commit $BUILT_FROM; nothing where that is empty."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="v32-chart-")
        self.addCleanup(shutil.rmtree, self.root)
        self.tools = os.path.join(self.root, "tools")
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.tools)
        os.makedirs(self.bin)
        shutil.copy(os.path.join(TOOLS, "ci-upgrade-chart.sh"), self.tools)
        stub(self.bin, "timeout", 'shift; exec "$@"\n')
        stub(self.bin, "helm", '[ -n "$BUILT_FROM" ] || exit 1\n'
                               'echo "appVersion: $BUILT_FROM"; echo "version: ${5:-0.1.9}"\n')
        self.git("init", "-q", "-b", "stage")
        self.held = self.commit("held")
        self.git("checkout", "-q", "-b", "main")
        self.lacked = self.commit("lacked")
        self.git("checkout", "-q", "stage")

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", self.root, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", *args],
            check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, message):
        self.git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", message)
        return self.git("rev-parse", "--short", "HEAD")

    def read(self, into, pin=None, built_from="abc1234"):
        path = os.path.join(self.tools, "ci-upgrade-chart.txt")
        if pin is not None:
            with open(path, "w") as f:
                f.write("# a comment naming 0.1.1\n\n" + pin + "\n")
        env = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], BUILT_FROM=built_from)
        done = subprocess.run([os.path.join(self.tools, "ci-upgrade-chart.sh"), into, "oci://charts/meridian-runtime"],
                              capture_output=True, text=True, env=env)
        return done.returncode, done.stdout.strip(), done.stderr

    def test_with_no_pin_the_chart_published_last_is_read_whatever_the_target(self):
        for into in ("main", "stage"):
            self.assertEqual(self.read(into), (0, "0.1.9", ""))

    def test_with_no_pin_a_chart_not_read_is_empty_and_fails_nothing(self):
        self.assertEqual(self.read("main", built_from=""), (0, "", ""))

    def test_a_pin_whose_commit_the_branch_holds_is_read_and_said(self):
        code, version, said = self.read("stage", pin="0.1.3", built_from=self.held)
        self.assertEqual((code, version), (0, "0.1.3"), said)
        self.assertIn("::notice", said)

    def test_a_pin_whose_commit_the_branch_lacks_fails(self):
        for commit in (self.lacked, "abc1234"):
            code, version, said = self.read("stage", pin="0.1.3", built_from=commit)
            self.assertEqual((code, version), (1, ""), said)
            self.assertIn(commit, said)

    def test_a_pin_on_a_change_going_into_main_fails(self):
        code, version, said = self.read("main", pin="0.1.3", built_from=self.held)
        self.assertEqual((code, version), (1, ""), said)
        self.assertIn("delete tools/ci-upgrade-chart.txt", said)

    def test_a_pin_naming_no_version_fails(self):
        for pin in ("", "latest", "0.1.3;id"):
            code, version, said = self.read("stage", pin=pin, built_from=self.held)
            self.assertEqual((code, version), (1, ""), said)

    def test_a_pinned_chart_not_read_is_a_warning_and_still_the_pin(self):
        code, version, said = self.read("stage", pin="0.1.3", built_from="")
        self.assertEqual((code, version), (0, "0.1.3"), said)
        self.assertIn("::warning", said)

    def test_this_checkout_pins_none_on_a_change_going_into_main(self):
        pinned = os.path.exists(os.path.join(TOOLS, "ci-upgrade-chart.txt"))
        self.assertFalse(pinned and change_target(os.environ) == "main",
                         "tools/ci-upgrade-chart.txt is a stage branch's: delete it on a change going into main")

    def test_ci_reads_the_upgrade_runs_chart_with_the_script(self):
        with open(os.path.join(TOOLS, "..", ".github", "workflows", "ci.yaml")) as f:
            text = f.read()
        self.assertIn('chart=$(timeout 45 tools/ci-upgrade-chart.sh "$INTO" "$published")', text)
        self.assertIn("(github.event_name == 'merge_group' && 'main')", text)


class NightRun(unittest.TestCase):
    """v31a item 6a, the first NIGHT job: failover-repeat runs, by hand,
    the NIGHT classes no profile runs by default, and each run that fails
    ends, as ci's cluster jobs do, with the verdict's line naming the
    failed check. The first schedule runs the ha profile's whole sequence
    once on one install, which ci's two-part ha failover no longer does.
    The second runs broker-crash-loop in tolerant (roadmap v32 item 14),
    once the broker's supervisor keeps its restarts off the kubelet's
    backoff; broker-disk-full stays by hand."""

    def workflow(self):
        with open(os.path.join(TOOLS, "..", ".github", "workflows", "failover-repeat.yaml")) as f:
            return f.read()

    def test_it_runs_the_night_classes_by_hand_and_the_ha_sequence_every_night(self):
        text = self.workflow()
        triggers = text.split("\non:\n", 1)[1].split("\npermissions:\n", 1)[0]
        self.assertRegex(triggers, r"(?m)^  schedule:\n    - cron: ")
        self.assertRegex(triggers, r'(?m)^    - cron: "17 7 \* \* \*"\n    - cron: "47 8 \* \* \*"$')
        self.assertIn("github.event.schedule == '47 8 * * *' && 'tolerant' || "
                      "github.event_name == 'schedule' && 'ha' || inputs.profiles", text)
        self.assertIn("github.event_name == 'schedule' && '1' || inputs.repeat", text)
        self.assertIn("github.event.schedule == '47 8 * * *' && 'broker-crash-loop' || "
                      "github.event_name == 'schedule' && '' || inputs.failure", text,
                      "the first schedule names no failure class: the ha default holds no NIGHT class; "
                      "the second names broker-crash-loop alone")
        self.assertNotIn("broker-disk-full", triggers)
        self.assertRegex(triggers, r"(?m)^  workflow_dispatch:$")
        self.assertIn("\n      failure:\n", triggers)
        self.assertIn("broker-crash-loop", text.split("\non:\n", 1)[0])
        self.assertIn("FAILURE: ${{ needs.failover-images.outputs.failure }}", text)

    def test_a_failed_run_ends_with_the_failed_assertion(self):
        text = self.workflow()
        run_job = text.split("\n  failover-repeat:\n", 1)[1].split("\n  failover-verdict:\n", 1)[0]
        steps = [line.strip()[len("- name: "):] for line in run_job.splitlines()
                 if line.startswith("      - name: ")]
        self.assertEqual(steps[-1], "The failed assertion", steps)
        self.assertIn('tools/ci-watchdog.sh verdict "$RUNNER_TEMP/make.log"', run_job)
        self.assertIn('| tee "$RUNNER_TEMP/make.log"', run_job)
        self.assertIn("id: make", run_job)

    def test_the_broker_s_disk_full_runs_on_a_bounded_filesystem_made_before_the_cluster(self):
        """Fault 1 (ruled 2026-11-27): in ha, when broker-disk-full is asked
        for, a loop-mounted ext4 of 1 GiB, made before e2e-cluster-k3d, which
        mounts it on every node; never otherwise."""
        run_job = self.workflow().split("\n  failover-repeat:\n", 1)[1].split("\n  failover-verdict:\n", 1)[0]
        steps = run_job.split("\n      - ")
        disk = next(step for step in steps if step.startswith("name: The broker's bounded disk"))
        self.assertLess(run_job.index("name: The broker's bounded disk"), run_job.index("name: make e2e-cluster-k3d"))
        self.assertIn("matrix.profile == 'ha'", disk)
        self.assertIn("',broker-disk-full,'", disk)
        for said in ("fallocate -l 1G", "mkfs.ext4 -q -F -m 0", "mount -o loop", 'E2E_K3D_BROKER_DISK=$disk'):
            self.assertIn(said, disk)
        with open(os.path.join(TOOLS, "..", "Makefile")) as f:
            makefile = f.read()
        self.assertIn('--volume $(E2E_K3D_BROKER_DISK):$(E2E_K3D_BROKER_DISK)@server:*;agent:*', makefile)
        self.assertIn("E2E_BROKER_DISK=$(E2E_K3D_BROKER_DISK)", makefile)
        self.assertRegex(makefile, r"(?m)^E2E_K3D_BROKER_DISK \?=$")


class CandidateProof(unittest.TestCase):
    """release-candidate.sh's tag --proof and read, with docker stood in
    for: it records the arguments it was given, and answers a read with a
    list carrying one annotation, or not at all."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="cofr-candidate-")
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        self.calls = os.path.join(self.root, "calls")
        stub(self.bin, "docker", f"""printf '%s\\n' "$*" >> {self.calls}
case "$*" in
  *tested-missing*) exit 1 ;;
  *"--raw"*) echo '{{"mediaType": "application/vnd.oci.image.index.v1+json", "annotations": {{"k": "v"}}}}' ;;
  *"--format"*) echo '{{"linux/amd64": {{"config": {{"Labels": {{"org.opencontainers.image.version": "0.1.9+abc1234"}}}}}}}}' ;;
esac
""")
        self.addCleanup(shutil.rmtree, self.root)

    def run_it(self, *args):
        env = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"])
        done = subprocess.run(["bash", os.path.join(TOOLS, "release-candidate.sh"), *args], capture_output=True,
                              text=True, env=env)
        calls = open(self.calls).read().splitlines() if os.path.exists(self.calls) else []
        return done, calls

    def test_the_proof_goes_on_the_list_as_its_annotations(self):
        proof = os.path.join(self.root, "proof")
        with open(proof, "w") as f:
            f.write("dev.open-meridian.ci.proof.tree=t1\ndev.open-meridian.ci.proof.run=42\n")
        done, calls = self.run_it("tag", "--proof", proof, "t1", "ghcr.io/o/r", "sha256:a", "sha256:b")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(calls, ["buildx imagetools create --annotation index:dev.open-meridian.ci.proof.tree=t1 "
                                 "--annotation index:dev.open-meridian.ci.proof.run=42 -t ghcr.io/o/r:tested-t1 "
                                 "ghcr.io/o/r@sha256:a ghcr.io/o/r@sha256:b"])

    def test_an_empty_proof_or_none_tags_with_no_annotation(self):
        empty = os.path.join(self.root, "empty")
        open(empty, "w").close()
        for args in (["tag", "--proof", empty], ["tag"]):
            os.path.exists(self.calls) and os.remove(self.calls)
            done, calls = self.run_it(*args, "t1", "ghcr.io/o/r", "sha256:a", "sha256:b")
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertEqual(calls, ["buildx imagetools create -t ghcr.io/o/r:tested-t1 ghcr.io/o/r@sha256:a "
                                     "ghcr.io/o/r@sha256:b"], args)

    def test_read_says_the_annotations_and_the_version(self):
        done, _ = self.run_it("read", "t1", "ghcr.io/o/r")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(json.loads(done.stdout), {"annotations": {"k": "v"}, "version": "0.1.9+abc1234"})

    def test_read_fails_where_there_is_no_list(self):
        done, _ = self.run_it("read", "missing", "ghcr.io/o/r")
        self.assertEqual((done.returncode, done.stdout), (1, ""))
        self.assertIn("could not be read", done.stderr)


class CandidateVersion(unittest.TestCase):
    """release-candidate.sh version in a repository of its own, git told
    to abbreviate commits to 12 characters."""

    def test_the_version_names_the_commit_by_seven_characters(self):
        root = tempfile.mkdtemp(prefix="cofr-version-")
        self.addCleanup(shutil.rmtree, root)
        env = {**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, "GIT_AUTHOR_NAME": "t",
               "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t",
               "GITHUB_RUN_NUMBER": "900"}
        os.makedirs(os.path.join(root, "deploy", "chart"))
        with open(os.path.join(root, "deploy", "chart", "Chart.yaml"), "w") as f:
            f.write("version: 0.1.0\n")
        for args in (["init", "-q"], ["config", "core.abbrev", "12"], ["add", "."],
                     ["-c", "commit.gpgsign=false", "commit", "-q", "-m", "c"]):
            subprocess.run(["git", "-C", root, *args], check=True, env=env)
        commit = subprocess.run(["git", "-C", root, "rev-parse", "HEAD"], capture_output=True, text=True,
                                check=True, env=env).stdout.strip()
        done = subprocess.run(["bash", os.path.join(TOOLS, "release-candidate.sh"), "version"], capture_output=True,
                              text=True, cwd=root, env=env)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn(f"version=0.1.900+{commit[:7]}\n", done.stdout)


class CandidateWithdraw(unittest.TestCase):
    """release-candidate.sh withdraw, with docker stood in for: a list
    that carries a proof until it is tagged again (or, told so, keeps it),
    or none at all."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="cofr-withdraw-")
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        self.calls = os.path.join(self.root, "calls")
        self.tagged = os.path.join(self.root, "tagged")
        self.addCleanup(shutil.rmtree, self.root)

    def run_it(self, keeps=False, answer=""):
        stub(self.bin, "docker", f"""printf '%s\\n' "$*" >> {self.calls}
case "$*" in
  *"imagetools create"*) {'' if keeps else f'touch {self.tagged}'} ;;
  *"--raw"*)
    {answer}
    if [ -e {self.tagged} ]; then
      echo '{{"manifests": [{{"digest": "sha256:a"}}, {{"digest": "sha256:b"}}]}}'
    else
      echo '{{"manifests": [{{"digest": "sha256:a"}}, {{"digest": "sha256:b"}}], "annotations": {{"dev.open-meridian.ci.proof.run": "42", "k": "v"}}}}'
    fi ;;
esac
""")
        env = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], WITHDRAW_PAUSE="0")
        done = subprocess.run(["bash", os.path.join(TOOLS, "release-candidate.sh"), "withdraw", "t1", "ghcr.io/o/r"],
                              capture_output=True, text=True, env=env)
        calls = open(self.calls).read().splitlines() if os.path.exists(self.calls) else []
        return done, calls

    def test_the_proof_is_taken_off_and_read_back(self):
        done, calls = self.run_it()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(calls, ["buildx imagetools inspect --raw ghcr.io/o/r:tested-t1",
                                 "buildx imagetools create -t ghcr.io/o/r:tested-t1 ghcr.io/o/r@sha256:a "
                                 "ghcr.io/o/r@sha256:b",
                                 "buildx imagetools inspect --raw ghcr.io/o/r:tested-t1"])

    def test_a_proof_still_there_after_the_tries_fails_naming_the_tree(self):
        done, calls = self.run_it(keeps=True)
        self.assertEqual(done.returncode, 1)
        self.assertIn("still carries the proof of tree t1: re-queue only on a new head commit", done.stderr)
        self.assertEqual(sum("imagetools create" in c for c in calls), 3)
        self.assertEqual(sum("--raw" in c for c in calls), 4)

    def test_no_list_passes(self):
        done, calls = self.run_it(answer="echo 'ERROR: ghcr.io/o/r:tested-t1: not found' >&2; exit 1")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(calls, ["buildx imagetools inspect --raw ghcr.io/o/r:tested-t1"])

    def test_a_registry_that_does_not_answer_fails(self):
        done, calls = self.run_it(answer="echo 'ERROR: connection reset' >&2; exit 1")
        self.assertEqual(done.returncode, 1)
        self.assertEqual(len(calls), 4)

    def test_a_list_with_no_proof_passes_untouched(self):
        open(self.tagged, "w").close()
        done, calls = self.run_it()
        self.assertEqual((done.returncode, len(calls)), (0, 1), done.stderr)


class CandidatePromote(unittest.TestCase):
    """publish.yaml's "Promote the tested images" step, its own lines run
    as publish runs them, with docker and sleep stood in for. The registry
    holds two candidates of tree t1 in each repository: the one run 856
    tagged and the one run 858 tagged over it. Which one a repository's
    tested-t1 names is the scenario's; a sleep is time passing, after which
    the run that was tagging has finished."""

    RUNTIME = "ghcr.io/o/meridian-runtime"
    ANALYTICS = "ghcr.io/o/meridian-analytics"
    COMMIT = "abc1234"

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="cofr-promote-")
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        self.calls = os.path.join(self.root, "calls")
        self.later = os.path.join(self.root, "later")
        self.output = os.path.join(self.root, "output")
        self.addCleanup(shutil.rmtree, self.root)
        with open(os.path.join(TOOLS, "..", ".github", "workflows", "publish.yaml")) as f:
            workflow = f.read()
        step = re.search(r"^      - name: Promote the tested images\n(?:.*\n)*?        run: \|\n((?:          .*\n|\n)+)",
                         workflow, re.M)
        self.assertIsNotNone(step, "publish.yaml has no 'Promote the tested images' step")
        self.script = "\n".join(line[10:] for line in step.group(1).splitlines())

    def run_step(self, runtime, analytics, finishes=True, commit_named=COMMIT):
        """The step, where tested-t1 names `runtime` and `analytics` (856,
        858 or none) now, and 858 in both once time has passed if the
        tagging run `finishes`."""
        def names(now):
            return f'if [ -e {self.later} ]; then echo {858 if finishes else now}; else echo {now}; fi'
        stub(self.bin, "sleep", f"touch {self.later}\n")
        stub(self.bin, "docker", f"""printf '%s\\n' "$*" >> {self.calls}
ref=""; for arg in "$@"; do ref="$arg"; done
case "$ref" in
  *meridian-runtime*) image=runtime; run=$({names(runtime)}) ;;
  *) image=analytics; run=$({names(analytics)}) ;;
esac
case "$ref" in *@sha256:*) run="${{ref##*-}}" ;; esac
[ "$run" = none ] && {{ echo "ERROR: $ref: not found" >&2; exit 1; }}
case "$*" in
  *"imagetools create"*) ;;
  *"--raw"*) echo '{{"mediaType": "application/vnd.oci.image.index.v1+json", "manifests": []}}' ;;
  *".Manifest"*) echo '{{"mediaType": "application/vnd.oci.image.index.v1+json", "digest": "sha256:'"$image-$run"'"}}' ;;
  *".Image"*) echo '{{"linux/amd64": {{"config": {{"Labels": {{"org.opencontainers.image.version": "0.1.'"$run"'+{commit_named}"}}}}}}}}' ;;
esac
""")
        env = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], TREE="t1", SHA=self.COMMIT,
                   IMAGE=self.RUNTIME, ANALYTICS=self.ANALYTICS, GITHUB_OUTPUT=self.output)
        done = subprocess.run(["bash", "-c", self.script], capture_output=True, text=True, env=env,
                              cwd=os.path.join(TOOLS, ".."))
        calls, said = [], ""
        if os.path.exists(self.calls):
            with open(self.calls) as f:
                calls = f.read().splitlines()
        if os.path.exists(self.output):
            with open(self.output) as f:
                said = f.read()
        return done, [c for c in calls if "imagetools create" in c], said

    def moved(self, run):
        return [f"buildx imagetools create -t {repo}:{self.COMMIT} -t {repo}:latest {repo}@sha256:{image}-{run}"
                for repo, image in ((self.RUNTIME, "runtime"), (self.ANALYTICS, "analytics"))]

    def test_one_version_is_promoted_by_the_digests_read(self):
        done, tagged, said = self.run_step(856, 856)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(tagged, self.moved(856))
        self.assertEqual(said, f"version=0.1.856+{self.COMMIT}\n")
        self.assertFalse(os.path.exists(self.later), "a pair that agrees is not waited on")

    def test_a_pair_read_while_a_run_tags_it_again_is_read_again(self):
        # Publish run 48302014575: the runtime's candidate read before queue
        # run 858 tagged it again, the analytics' after.
        done, tagged, said = self.run_step(856, 858)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(tagged, self.moved(858))
        self.assertEqual(said, f"version=0.1.858+{self.COMMIT}\n")

    def test_two_versions_move_no_tag(self):
        done, tagged, said = self.run_step(856, 858, finishes=False)
        self.assertEqual(done.returncode, 1)
        self.assertEqual((tagged, said), ([], ""))
        self.assertIn(f"0.1.856+{self.COMMIT}", done.stderr + done.stdout)
        self.assertIn(f"0.1.858+{self.COMMIT}", done.stderr + done.stdout)
        self.assertIn("no tag is moved", done.stderr)
        with open(self.calls) as f:
            self.assertEqual(sum(".Manifest" in c and "meridian-runtime" in c for c in f), 4,
                             "a bounded number of tries")

    def test_a_repository_with_no_candidate_moves_no_tag(self):
        for runtime, analytics in ((856, "none"), ("none", 856)):
            done, tagged, said = self.run_step(runtime, analytics, finishes=False)
            self.assertEqual(done.returncode, 1, (runtime, analytics))
            self.assertEqual((tagged, said), ([], ""), (runtime, analytics))
            self.assertIn("nothing is published", done.stderr)

    def test_a_version_that_names_another_commit_moves_no_tag(self):
        done, tagged, said = self.run_step(856, 856, commit_named="fffffff")
        self.assertEqual(done.returncode, 1)
        self.assertEqual((tagged, said), ([], ""))
        self.assertIn(f"does not name {self.COMMIT}", done.stderr)


class PushingRepository(unittest.TestCase):
    """The Makefile's targets, run as a push hook runs them: GIT_DIR names
    the repository that is pushing, here one made for the test, pushed from
    a linked worktree of it."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="pushing-")
        self.addCleanup(shutil.rmtree, self.root)
        self.maxDiff = None
        self.env = {k: v for k, v in os.environ.items()
                    if not k.startswith("GIT_") and k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES")}
        self.pushing = os.path.join(self.root, "pushing")
        self.tree = os.path.join(self.root, "tree")
        self.git("init", "-q", "-b", "main", self.pushing)
        self.git("-C", self.pushing, "commit", "-q", "--allow-empty", "-m", "the pushing repository's own")
        self.git("-C", self.pushing, "worktree", "add", "-q", "-b", "pushed", self.tree)
        self.git_dir = self.git("-C", self.tree, "rev-parse", "--absolute-git-dir").strip()

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", *args],
                              capture_output=True, text=True, check=True, env=self.env).stdout

    def holds(self):
        """What a stray git command would change: every ref and what each
        names, both HEADs, the config, and what the worktree's index lists."""
        with open(os.path.join(self.pushing, ".git", "config")) as f:
            config = f.read()
        heads = []
        for git_dir in (os.path.join(self.pushing, ".git"), self.git_dir):
            with open(os.path.join(git_dir, "HEAD")) as f:
                heads.append(f.read())
        refs = self.git(f"--git-dir={self.pushing}/.git", "for-each-ref", "--format=%(refname) %(objectname)")
        index = os.path.join(self.git_dir, "index")
        with open(index, "rb") as f:
            return {"config": config, "HEADs": heads, "refs": refs, "index": f.read()}

    def make(self, *args, **settings):
        """`make` as the hook runs it, with any other of git's settings."""
        hook = dict(self.env, GIT_DIR=self.git_dir, **settings)
        return subprocess.run(["make", "--no-print-directory", "-C", os.path.dirname(TOOLS), *args],
                              capture_output=True, text=True, env=hook)

    def test_a_gate_self_test_leaves_the_pushing_repository_as_it_was(self):
        before = self.holds()
        done = self.make("ci-tier-check")
        self.assertEqual(self.holds(), before, "the self-test wrote to the repository that is pushing")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

    def test_no_recipe_is_given_the_hooks_git_settings(self):
        probe = os.path.join(self.root, "probe.mk")
        with open(probe, "w") as f:
            f.write("probe:\n\t@env\n\t@$(MAKE) -f Makefile -f $(PROBE) probed\nprobed:\n\t@env\n")
        others = {"GIT_WORK_TREE": self.tree, "GIT_INDEX_FILE": os.path.join(self.git_dir, "index")}
        done = self.make("-f", "Makefile", "-f", probe, f"PROBE={probe}", "probe", **others)
        self.assertEqual(done.returncode, 0, done.stderr)
        given = [line for line in done.stdout.splitlines() if line.split("=", 1)[0] in ("GIT_DIR", *others)]
        self.assertEqual(given, [], "a recipe, or a make it runs, is given these")


if __name__ == "__main__":
    unittest.main()
