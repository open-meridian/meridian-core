"""The footprint's reading by pod (run.py, `footprint`): a print, judged by
nothing. The peak is a sum over pods, and a rise in it (PR 277's CI: a median
of 202 MiB over 200) named no pod. What `kubectl top` counts of a pod is its
memory less its inactive file pages, so the pages of a binary count where the
node's kernel holds them active; the kubelet's own figures tell the two apart.
"""

import json
import subprocess

MIB = 1048576


def of_top(said, ours):
    """Each of `ours` in one `kubectl top pods --no-headers`, in MiB."""
    held = {}
    for line in said.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[0] in ours and parts[2].endswith("Mi"):
            held[parts[0]] = float(parts[2][:-2])
    return held


def of_kubelet(said, ours):
    """Each of `ours` in one kubelet summary: its own (anonymous) pages, what
    else `kubectl top` counts of it, and the inactive file pages it leaves
    out, in MiB; none of a pod whose figures are not all there."""
    held = {}
    for pod in said.get("pods") or []:
        name, memory = pod.get("podRef", {}).get("name"), pod.get("memory") or {}
        used, working, own = (memory.get(f"{kind}Bytes") for kind in ("usage", "workingSet", "rss"))
        if name in ours and None not in (used, working, own):
            held[name] = (own / MIB, (working - own) / MIB, (used - working) / MIB)
    return held


def summaries(timeout=20):
    """Every node's kubelet summary, as one; what could not be read is left
    out, never raised: nothing is judged by it."""
    def got(*args):
        try:
            done = subprocess.run(["kubectl", *args], capture_output=True, text=True, errors="replace", timeout=timeout)
            return done.stdout if done.returncode == 0 else ""
        except subprocess.TimeoutExpired:
            return ""

    pods = []
    for node in got("get", "nodes", "-o", "name").split():
        said = got("get", "--raw", f"/api/v1/nodes/{node.partition('/')[2]}/proxy/stats/summary")
        try:
            pods += json.loads(said).get("pods") or []
        except ValueError:
            continue
    return {"pods": pods}


def lines(peak, kubelet):
    """The note's lines: each pod at the peak reading, the largest first."""
    out = []
    for name, top in sorted(peak.items(), key=lambda held: (-held[1], held[0])):
        parts = ""
        if name in kubelet:
            own, counted, left_out = kubelet[name]
            parts = f"; its own pages {own:.1f}, file, shared and kernel {counted:.1f}, not counted {left_out:.1f}"
        out.append(f"footprint by pod: {name} {top:.0f} MiB{parts or '; the kubelet gave no figures of it'}")
    return out


def self_test(holds):
    said = "a-1 3m 21Mi\nb-0 10m 131Mi\nother-9 1m 50Mi\nc-2 1m <unknown>\n"
    peak = of_top(said, {"a-1", "b-0", "c-2"})
    holds(peak == {"a-1": 21.0, "b-0": 131.0}, True, f"the footprint's pods are read, and no other's ({peak})")
    figures = {"usageBytes": 30 * MIB, "workingSetBytes": 21 * MIB, "rssBytes": 4 * MIB}
    pods = {"pods": [{"podRef": {"name": "a-1"}, "memory": figures}, {"podRef": {"name": "other-9"}, "memory": figures},
                     {"podRef": {"name": "b-0"}, "memory": {"workingSetBytes": MIB}}, {"podRef": {"name": "c-2"}}]}
    kubelet = of_kubelet(pods, {"a-1", "b-0", "c-2"})
    holds(kubelet == {"a-1": (4.0, 17.0, 9.0)}, True, f"a pod's own pages are told from its files' ({kubelet})")
    told = lines(peak, kubelet)
    holds(told == ["footprint by pod: b-0 131 MiB; the kubelet gave no figures of it",
                   "footprint by pod: a-1 21 MiB; its own pages 4.0, file, shared and kernel 17.0, not counted 9.0"],
          True, f"the largest pod is first, and one without figures says so ({told})")
    holds(of_kubelet({}, {"a-1"}) == {} and lines({}, {}) == [], True, "nothing read says nothing")
