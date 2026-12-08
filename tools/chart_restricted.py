#!/usr/bin/env python3
"""Pod Security's `restricted` level over every pod the chart renders, and
OpenShift's restricted-v2 (v31b item 7, the restricted chart's first part).

chart-check feeds this renders; each pod and each container in them --
init and ephemeral containers too, and the pods the launcher makes from the
templates the chart renders into its ConfigMap -- is held to:

  restricted     Kubernetes' Pod Security Standards at `restricted`, the
                 baseline level's controls included, each under the
                 identifier the Pod Security admission names it by
                 (CHECKS below). Fed the chart's default render, and the
                 renders that bring what the default does not (ha, a
                 sidecars[] entry with storage, the registry on).
  restricted-v2  the same, and OpenShift's restricted-v2 SCC's own: no fixed
                 runAsUser, fsGroup or supplementalGroups (the namespace's
                 range assigns them). Fed renders with the chart's values for
                 those unset.
  cluster        a namespace's running pods, after a cluster job's install:
                 the namespace is labelled warn and audit `restricted`, the
                 API server is asked (a dry-run of `enforce=restricted`)
                 which running pods it would refuse, and the job fails on a
                 pod of the release outside EXCEPTIONS, or where the server's
                 count and this check's differ.

A violation in a pod EXCEPTIONS does not list for that check fails. So does
an exception nothing in the renders breaks any more (remove it), and, with
--base, an exception the base did not list: the list only shrinks.

Usage:  helm template ... | python3 tools/chart_restricted.py restricted [--fullname NAME] [--base REF]
        helm template ... | python3 tools/chart_restricted.py restricted-v2 [--fullname NAME]
        python3 tools/chart_restricted.py cluster --namespace NS --fullname NAME
        python3 tools/chart_restricted.py --self-test
Exit:   0 holds, 1 broken (each finding said), 2 asked wrongly
Standard library only.
"""

from __future__ import annotations

import ast
import fnmatch
import json
import pathlib
import re
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
FULLNAME = "check-meridian-runtime"

# The Pod Security Standards' controls, by the identifier the admission
# names each with (k8s.io/pod-security-admission/policy). `restricted`
# includes baseline's; where restricted narrows a baseline control
# (capabilities, seccomp), the narrower one is checked.
CHECKS = (
    "windowsHostProcess", "hostNamespaces", "privileged", "capabilities_restricted",
    "hostPathVolumes", "hostPorts", "hostProbesAndHostLifecycle", "appArmorProfile", "seLinuxOptions",
    "procMount_restricted", "seccompProfile_restricted", "sysctls", "restrictedVolumes",
    "allowPrivilegeEscalation", "runAsNonRoot", "runAsUser", "cgroupOptions",
)
# OpenShift's restricted-v2 SCC: MustRunAsRange and MustRunAs, so a value the
# pod fixes itself is refused unless it falls in the namespace's range.
V2_CHECKS = ("runAsUser_fixed", "fsGroup_fixed", "supplementalGroups_fixed")

# Each pod the chart renders that breaks a check, by its name after the
# fullname (a glob), and the checks it may break. Nothing else may, and each
# entry must still be broken by something rendered, or it goes.
EXCEPTIONS = {
    # INTERIM(v33): the registry's node proxy holds a host port on 127.0.0.1 (registry spec, decision 1), refused at baseline; its placement is re-ruled before v33's plan (items 9, 10)
    "registry-node": ("hostPorts", "runAsNonRoot", "seccompProfile_restricted"),
}

# Admitted only in a render, or a namespace, whose backups are kept on
# backup.path: a directory on the node, which takes no group (the kubelet
# gives a hostPath volume none), so what writes there runs as root. In any
# other render each is red. The same ratchet as EXCEPTIONS, from the first
# list.
NODE_PATH_EXCEPTIONS = {
    # INTERIM(v33): backup.path's survivor (K2, DL 2026-12-07): the backup and its archive init container run as root, their images' user, on a directory on the node, the backup reading the key by DAC_READ_SEARCH; gone by v33 items 9 and 10
    "backup": ("allowPrivilegeEscalation", "capabilities_restricted", "runAsNonRoot"),
    # INTERIM(v33): backup.path's survivor (K2, DL 2026-12-07): the database's archive container keeps the WAL archive on that directory as root, its image's user, switching to the database's; gone by v33 items 9 and 10
    "database": ("allowPrivilegeEscalation", "capabilities_restricted", "runAsNonRoot"),
}

WORKLOADS = ("Deployment", "StatefulSet", "DaemonSet", "ReplicaSet", "Job", "CronJob", "Pod")
VOLUMES = {"configMap", "csi", "downwardAPI", "emptyDir", "ephemeral", "persistentVolumeClaim",
           "projected", "secret"}
SAFE_SYSCTLS = {"kernel.shm_rmid_forced", "net.ipv4.ip_local_port_range", "net.ipv4.ip_unprivileged_port_start",
                "net.ipv4.tcp_syncookies", "net.ipv4.ping_group_range", "net.ipv4.ip_local_reserved_ports",
                "net.ipv4.tcp_keepalive_time", "net.ipv4.tcp_fin_timeout", "net.ipv4.tcp_keepalive_intvl",
                "net.ipv4.tcp_keepalive_probes"}
SELINUX_TYPES = {"", "container_t", "container_init_t", "container_kvm_t", "container_engine_t"}


# ── a YAML reader for helm's renders: block maps and lists, flow lists and
#    maps, plain, quoted and block scalars; what a render holds ────────────

def _scalar(text: str):
    t = text.strip()
    if t in ("", "~", "null", "Null", "NULL"):
        return None
    if t in ("true", "True", "TRUE"):
        return True
    if t in ("false", "False", "FALSE"):
        return False
    if t[0] == '"':
        return json.loads(t)
    if t[0] == "'":
        return t[1:-1].replace("''", "'")
    if t[0] in "[{":
        return _flow(t)
    if re.fullmatch(r"0[0-7]+", t):
        return int(t, 8)
    if re.fullmatch(r"0o[0-7]+", t):
        return int(t[2:], 8)
    if re.fullmatch(r"[-+]?\d+", t):
        return int(t)
    if re.fullmatch(r"[-+]?(\d+\.\d*|\.\d+)([eE][-+]?\d+)?", t):
        return float(t)
    return t


def _flow(t: str):
    try:
        return json.loads(t)
    except ValueError:
        pass
    at = 0

    def space():
        nonlocal at
        while at < len(t) and t[at] in " \t":
            at += 1

    def atom(stops: str):
        nonlocal at
        if t[at] in "\"'":
            quote, end = t[at], at + 1
            while t[end] != quote or (quote == '"' and t[end - 1] == "\\"):
                end += 1
            raw, at = t[at:end + 1], end + 1
            return _scalar(raw)
        start = at
        while at < len(t) and t[at] not in stops:
            at += 1
        return _scalar(t[start:at])

    def value():
        nonlocal at
        space()
        if t[at] not in "[{":
            return atom(",]}")
        close, out = ("]", []) if t[at] == "[" else ("}", {})
        at += 1
        space()
        if t[at] == close:
            at += 1
            return out
        while True:
            if close == "]":
                out.append(value())
            else:
                space()
                key = atom(":")
                at += 1
                out[key] = value()
            space()
            at += 1
            if t[at - 1] == close:
                return out
            if t[at - 1] != ",":
                raise ValueError(f"a flow collection this cannot read: {t!r}")

    return value()


def _depth(s: str) -> int:
    depth, quote = 0, None
    for i, c in enumerate(s):
        if quote:
            if c == quote and (quote == "'" or s[i - 1] != "\\"):
                quote = None
        elif c in "\"'":
            quote = c
        elif c in "[{":
            depth += 1
        elif c in "]}":
            depth -= 1
    return depth


def _key(s: str):
    """`key: rest` split at the key's colon, or None where s is no key."""
    if s[0] in "\"'":
        end = s.index(s[0], 1)
        while s[0] == '"' and s[end - 1] == "\\":
            end = s.index('"', end + 1)
        rest = s[end + 1:]
        return (_scalar(s[:end + 1]), rest[1:]) if rest.startswith(":") else None
    found = re.match(r"^([^\s#\[{][^:]*?)\s*:(\s|$)", s)
    return (found.group(1), s[found.end(1) + 1:]) if found else None


def load(text: str) -> list:
    """Every document of a render, as Python values."""
    docs = []
    for chunk in re.split(r"^---[^\n]*$", text, flags=re.M):
        lines = chunk.split("\n")
        at = [0]

        def blank(line: str) -> bool:
            return line.strip() == "" or line.lstrip().startswith("#")

        def skip():
            while at[0] < len(lines) and blank(lines[at[0]]):
                at[0] += 1

        def indent(line: str) -> int:
            return len(line) - len(line.lstrip(" "))

        def item(line: str) -> bool:
            return line.lstrip().startswith("- ") or line.strip() == "-"

        def node(least: int):
            skip()
            if at[0] >= len(lines) or indent(lines[at[0]]) < least:
                return None
            n = indent(lines[at[0]])
            return sequence(n) if item(lines[at[0]]) else mapping(n)

        def block(header: str, parent: int) -> str:
            out, inner = [], None
            while at[0] < len(lines):
                line = lines[at[0]]
                if line.strip() == "":
                    out.append("")
                    at[0] += 1
                    continue
                if inner is None:
                    if indent(line) <= parent:
                        break
                    inner = indent(line)
                if indent(line) < inner:
                    break
                out.append(line[inner:])
                at[0] += 1
            while out and out[-1] == "":
                out.pop()
            return "\n".join(out) + ("" if header.endswith("-") else "\n")

        def after(rest: str, own: int, in_map: bool):
            r = rest.strip()
            if r and r[0] in "|>":
                at[0] += 1
                return block(r, own)
            if r == "" or r.startswith("#"):
                at[0] += 1
                skip()
                if at[0] < len(lines):
                    n = indent(lines[at[0]])
                    if n > own or (in_map and n == own and item(lines[at[0]])):
                        return node(n)
                return None
            at[0] += 1
            if r[0] in "[{":
                while _depth(r) > 0 and at[0] < len(lines):
                    r += " " + lines[at[0]].strip()
                    at[0] += 1
                return _scalar(r)
            if r[0] not in "\"'" and " #" in r:
                r = r[:r.index(" #")]
            return _scalar(r)

        def mapping(n: int) -> dict:
            out = {}
            while True:
                skip()
                if at[0] >= len(lines):
                    return out
                line = lines[at[0]]
                if indent(line) != n or item(line):
                    return out
                split = _key(line.strip())
                if split is None:
                    raise ValueError(f"not a key: {line!r}")
                out[split[0]] = after(split[1], n, True)

        def sequence(n: int) -> list:
            out = []
            while True:
                skip()
                if at[0] >= len(lines):
                    return out
                line = lines[at[0]]
                if indent(line) != n or not item(line):
                    return out
                body = line.lstrip()[2:]
                if body.strip() == "":
                    at[0] += 1
                    out.append(node(n + 1))
                elif body[0] not in "[{" and _key(body) is not None:
                    # A map begun on the item's own line: read on as a map at
                    # the column its first key starts in.
                    lines[at[0]] = " " * (n + 2) + body
                    out.append(mapping(n + 2))
                else:
                    out.append(after(body, n, False))

        skip()
        if at[0] < len(lines):
            docs.append(node(0))
    return docs


# ── the pods ────────────────────────────────────────────────────────────────

def pod_of(doc) -> dict | None:
    if not isinstance(doc, dict) or doc.get("kind") not in WORKLOADS:
        return None
    spec = doc.get("spec") or {}
    if doc["kind"] == "Pod":
        return spec
    if doc["kind"] == "CronJob":
        spec = (spec.get("jobTemplate") or {}).get("spec") or {}
    return (spec.get("template") or {}).get("spec")


def pods(docs: list, fullname: str) -> list[tuple[str, dict]]:
    """(name after the fullname, pod spec) for every workload rendered, and
    every one in a ConfigMap's JSON: the launcher's templates."""
    found = []

    def add(doc):
        spec = pod_of(doc)
        if spec is not None:
            name = (doc.get("metadata") or {}).get("name", "?")
            found.append((name[len(fullname) + 1:] if name.startswith(fullname + "-") else name, spec))

    for doc in docs:
        add(doc)
        if isinstance(doc, dict) and doc.get("kind") == "ConfigMap":
            for value in (doc.get("data") or {}).values():
                if isinstance(value, str) and value.lstrip().startswith("{") and '"containers"' in value:
                    try:
                        add(json.loads(value))
                    except ValueError:
                        pass
    return found


def containers(spec: dict) -> list[dict]:
    return [c for part in ("initContainers", "containers", "ephemeralContainers") for c in spec.get(part) or []]


def broken(spec: dict, v2: bool = False) -> dict[str, list[str]]:
    """Each check this pod breaks, and what in it breaks it."""
    out: dict[str, list[str]] = {}

    def said(check: str, what: str):
        out.setdefault(check, []).append(what)

    pod = spec.get("securityContext") or {}
    each = [(c.get("name", "?"), c.get("securityContext") or {}, c) for c in containers(spec)]
    if (pod.get("windowsOptions") or {}).get("hostProcess"):
        said("windowsHostProcess", "the pod is a host process")
    for name, sc, _ in each:
        if (sc.get("windowsOptions") or {}).get("hostProcess"):
            said("windowsHostProcess", f"container {name} is a host process")
    for field in ("hostNetwork", "hostPID", "hostIPC"):
        if spec.get(field):
            said("hostNamespaces", f"{field}: true")
    for name, sc, c in each:
        if sc.get("privileged"):
            said("privileged", f"container {name} is privileged")
        caps = sc.get("capabilities") or {}
        if "ALL" not in (caps.get("drop") or []):
            said("capabilities_restricted", f"container {name} does not drop ALL")
        extra = [cap for cap in caps.get("add") or [] if cap != "NET_BIND_SERVICE"]
        if extra:
            said("capabilities_restricted", f"container {name} adds {extra}")
        for port in c.get("ports") or []:
            if port.get("hostPort"):
                said("hostPorts", f"container {name} holds host port {port['hostPort']}")
        handlers = [c.get(p) for p in ("livenessProbe", "readinessProbe", "startupProbe")]
        handlers += [(c.get("lifecycle") or {}).get(h) for h in ("postStart", "preStop")]
        for handler in filter(None, handlers):
            for kind in ("httpGet", "tcpSocket"):
                if (handler.get(kind) or {}).get("host"):
                    said("hostProbesAndHostLifecycle", f"container {name} probes or hooks host {handler[kind]['host']}")
        if sc.get("procMount") not in (None, "Default"):
            said("procMount_restricted", f"container {name} procMount {sc.get('procMount')}")
        if (sc.get("cgroupOptions") or {}).get("mountMode") not in (None, "ReadOnly"):
            said("cgroupOptions", f"container {name} cgroup mount {sc['cgroupOptions']['mountMode']}")
        if sc.get("allowPrivilegeEscalation") is not False:
            said("allowPrivilegeEscalation", f"container {name} does not set allowPrivilegeEscalation: false")
    for volume in spec.get("volumes") or []:
        kinds = [k for k in volume if k != "name"]
        if "hostPath" in kinds:
            said("hostPathVolumes", f"volume {volume.get('name')} is a hostPath")
        for kind in kinds:
            if kind not in VOLUMES:
                said("restrictedVolumes", f"volume {volume.get('name')} is a {kind}")
    for where, sc in [("the pod", pod)] + [(f"container {n}", s) for n, s, _ in each]:
        profile = (sc.get("appArmorProfile") or {}).get("type")
        if profile not in (None, "RuntimeDefault", "Localhost"):
            said("appArmorProfile", f"{where} AppArmor {profile}")
        selinux = sc.get("seLinuxOptions") or {}
        if selinux.get("type", "") not in SELINUX_TYPES or selinux.get("user") or selinux.get("role"):
            said("seLinuxOptions", f"{where} seLinuxOptions {selinux}")
        if (sc.get("seccompProfile") or {}).get("type") == "Unconfined":
            said("seccompProfile_restricted", f"{where} seccomp Unconfined")
        if sc.get("runAsUser") == 0:
            said("runAsUser", f"{where} runs as uid 0")
        if sc.get("runAsNonRoot") is False:
            said("runAsNonRoot", f"{where} sets runAsNonRoot: false")
    for sysctl in pod.get("sysctls") or []:
        if sysctl.get("name") not in SAFE_SYSCTLS:
            said("sysctls", f"sysctl {sysctl.get('name')}")
    pod_seccomp = (pod.get("seccompProfile") or {}).get("type") in ("RuntimeDefault", "Localhost")
    for name, sc, _ in each:
        own = (sc.get("seccompProfile") or {}).get("type")
        if not pod_seccomp and own not in ("RuntimeDefault", "Localhost"):
            said("seccompProfile_restricted", f"container {name} has no RuntimeDefault or Localhost seccomp profile")
        if not (sc.get("runAsNonRoot") is True or (pod.get("runAsNonRoot") is True and sc.get("runAsNonRoot") is None)):
            said("runAsNonRoot", f"container {name} is not held to runAsNonRoot: true")
    if v2:
        if pod.get("runAsUser") is not None:
            said("runAsUser_fixed", f"the pod fixes runAsUser {pod['runAsUser']}")
        for name, sc, _ in each:
            if sc.get("runAsUser") is not None:
                said("runAsUser_fixed", f"container {name} fixes runAsUser {sc['runAsUser']}")
        if pod.get("fsGroup") is not None:
            said("fsGroup_fixed", f"the pod fixes fsGroup {pod['fsGroup']}")
        if pod.get("supplementalGroups"):
            said("supplementalGroups_fixed", f"the pod fixes supplementalGroups {pod['supplementalGroups']}")
    return out


def listed(name: str, exceptions: dict) -> set[str]:
    return {check for pattern, checks in exceptions.items() if fnmatch.fnmatchcase(name, pattern) for check in checks}


def judge(found: list[tuple], v2: bool, exceptions: dict, stale_for: tuple, scoped: dict | None = None) -> list[str]:
    """Unlisted violations, and listed checks nothing breaks (of the checks
    in stale_for: each mode answers for the checks its renders show). A pod
    found as (name, spec, True) is in a render where `scoped` applies too
    (NODE_PATH_EXCEPTIONS); one found as (name, spec) is held to
    `exceptions` alone."""
    scoped = scoped or {}
    failures, used, used_scoped = [], set(), set()
    for name, spec, *where in found:
        on_path = bool(where and where[0])
        allowed = listed(name, exceptions) | (listed(name, scoped) if on_path else set())
        for check, what in sorted(broken(spec, v2).items()):
            if check in allowed:
                used.update((p, check) for p in exceptions if fnmatch.fnmatchcase(name, p))
                if on_path:
                    used_scoped.update((p, check) for p in scoped if fnmatch.fnmatchcase(name, p))
            else:
                failures.append(f"{name}: {check}: {'; '.join(what)}")
    for listing, checked, said in ((exceptions, used, "EXCEPTIONS"), (scoped, used_scoped, "NODE_PATH_EXCEPTIONS")):
        for pattern, checks in listing.items():
            for check in checks:
                if check in stale_for and (pattern, check) not in checked:
                    failures.append(f"{said} lists {pattern}: {check}, and nothing rendered breaks it: remove it "
                                    "(the list only shrinks)")
    return failures


RENDER_ENDS = re.compile(r"^# chart-check: a render ends$", re.M)


def on_node_path(docs: list) -> bool:
    """Whether a render keeps its backups on backup.path: it holds the
    backup's PersistentVolume, a hostPath."""
    return any(isinstance(d, dict) and d.get("kind") == "PersistentVolume"
               and ((d.get("metadata") or {}).get("labels") or {}).get("meridian.dev/component") == "backup"
               and "hostPath" in (d.get("spec") or {}) for d in docs)


def rendered(text: str, fullname: str) -> list[tuple[str, dict, bool]]:
    """Each pod of each render chart-check joined (split where it says a
    render ends), with whether its render keeps backups on backup.path."""
    found = []
    for part in RENDER_ENDS.split(text):
        docs = load(part)
        path = on_node_path(docs)
        found += [(name, spec, path) for name, spec in pods(docs, fullname)]
    return found


def exceptions_at(text: str, named: str = "EXCEPTIONS") -> dict | None:
    tree = ast.parse(text)
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == named for t in node.targets):
            return ast.literal_eval(node.value)
    return None


def grown(base_text: str | None, now: dict, named: str = "EXCEPTIONS") -> list[str]:
    """What the base did not list: the list only shrinks. A list the base
    has not got yet starts from the base's EXCEPTIONS: it may hold, for each
    pod, only checks EXCEPTIONS held for that pod there, so a list
    introduced is never the ratchet growing under another name."""
    if base_text is None:
        return []
    before = exceptions_at(base_text, named)
    if before is None and named != "EXCEPTIONS":
        held = exceptions_at(base_text) or {}
        return [f"{named} lists {pattern}: {check}, which the base's EXCEPTIONS did not hold for it: a list "
                "introduced starts from what EXCEPTIONS held, and only shrinks"
                for pattern, checks in now.items() for check in checks if check not in held.get(pattern, ())]
    if before is None:
        return [f"{named} lists {p}: {c}, which the base did not: the list only shrinks"
                for p, cs in now.items() for c in cs]
    return [f"{named} lists {pattern}: {check}, which the base did not: the list only shrinks"
            for pattern, checks in now.items() for check in checks
            if check not in before.get(pattern, ())]


def at_base(base: str) -> str | None:
    def git(*args):
        return subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True)
    if git("rev-parse", "--verify", "--quiet", f"{base}^{{commit}}").returncode != 0:
        raise SystemExit(f"chart_restricted: the base {base} is not a commit here: fetch it")
    shown = git("show", f"{base}:tools/chart_restricted.py")
    return shown.stdout if shown.returncode == 0 else None


# ── a cluster job's namespace ───────────────────────────────────────────────

WARNED = re.compile(r"^Warning: (\S+?)(?: \(and (\d+) other pods?\))?: (.+)$")


def pod_names(items: list[dict]) -> set[str]:
    return {(pod.get("metadata") or {}).get("name") for pod in items}


def owner_name(pod: dict) -> str:
    meta = pod.get("metadata") or {}
    for owner in meta.get("ownerReferences") or []:
        if owner.get("kind") == "ReplicaSet":
            return owner["name"].rsplit("-", 1)[0]
        if owner.get("kind") == "Job":
            # A CronJob's Job is its name and the minute it was scheduled for.
            return re.sub(r"-\d{8,}$", "", owner["name"])
        if owner.get("kind") in ("StatefulSet", "DaemonSet"):
            return owner["name"]
    return meta.get("name", "?")


def in_cluster(items: list[dict], warnings: str, fullname: str, exceptions: dict) -> tuple[list[str], list[str]]:
    """(failures, notes) for a namespace's pods and the server's warnings
    for `enforce=restricted`. `exceptions` is EXCEPTIONS, with
    NODE_PATH_EXCEPTIONS joined where the namespace keeps backups on
    backup.path."""
    failures, notes = [], []
    violators = {}
    for pod in items:
        name = (pod.get("metadata") or {}).get("name", "?")
        wrong = broken(pod.get("spec") or {})
        if wrong:
            violators[name] = (owner_name(pod), wrong)
    told, counted = set(), 0
    for line in warnings.splitlines():
        line = line.strip()
        if not line or line.startswith("Warning: existing pods in namespace"):
            continue
        if "only checked against the first" in line:
            failures.append(f"the API server checked only some of the pods: {line}")
            continue
        found = WARNED.match(line)
        if not found:
            failures.append(f"a warning this cannot read: {line}")
            continue
        told.add(found.group(1))
        counted += 1 + int(found.group(2) or 0)
    if counted != len(violators):
        failures.append(f"the API server would refuse {counted} pods under enforce=restricted, this check "
                        f"{len(violators)} ({', '.join(sorted(violators)) or 'none'}): the check is not the server's")
    for name in sorted(told - set(violators)):
        failures.append(f"the API server names {name}, which this check passes: the check is not the server's")
    for name, (workload, wrong) in sorted(violators.items()):
        if not workload.startswith(fullname + "-"):
            notes.append(f"{name} is not the release's, so not held here: {', '.join(sorted(wrong))}")
            continue
        short = workload[len(fullname) + 1:]
        unlisted = sorted(set(wrong) - listed(short, exceptions))
        if unlisted:
            failures.append(f"{name} ({short}) breaks {', '.join(unlisted)}, outside EXCEPTIONS: "
                            + "; ".join(w for c in unlisted for w in wrong[c]))
    return failures, notes


def cluster(namespace: str, fullname: str) -> int:
    def kubectl(*args):
        return subprocess.run(["kubectl", *args], capture_output=True, text=True, errors="replace")
    labelled = kubectl("label", "namespace", namespace, "--overwrite",
                       "pod-security.kubernetes.io/warn=restricted", "pod-security.kubernetes.io/audit=restricted")
    if labelled.returncode != 0:
        print(f"chart_restricted cluster: could not label {namespace}: {labelled.stderr.strip()}", file=sys.stderr)
        return 1
    # The server's answer and this check's are compared pod for pod, so both
    # are read of one set of pods: listed before and after the server is
    # asked, and asked again while a pod comes or goes between.
    for _ in range(5):
        before = kubectl("get", "pods", "--namespace", namespace, "-o", "json")
        asked = kubectl("label", "--dry-run=server", "--overwrite", "namespace", namespace,
                        "pod-security.kubernetes.io/enforce=restricted")
        after = kubectl("get", "pods", "--namespace", namespace, "-o", "json")
        if before.returncode or asked.returncode or after.returncode:
            print(f"chart_restricted cluster: {before.stderr.strip()} {asked.stderr.strip()} {after.stderr.strip()}",
                  file=sys.stderr)
            return 1
        items = json.loads(after.stdout)["items"]
        if pod_names(json.loads(before.stdout)["items"]) == pod_names(items):
            break
        time.sleep(5)
    else:
        print(f"chart_restricted cluster: the pods in {namespace} kept changing while asked", file=sys.stderr)
        return 1
    # Backups kept on backup.path: the chart's PersistentVolume for them, a
    # hostPath, named for the namespace and the claim (backup.yaml).
    volume = kubectl("get", "pv", f"{namespace}-{fullname}-backup", "-o", "json")
    path = volume.returncode == 0 and "hostPath" in (json.loads(volume.stdout).get("spec") or {})
    exceptions = dict(EXCEPTIONS)
    if path:
        for pattern, checks in NODE_PATH_EXCEPTIONS.items():
            exceptions[pattern] = tuple(exceptions.get(pattern, ())) + checks
    failures, notes = in_cluster(items, asked.stderr, fullname, exceptions)
    for note in notes:
        print(f"chart_restricted: {note}")
    for failure in failures:
        print(f"chart_restricted FAILED: {failure}", file=sys.stderr)
    return 1 if failures else 0


# ── self-test: each check red on a planted violation ────────────────────────

def self_test() -> int:
    wrong = []

    def expect(name: str, held: bool):
        if not held:
            wrong.append(name)

    good = {
        "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
        "containers": [{"name": "c", "securityContext": {"allowPrivilegeEscalation": False,
                                                         "capabilities": {"drop": ["ALL"]}},
                        "ports": [{"containerPort": 80}]}],
        "volumes": [{"name": "v", "emptyDir": {}}, {"name": "p", "persistentVolumeClaim": {"claimName": "x"}}],
    }
    expect("a restricted pod breaks nothing", broken(good, v2=True) == {})

    planted_for = set()

    def planted(check: str, change, v2: bool = False):
        planted_for.add(check)
        spec = json.loads(json.dumps(good))
        change(spec)
        expect(f"{check} is red on a planted violation", check in broken(spec, v2))

    c = lambda s: s["containers"][0]  # noqa: E731
    csc = lambda s: s["containers"][0]["securityContext"]  # noqa: E731
    planted("windowsHostProcess", lambda s: csc(s).update(windowsOptions={"hostProcess": True}))
    planted("hostNamespaces", lambda s: s.update(hostNetwork=True))
    planted("hostNamespaces", lambda s: s.update(hostPID=True))
    planted("privileged", lambda s: csc(s).update(privileged=True))
    planted("capabilities_restricted", lambda s: csc(s).update(capabilities={"drop": ["NET_RAW"]}))
    planted("capabilities_restricted", lambda s: csc(s)["capabilities"].update(add=["SYS_ADMIN"]))
    planted("hostPathVolumes", lambda s: s["volumes"].append({"name": "h", "hostPath": {"path": "/"}}))
    planted("restrictedVolumes", lambda s: s["volumes"].append({"name": "n", "nfs": {"server": "x"}}))
    planted("hostPorts", lambda s: c(s)["ports"][0].update(hostPort=80))
    planted("appArmorProfile", lambda s: csc(s).update(appArmorProfile={"type": "Unconfined"}))
    planted("seLinuxOptions", lambda s: csc(s).update(seLinuxOptions={"type": "spc_t"}))
    planted("procMount_restricted", lambda s: csc(s).update(procMount="Unmasked"))
    planted("hostProbesAndHostLifecycle", lambda s: c(s).update(readinessProbe={"httpGet": {"host": "10.0.0.1", "port": 80}}))
    planted("hostProbesAndHostLifecycle", lambda s: c(s).update(lifecycle={"preStop": {"tcpSocket": {"host": "x", "port": 1}}}))
    planted("cgroupOptions", lambda s: csc(s).update(cgroupOptions={"mountMode": "ReadWrite"}))
    planted("seccompProfile_restricted", lambda s: s["securityContext"].pop("seccompProfile"))
    planted("seccompProfile_restricted", lambda s: csc(s).update(seccompProfile={"type": "Unconfined"}))
    planted("sysctls", lambda s: s["securityContext"].update(sysctls=[{"name": "kernel.msgmax", "value": "1"}]))
    planted("allowPrivilegeEscalation", lambda s: csc(s).pop("allowPrivilegeEscalation"))
    planted("runAsNonRoot", lambda s: s["securityContext"].pop("runAsNonRoot"))
    planted("runAsNonRoot", lambda s: csc(s).update(runAsNonRoot=False))
    planted("runAsUser", lambda s: csc(s).update(runAsUser=0))
    planted("allowPrivilegeEscalation", lambda s: s.update(initContainers=[{"name": "i", "securityContext": {
        "capabilities": {"drop": ["ALL"]}}}]))
    planted("runAsUser_fixed", lambda s: s["securityContext"].update(runAsUser=10001), v2=True)
    planted("runAsUser_fixed", lambda s: csc(s).update(runAsUser=10001), v2=True)
    planted("fsGroup_fixed", lambda s: s["securityContext"].update(fsGroup=10001), v2=True)
    planted("supplementalGroups_fixed", lambda s: s["securityContext"].update(supplementalGroups=[5]), v2=True)
    expect("restricted-v2's checks are not restricted's", broken(dict(good, securityContext={
        **good["securityContext"], "fsGroup": 1}), v2=False) == {})
    expect("every check has a planted case", planted_for == set(CHECKS) | set(V2_CHECKS))

    # The judgement: unlisted red, listed held, an unused exception red.
    root = json.loads(json.dumps(good))
    root["securityContext"].pop("runAsNonRoot")
    found = [("a", root), ("b", good)]
    expect("an unlisted violation fails", judge(found, False, {}, CHECKS) != [])
    expect("a listed violation holds", judge(found, False, {"a": ("runAsNonRoot",)}, CHECKS) == [])
    expect("a glob lists", judge([("plugin-x", root)], False, {"plugin-*": ("runAsNonRoot",)}, CHECKS) == [])
    expect("an exception nothing breaks fails",
           any("nothing rendered breaks" in f for f in judge(found, False, {"a": ("runAsNonRoot",),
                                                                             "b": ("runAsNonRoot",)}, CHECKS)))
    expect("an exception for another check does not hold",
           judge(found, False, {"a": ("hostPorts",)}, ()) != [])
    base = 'EXCEPTIONS = {\n    "a": ("runAsNonRoot",),\n}\n'
    expect("the list may shrink", grown(base, {}) == [])
    expect("the list may not grow", grown(base, {"a": ("runAsNonRoot", "hostPorts")}) != [])
    expect("a new pod may not be listed", grown(base, {"z": ("runAsNonRoot",)}) != [])
    expect("a base with no list is the start", grown(None, {"z": ("runAsNonRoot",)}) == [])
    expect("this file's list reads back", exceptions_at(pathlib.Path(__file__).read_text()) == EXCEPTIONS)
    expect("so does its node-path list", exceptions_at(pathlib.Path(__file__).read_text(), "NODE_PATH_EXCEPTIONS")
           == NODE_PATH_EXCEPTIONS)
    expect("a node-path list may start with what the base EXCEPTIONS held",
           grown(base, {"a": ("runAsNonRoot",)}, "NODE_PATH_EXCEPTIONS") == [])
    expect("a node-path list may not start with a check the base EXCEPTIONS did not hold for its pod",
           grown(base, {"a": ("runAsNonRoot", "runAsUser")}, "NODE_PATH_EXCEPTIONS") != [])
    expect("nor with a pod the base EXCEPTIONS did not list", grown(base, {"z": ("runAsNonRoot",)},
                                                                     "NODE_PATH_EXCEPTIONS") != [])
    expect("a node-path list may not grow", grown(base + 'NODE_PATH_EXCEPTIONS = {"a": ("runAsUser",)}\n',
                                                  {"a": ("runAsUser", "hostPorts")}, "NODE_PATH_EXCEPTIONS") != [])

    # backup.path's survivor: admitted on a render keeping backups there,
    # red on any other, and red unused.
    scoped = {"a": ("runAsNonRoot",)}
    expect("a node-path exception holds on a node-path render",
           judge([("a", root, True)], False, {}, CHECKS, scoped) == [])
    expect("a node-path exception is red on another render",
           any(f.startswith("a: runAsNonRoot") for f in judge([("a", root, False), ("a", good, True)], False, {},
                                                              CHECKS, scoped)))
    expect("an unused node-path exception is red",
           any("NODE_PATH_EXCEPTIONS lists a" in f for f in judge([("a", good, True)], False, {}, CHECKS, scoped)))
    pv = '# Source: x\napiVersion: v1\nkind: PersistentVolume\nmetadata:\n  name: n\n  labels:\n' \
         '    meridian.dev/component: backup\nspec:\n  hostPath:\n    path: /b\n'
    pod = '# Source: y\napiVersion: v1\nkind: Pod\nmetadata:\n  name: f-a\nspec:\n  containers:\n    - name: c\n'
    split = rendered(f"{pod}---\n{pv}---\n# chart-check: a render ends\n{pod}---\n# chart-check: a render ends\n", "f")
    expect("each render is judged by its own backup.path", [w for _, _, w in split] == [True, False])

    # A cluster: the server's warnings read, counted and held to the list.
    def live(name, owner_kind, owner, spec):
        return {"metadata": {"name": name, "ownerReferences": [{"kind": owner_kind, "name": owner}]}, "spec": spec}
    items = [live("r-meridian-runtime-bor-5d-x1", "ReplicaSet", "r-meridian-runtime-bor-5d", root),
             live("r-meridian-runtime-street-7f-x2", "ReplicaSet", "r-meridian-runtime-street-7f", good),
             live("harness-1", "", "", root)]
    said = ('Warning: existing pods in namespace "n" violate the new PodSecurity enforce level "restricted:latest"\n'
            "Warning: harness-1 (and 1 other pod): runAsNonRoot != true\n")
    failures, notes = in_cluster(items, said, "r-meridian-runtime", {"bor": ("runAsNonRoot",)})
    expect("a listed pod and another's pass, said", failures == [] and len(notes) == 1)
    failures, _ = in_cluster(items, said, "r-meridian-runtime", {})
    expect("an unlisted pod of the release fails", any("outside EXCEPTIONS" in f for f in failures))
    failures, _ = in_cluster(items, said.replace("(and 1 other pod)", "(and 2 other pods)"),
                             "r-meridian-runtime", {"bor": ("runAsNonRoot",)})
    expect("a count the server and the check differ on fails", any("not the server's" in f for f in failures))
    failures, _ = in_cluster(items, "Warning: something else\n", "r-meridian-runtime", {"bor": ("runAsNonRoot",)})
    expect("a warning it cannot read fails", any("cannot read" in f for f in failures))
    failures, _ = in_cluster(items, said + "Warning: new PodSecurity enforce level only checked against the first 2 "
                             "of 9 existing pods\n", "r-meridian-runtime", {"bor": ("runAsNonRoot",)})
    expect("a server that checked only some pods fails", any("only some" in f for f in failures))
    expect("a CronJob's run is its CronJob", owner_name({"metadata": {"ownerReferences": [
        {"kind": "Job", "name": "r-meridian-runtime-backup-29412345"}]}}) == "r-meridian-runtime-backup")
    expect("a Job's revision stays", owner_name({"metadata": {"ownerReferences": [
        {"kind": "Job", "name": "r-meridian-runtime-migrate-3"}]}}) == "r-meridian-runtime-migrate-3")

    # The reader, on what helm writes.
    read = load('# Source: x\napiVersion: v1\nkind: Pod\nmetadata:\n  name: "p"\nspec:\n  containers:\n'
                '    - name: c\n      args: ["a", "b"]\n      ports: [{containerPort: 80}]\n'
                '      securityContext:\n        capabilities:\n          drop: [ALL]\n  volumes:\n'
                '  - name: s\n    secret:\n      defaultMode: 0440\n---\nkind: ConfigMap\ndata:\n'
                '  a.sh: |\n    one\n    two\n  b: \'it\'\'s\'\n')
    expect("the reader reads a pod", read[0]["spec"]["containers"][0]["securityContext"]["capabilities"]["drop"]
           == ["ALL"] and read[0]["spec"]["containers"][0]["ports"] == [{"containerPort": 80}]
           and read[0]["spec"]["volumes"][0]["secret"]["defaultMode"] == 0o440)
    expect("the reader reads scalars", read[1]["data"] == {"a.sh": "one\ntwo\n", "b": "it's"})

    for name in wrong:
        print(f"chart_restricted self-test FAILED: {name}", file=sys.stderr)
    if not wrong:
        print("chart_restricted: self-test OK")
    return 1 if wrong else 0


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        return self_test()
    if not argv or argv[0] not in ("restricted", "restricted-v2", "cluster"):
        print(__doc__, file=sys.stderr)
        return 2
    mode, options = argv[0], dict(zip(argv[1::2], argv[2::2]))
    if len(argv[1:]) % 2 or set(options) - {"--fullname", "--base", "--namespace"}:
        print(__doc__, file=sys.stderr)
        return 2
    fullname = options.get("--fullname", FULLNAME)
    if mode == "cluster":
        if "--namespace" not in options:
            print(__doc__, file=sys.stderr)
            return 2
        return cluster(options["--namespace"], fullname)
    found = rendered(sys.stdin.read(), fullname)
    if not found:
        print("chart_restricted FAILED: the render holds no pod, so this proves nothing", file=sys.stderr)
        return 1
    v2 = mode == "restricted-v2"
    failures = judge(found, v2, EXCEPTIONS, V2_CHECKS if v2 else CHECKS, NODE_PATH_EXCEPTIONS)
    if "--base" in options:
        base = at_base(options["--base"])
        failures += grown(base, EXCEPTIONS) + grown(base, NODE_PATH_EXCEPTIONS, "NODE_PATH_EXCEPTIONS")
    for failure in failures:
        print(f"chart_restricted FAILED ({mode}): {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
