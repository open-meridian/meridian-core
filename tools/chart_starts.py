#!/usr/bin/env python3
"""Each database start the chart renders, run in its image as the user its
pod runs it as (the database's pods run as database.runAsUser, 70).

chart-check feeds this renders. For each container whose start is one of the
chart's (a script from a ConfigMap the pod mounts, or a command that ends by
exec'ing the image's entrypoint), what the start does before its work begins
-- the script between its chart-check marks, or the command before the exec
-- is run in the container's image, as the container's runAsUser (else the
pod's, else the image's own), in the pod's fsGroup, with the container's
capabilities (drop, add) and escalation (no-new-privileges where
allowPrivilegeEscalation is false), and each volume the container mounts laid
out as the kubelet lays it out:

  emptyDir                 root's, mode 2777 in the pod's group (0777 without one)
  persistentVolumeClaim    root's, mode 2775 in the pod's group (a volume the
                           kubelet has given the group)
  configMap, secret        each key the render holds, root's, in the pod's
                           group, at the volume's defaultMode (0644)

and nothing else made for it: a directory the start makes outside what its
pod mounts is made in the image as its user finds it (/run is root's 0755 in
both database images). A start that stops before its mark is red, with what
it said. Fed a render where a component's runAsUser is 0, it runs that
component's starts as root, as the published chart ran them.

With --root-kept, each pod named (by its name after the fullname, a glob)
must be in the renders and run as root as the published chart ran it: its
pod's runAsUser 0, and runAsNonRoot true on neither the pod nor a container
that names no user of its own.

With --private-keys, each key (a file named *.key) a start leaves on an
emptyDir it mounts must be in a directory open to no group or other user,
owned by the user it reached its mark as (root may hand it to the user it
steps down to): a volume's own root is in the pod's group, mode 2777. Red
where no start left a key at all.

Usage:  helm template ... | python3 tools/chart_starts.py [--fullname NAME] [--expect WHAT]... [--root-kept POD]...
                [--private-keys]
        python3 tools/chart_starts.py --self-test
        --expect  each start that must be among those run: a script's name
                  (database.sh) or `entrypoint`; red if any was not
Exit:   0 every start ran to its mark, 1 one did not (said), 2 asked wrongly
Standard library only; runs docker.
"""

from __future__ import annotations

import fnmatch
import io
import json
import os
import pathlib
import subprocess
import sys
import tarfile
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from chart_restricted import FULLNAME, RENDER_ENDS, containers, load, pods  # noqa: E402

BEGINS = "# chart-check: the start runs as its pod's user from here (tools/chart_starts.py)"
ENDS = "# chart-check: the start runs as its pod's user to here (tools/chart_starts.py)"
ENTRYPOINT = 'exec docker-entrypoint.sh "$@"'
RAN = "chart_starts: ran to its mark"
KEY = "chart_starts: key "


def preamble(script: str) -> str | None:
    """A script's start: from its BEGINS line (else its top) to its ENDS
    line, or None where it has no ENDS line."""
    lines = script.splitlines()
    if ENDS not in lines:
        return None
    end = lines.index(ENDS)
    begin = lines.index(BEGINS) + 1 if BEGINS in lines[:end] else 0
    return "\n".join(lines[begin:end])


def start_of(container: dict, mounts: dict, maps: dict) -> tuple[str, str, str | None] | None:
    """(what, shell text, the script's path or None) for a container whose
    start this runs."""
    command = container.get("command") or []
    if len(command) == 2 and command[0] in ("/bin/sh", "sh"):
        path = pathlib.PurePosixPath(command[1])
        held = mounts.get(str(path.parent))
        if held is None or "configMap" not in held:
            return None
        key = path.name
        for item in held["configMap"].get("items") or []:
            if item.get("path") == path.name:
                key = item.get("key")
        text = (maps.get(held["configMap"].get("name")) or {}).get(key)
        body = preamble(text) if isinstance(text, str) else None
        return (path.name, body, str(path)) if body is not None else None
    if len(command) >= 3 and command[:2] in (["/bin/sh", "-c"], ["sh", "-c"]) and ENTRYPOINT in command[2]:
        # An && chain: a step that fails ends it, as it ends the pod's.
        return ("entrypoint", command[2].split(ENTRYPOINT)[0] + "true || exit 1", None)
    return None


def entry(name: str, mode: int, gid: int, data: bytes | None = None) -> tuple[tarfile.TarInfo, bytes | None]:
    info = tarfile.TarInfo(name.lstrip("/"))
    info.uid, info.gid, info.mode = 0, gid, mode
    if data is None:
        info.type = tarfile.DIRTYPE
    else:
        info.size = len(data)
    return info, data


def laid_out(container: dict, volumes: dict, group: int | None, maps: dict, secrets: dict) -> list:
    """Each volume the container mounts, as the kubelet lays it out."""
    gid = group if group is not None else 0
    out = []
    for mount in container.get("volumeMounts") or []:
        at, volume = mount["mountPath"], volumes.get(mount.get("name")) or {}
        if "emptyDir" in volume:
            out.append(entry(at, 0o2777 if group is not None else 0o777, gid))
        elif "persistentVolumeClaim" in volume:
            out.append(entry(at, 0o2775 if group is not None else 0o755, gid))
        elif "configMap" in volume or "secret" in volume:
            kind = "configMap" if "configMap" in volume else "secret"
            source = volume[kind]
            held = (maps if kind == "configMap" else secrets).get(source.get("name") or source.get("secretName")) or {}
            mode = source.get("defaultMode", 0o644)
            out.append(entry(at, 0o755, gid))
            items = source.get("items") or [{"key": k, "path": k} for k in held]
            for item in items:
                value = held.get(item["key"], "")
                out.append(entry(f"{at}/{item['path']}", item.get("mode", mode), gid,
                                 value.encode() if isinstance(value, str) else b"x"))
        else:
            out.append(entry(at, 0o755, gid))
    return out


def hardening(sc: dict) -> list[str]:
    """docker's flags for a container's capabilities and escalation."""
    caps = sc.get("capabilities") or {}
    flags = [f"--cap-drop={c}" for c in caps.get("drop") or []] + [f"--cap-add={c}" for c in caps.get("add") or []]
    if sc.get("allowPrivilegeEscalation") is False:
        flags.append("--security-opt=no-new-privileges")
    return flags


def keys_said(dirs: list[str]) -> str:
    """Shell that says, for each key file under the emptyDirs, its
    directory's mode and owner and the user saying it: run at the mark."""
    if not dirs:
        return ""
    listed = " ".join(f"'{d}'" for d in dirs)
    return (f"for d in {listed}; do find \"$d\" -type f -name '*.key' 2>/dev/null; done | while IFS= read -r k; do "
            f"echo \"{KEY}$k $(stat -c '%a %u' \"$(dirname \"$k\")\") $(id -u)\"; done\n")


def private(said: str) -> tuple[int, list[str]]:
    """The keys a start said it left, and each whose directory another user
    or the group may open, or which the user at the mark does not own."""
    found, open_ = 0, []
    for line in said.splitlines():
        if not line.startswith(KEY):
            continue
        try:
            key, mode, owner, me = line[len(KEY):].rsplit(" ", 3)
        except ValueError:
            continue
        found += 1
        if int(mode, 8) & 0o077 or (owner != me and me != "0"):
            open_.append(f"{key}'s directory is mode {mode}, owner {owner}, read as uid {me}")
    return found, open_


def run(image: str, user, group, env: dict, text: str, path: str | None, files: list,
        flags: list | None = None, empty: list | None = None) -> tuple[bool, str]:
    """The start's text run in the image as the user, the files laid out
    first: whether it reached its mark, and what it said. A script's start
    is written over the script, and run by its path as the pod runs it, so
    a start that runs its script again (as root, stepping down) runs it.
    At the mark it says where each key it left on an emptyDir is."""
    body = f"set -eu\n{text}\n{keys_said(empty or [])}echo '{RAN}'\n"
    if path is not None:
        at = path.lstrip("/")
        files = [(i, d) for i, d in files if i.name != at]
        files.append(entry(path, 0o644, 0, body.encode()))
    made = io.BytesIO()
    with tarfile.open(fileobj=made, mode="w") as tar:
        for info, data in files:
            tar.addfile(info, io.BytesIO(data) if data is not None else None)
    create = ["docker", "create", "--entrypoint", "/bin/sh", *(flags or [])]
    if user is not None:
        create += ["--user", str(user)]
    if group is not None:
        create += ["--group-add", str(group)]
    for name, value in env.items():
        create += ["--env", f"{name}={value}"]
    created = subprocess.run(create + [image] + ([path] if path is not None else ["-c", body]), capture_output=True,
                             text=True)
    if created.returncode != 0:
        return False, f"docker create: {created.stderr.strip()}"
    cid = created.stdout.strip().splitlines()[-1]
    try:
        copied = subprocess.run(["docker", "cp", "-", f"{cid}:/"], input=made.getvalue(), capture_output=True)
        if copied.returncode != 0:
            return False, f"docker cp: {copied.stderr.decode(errors='replace').strip()}"
        ran = subprocess.run(["docker", "start", "--attach", cid], capture_output=True, text=True)
        said = (ran.stdout + ran.stderr).strip()
        return ran.returncode == 0 and ran.stdout.strip().endswith(RAN), said
    finally:
        subprocess.run(["docker", "rm", "--force", cid], capture_output=True)


def starts(text: str, fullname: str) -> list[tuple]:
    """(where, what, image, user, group, env, shell text, path, files) for each
    start in the renders, once each."""
    found, seen = [], set()
    for part in RENDER_ENDS.split(text):
        docs = load(part)
        maps = {(d.get("metadata") or {}).get("name"): d.get("data") or {}
                for d in docs if isinstance(d, dict) and d.get("kind") == "ConfigMap"}
        secrets = {(d.get("metadata") or {}).get("name"): {**(d.get("data") or {}), **(d.get("stringData") or {})}
                   for d in docs if isinstance(d, dict) and d.get("kind") == "Secret"}
        for name, spec in pods(docs, fullname):
            pod = spec.get("securityContext") or {}
            volumes = {v.get("name"): v for v in spec.get("volumes") or []}
            for container in containers(spec):
                mounts = {m["mountPath"]: volumes.get(m.get("name")) or {} for m in container.get("volumeMounts") or []}
                start = start_of(container, mounts, maps)
                if start is None:
                    continue
                sc = container.get("securityContext") or {}
                user = sc.get("runAsUser", pod.get("runAsUser"))
                group = pod.get("fsGroup")
                env = {e["name"]: e["value"] for e in container.get("env") or [] if "value" in e}
                files = laid_out(container, volumes, group, maps, secrets)
                empty = [m["mountPath"] for m in container.get("volumeMounts") or []
                         if "emptyDir" in (volumes.get(m.get("name")) or {})]
                key = (container.get("image"), user, group, start[1], repr(sorted(env.items())), repr(hardening(sc)),
                       repr([(i.name, i.mode, i.gid) for i, _ in files]))
                if key in seen:
                    continue
                seen.add(key)
                found.append((f"{name}/{container.get('name')}", start[0], container.get("image"), user, group, env,
                              start[1], start[2], files, hardening(sc), empty))
    return found


def root_kept(text: str, fullname: str, named: list[str]) -> list[str]:
    """Each pod named that does not run as root as the published chart ran
    it (the module's --root-kept)."""
    out = []
    for pattern in named:
        matched = [(n, s) for part in RENDER_ENDS.split(text) for n, s in pods(load(part), fullname)
                   if fnmatch.fnmatchcase(n, pattern)]
        if not matched:
            out.append(f"no pod {pattern} was rendered, so this proves nothing for it")
        for name, spec in matched:
            pod = spec.get("securityContext") or {}
            if pod.get("runAsUser") != 0:
                out.append(f"{name}: the pod's runAsUser is {pod.get('runAsUser')}, not 0")
            if pod.get("runAsNonRoot") is True:
                out.append(f"{name}: the pod is held to runAsNonRoot")
            for c in containers(spec):
                sc = c.get("securityContext") or {}
                if "runAsUser" not in sc and sc.get("runAsNonRoot") is True:
                    out.append(f"{name}: container {c.get('name')} is held to runAsNonRoot")
    return out


def limited(line: str) -> bool:
    """Whether a line of database.sh that calls Patroni's API, curl or psql
    gives the call a time limit: `api` its seconds first, curl --max-time,
    psql under `timeout`. The definition of `api` itself calls nothing."""
    line = line.strip()
    if line == "api() {":
        return True
    if "curl " in line:
        return '--max-time "$within"' in line
    if "psql " in line:
        return 'timeout "$pass" psql ' in line
    return all(part.split()[:1] in (['"$pass"'], ['"$act"'])
               for part in (" " + line).split(" api ")[1:])


def looped(text: str, name: str, passes: list[dict], answers: dict | None = None) -> list[str]:
    """database.sh's loop for a setting read only at start, run by sh over
    `passes`: at each, what Patroni's /cluster lists (`members`), what this
    member's server says is pending (`here`) and runs on (`runs`), and the
    settings Patroni holds (`held`). Patroni's API and the server are stood
    in for; `answers` gives curl's exit for an act (restart, switchover,
    reload), 0 otherwise. What it said and asked, a line each: its own
    `database.sh: ...`, and `asked <act> <body>`."""
    loop = "        decide='\n" + text.split("        decide='\n", 1)[1].split("\n        exit 0\n", 1)[0]
    stand_ins = r"""
at=0
sleep() { at=$((at + 1)); [ -f "$DIR/$at.members" ]; }
asked() { case "$1" in *count*) cat "$DIR/$at.here";; *) cat "$DIR/$at.runs";; esac; }
api() {
  path=$2
  shift 2
  case "$path" in
  config) cat "$DIR/$at.held";;
  cluster) cat "$DIR/$at.members";;
  *) body=""; while [ $# -gt 0 ]; do if [ "$1" = --data ]; then body=$2; fi; shift; done
     echo "asked $path $body"; return "$(cat "$DIR/$path.answer" 2>/dev/null || echo 0)";;
  esac
}
pass=10
act=600
"""
    with tempfile.TemporaryDirectory() as tmp:
        for at, given in enumerate(passes, 1):
            for kind, default in (("members", []), ("here", "0"), ("runs", ""), ("held", "")):
                value = given.get(kind, default)
                pathlib.Path(tmp, f"{at}.{kind}").write_text(
                    json.dumps({"members": value}) if kind == "members" else
                    "\n".join(value.split()) + "\n" if kind == "runs" else str(value))
        for act, answer in (answers or {}).items():
            pathlib.Path(tmp, f"{act}.answer").write_text(str(answer))
        ran = subprocess.run(["sh", "-eu", "-c", stand_ins + loop], text=True, capture_output=True,
                             env={"PATH": os.environ["PATH"], "DIR": tmp, "PATRONI_NAME": name,
                                  "PATRONI_RESTAPI_PASSWORD": "not-a-password"})
    return [line for line in (ran.stdout + ran.stderr).splitlines() if line.strip()]


def self_test() -> int:
    wrong = []

    def expect(name: str, held: bool):
        if not held:
            wrong.append(name)

    script = f"#!/bin/sh\nset -eu\nearly\n{BEGINS}\nmkdir -p /run/x\n{ENDS}\nlater\n"
    expect("a script's start is between its marks", preamble(script) == "mkdir -p /run/x")
    expect("a script without BEGINS starts at its top",
           preamble(script.replace(BEGINS + "\n", "")) == "#!/bin/sh\nset -eu\nearly\nmkdir -p /run/x")
    expect("a script without ENDS is not a start", preamble("#!/bin/sh\nmkdir /run/x\n") is None)
    maps = {"m": {"go.sh": script}}
    mounts = {"/etc/s": {"name": "s", "configMap": {"name": "m"}}}
    expect("a script from a mounted ConfigMap is a start",
           start_of({"command": ["/bin/sh", "/etc/s/go.sh"]}, mounts, maps) == ("go.sh", "mkdir -p /run/x", "/etc/s/go.sh"))
    expect("by its item's key",
           start_of({"command": ["sh", "/etc/s/run.sh"]},
                    {"/etc/s": {"configMap": {"name": "m", "items": [{"key": "go.sh", "path": "run.sh"}]}}},
                    maps) == ("run.sh", "mkdir -p /run/x", "/etc/s/run.sh"))
    expect("a script not mounted from a ConfigMap is not", start_of({"command": ["/bin/sh", "/x/go.sh"]}, mounts, maps)
           is None)
    expect("a command exec'ing the entrypoint is a start, up to the exec",
           start_of({"command": ["/bin/sh", "-c", f"mkdir -p /run/y && {ENTRYPOINT}", "--"]}, {}, {})
           == ("entrypoint", "mkdir -p /run/y && true || exit 1", None))
    expect("any other command is not", start_of({"command": ["postgres"]}, {}, {}) is None)
    volumes = {"e": {"name": "e", "emptyDir": {}}, "c": {"name": "c", "persistentVolumeClaim": {"claimName": "x"}},
               "s": {"name": "s", "secret": {"secretName": "t", "defaultMode": 0o440}},
               "m": {"name": "m", "configMap": {"name": "m", "items": [{"key": "go.sh", "path": "go.sh"}]}}}
    laid = laid_out({"volumeMounts": [{"name": "e", "mountPath": "/run/e"}, {"name": "c", "mountPath": "/d"},
                                      {"name": "s", "mountPath": "/etc/t"}, {"name": "m", "mountPath": "/etc/m"}]},
                    volumes, 10001, maps, {"t": {"tls.key": "k"}})
    expect("each volume laid out as the kubelet does",
           [(i.name, oct(i.mode), i.gid, i.isdir()) for i, _ in laid] == [
               ("run/e", "0o2777", 10001, True), ("d", "0o2775", 10001, True), ("etc/t", "0o755", 10001, True),
               ("etc/t/tls.key", "0o440", 10001, False), ("etc/m", "0o755", 10001, True),
               ("etc/m/go.sh", "0o644", 10001, False)])
    expect("an emptyDir without a group is 0777", oct(laid_out(
        {"volumeMounts": [{"name": "e", "mountPath": "/run/e"}]}, volumes, None, {}, {})[0][0].mode) == "0o777")
    pod = (f"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: m\ndata:\n  go.sh: |\n"
           + "".join(f"    {line}\n" for line in script.splitlines())
           + "---\napiVersion: v1\nkind: Pod\nmetadata:\n  name: f-db\nspec:\n  securityContext:\n    runAsUser: 70\n"
           "    fsGroup: 10001\n  containers:\n    - name: c\n      image: i\n      command: [\"/bin/sh\", \"/etc/m/go.sh\"]\n"
           "      env:\n        - name: A\n          value: b\n      volumeMounts:\n        - name: m\n"
           "          mountPath: /etc/m\n  volumes:\n    - name: m\n      configMap:\n        name: m\n")
    found = starts(f"{pod}---\n# chart-check: a render ends\n{pod}", "f")
    expect("a container's hardening is docker's", hardening({"allowPrivilegeEscalation": False, "capabilities": {
        "drop": ["ALL"], "add": ["CHOWN"]}}) == ["--cap-drop=ALL", "--cap-add=CHOWN", "--security-opt=no-new-privileges"])
    expect("a non-root pod is not root kept", any("db" in f for f in root_kept(pod, "f", ["db"])))
    rooted = pod.replace("runAsUser: 70", "runAsUser: 0")
    expect("a root pod is", root_kept(rooted, "f", ["db"]) == [])
    expect("not with runAsNonRoot on a container naming no user", root_kept(rooted.replace(
        "      image: i\n", "      image: i\n      securityContext:\n        runAsNonRoot: true\n"), "f", ["db"]) != [])
    expect("a pod named and not rendered is red", root_kept(rooted, "f", ["nothing"]) != [])
    expect("a start read from a render, once though two renders hold it",
           [(w, s, i, u, g, e, t, p) for w, s, i, u, g, e, t, p, _, _, _ in found]
           == [("db/c", "go.sh", "i", 70, 10001, {"A": "b"}, "mkdir -p /run/x", "/etc/m/go.sh")])

    expect("a key in a directory its user alone opens is private",
           private(f"{KEY}/run/t/s/tls.key 700 70 70\nother") == (1, []))
    expect("so is one whose directory kept the volume's setgid bit", private(f"{KEY}/run/t/s/tls.key 2700 70 70") == (1, []))
    expect("a key on the volume's own root, 2777, is not", private(f"{KEY}/run/t/tls.key 2777 0 70")[1] != [])
    expect("nor one in a directory the group may open", private(f"{KEY}/run/t/s/tls.key 750 70 70")[1] != [])
    expect("nor one in another user's directory", private(f"{KEY}/run/t/s/tls.key 700 0 70")[1] != [])
    expect("root may hand it to the user it steps down to", private(f"{KEY}/run/t/s/tls.key 700 70 0") == (1, []))
    expect("a start said no key", private("chart_starts: ran to its mark") == (0, []))
    expect("the keys are listed at the mark, under each emptyDir", "for d in '/run/t'" in keys_said(["/run/t"])
           and keys_said([]) == "")

    # database.sh's `decide`: what a member does for a setting read only at
    # start, from Patroni's view of the cluster, what its own server says is
    # pending, and what that server runs on against the chart's.
    text = (pathlib.Path(__file__).resolve().parent.parent / "deploy/chart/files/database.sh").read_text()
    decide = text.split("decide='\n", 1)[1].split("\n'\n", 1)[0]
    chart = json.dumps({"postgresql": {"parameters": {"max_connections": 107, "max_locks_per_transaction": 256}}})
    leader = {"name": "d-0", "role": "leader", "state": "running"}
    standby = {"name": "d-1", "role": "sync_standby", "state": "streaming"}

    def decided(members: list, pending: str, runs: str, me: str = "d-0", held: str = chart) -> str:
        return subprocess.run([sys.executable, "-c", decide, me, pending, runs, held], text=True,
                              input=json.dumps({"members": members}), capture_output=True).stdout.strip()
    old = "max_connections=303 max_locks_per_transaction=512 "
    low = "max_connections=107 max_locks_per_transaction=256 "
    high = json.dumps({"postgresql": {"parameters": {"max_connections": 303, "max_locks_per_transaction": 512}}})
    # A difference Patroni and Postgres say nothing of is this member's own
    # knowledge: it restarts and hands over nothing, and asks Patroni to look
    # again (PR CI 52164723681).
    expect("a lone leader running on another start-only setting than the cluster holds, nothing pending, asks "
           "Patroni to look again", decided([leader], "0", old) == "reload")
    expect("one of the two is enough", decided([leader], "0", "max_connections=107 max_locks_per_transaction=512 ")
           == "reload")
    expect("a leader beside a standby hands nothing over for it", decided([leader, standby], "0", old) == "reload")
    roll = [dict(leader, pending_restart=True), {"name": "d-1", "role": "replica", "state": ""},
            {"name": "d-2", "role": "quorum_standby", "state": "streaming"}]
    expect("a standby silently on another value, a member down and the leader pending, restarts nothing",
           decided(roll, "0", old, me="d-2") == "reload")
    silent = [leader, standby, {"name": "d-2", "role": "quorum_standby", "state": "streaming"}]
    expect("two silent members both ask Patroni to look again and nobody restarts",
           [decided(silent, "0", old, me=me) for me in ("d-0", "d-1", "d-2")] == ["reload"] * 3)
    expect("a server running on what the cluster holds is left alone", decided([leader], "0", low) == "none")
    expect("so is one that does not answer", decided([leader], "0", "") == "none")
    expect("a member Patroni does not list is left alone", decided([standby], "0", old) == "none")
    # What only Postgres says is pending, as before: asked whatever Patroni holds.
    expect("what only Postgres says is pending is restarted for whatever Patroni holds, differing or not",
           [decided([leader], "2", runs) for runs in (old, low, "")] == ["restart-whatever"] * 3
           and [decided([leader, standby], "2", runs, held=held) for runs, held in ((low, chart), (low, high))]
           == ["switchover-whatever"] * 2)
    # Unchanged by what the server runs on: a member Patroni says is pending
    # decides as it did, whichever way its server differs or not.
    pending = [dict(leader, pending_restart=True), dict(standby, pending_restart=True)]
    expect("what Patroni says is pending is asked of it as before",
           decided([dict(leader, pending_restart=True)], "0", old) == "restart")
    expect("a leader Patroni says is pending waits for its pending standby, differing or not",
           decided(pending, "0", old).startswith("wait: the leader, after each standby")
           and decided(pending, "0", old) == decided(pending, "0", low))
    expect("and hands over as Patroni's own pending, never whatever",
           decided([dict(leader, pending_restart=True), standby], "0", old) == "switchover")
    # A handover goes only where every other member runs, not where one
    # does: with a member down, the leader stepping down for its restart
    # would be the second (the review of PR 274, F1).
    third = {"name": "d-2", "role": "quorum_standby", "state": "streaming"}
    expect("a leader hands over only where every other member runs, not where one of them does",
           decided([dict(leader, pending_restart=True), standby, dict(third, state="")], "0", low, held=high)
           == "wait: the leader, to hand over once every other member runs: d-2 ()"
           and decided([dict(leader, pending_restart=True), standby, dict(third, state="starting")], "2", low,
                       held=high).startswith("wait: the leader, to hand over once every other member runs")
           and decided([dict(leader), standby, dict(third, state="stopped")], "2", low, held=high)
           .startswith("wait: the leader, to hand over once every other member runs"))
    expect("and hands over where they all do",
           decided([dict(leader, pending_restart=True), standby, third], "0", low, held=high) == "switchover")
    replica = {"name": "d-1", "role": "replica", "state": "streaming", "tags": {"nofailover": True, "nosync": True}}
    expect("a leader beside a read replica alone still restarts in place, the replica running or not",
           [decided([dict(leader, pending_restart=True), dict(replica, state=state)], "0", old)
            for state in ("streaming", "")] == ["restart"] * 2)
    # Patroni's settings not answered, or holding no parameters: nothing is
    # compared and the member still decides.
    for held in ("", "{}", '{"postgresql": null}', '{"postgresql": {"parameters": null}}', "[]"):
        expect(f"with Patroni's settings {held or 'not answered'} a silent member is left alone and a pending one "
               "still restarts", decided([leader], "0", old, held=held) == "none"
               and decided([dict(leader, pending_restart=True)], "0", old, held=held) == "restart")
    expect("the loop gives `decide` what the server runs on and the settings Patroni holds now",
           'held=$(api "$pass" config 2>/dev/null || true)' in text and '"${here:-0}" "${runs}" "${held}"' in text)
    expect("and asks Patroni to look again as it asks it to restart, by its password",
           'api "$pass" reload -o /dev/null -u "patroni:${PATRONI_RESTAPI_PASSWORD}" -X POST' in text)
    # No call of the loop without a time limit of its own: one that never
    # answered held the loop, which then said and did nothing.
    calls = [line.strip() for line in text.splitlines() if not line.lstrip().startswith("#")
             and (" api " in f" {line.strip()}" or "psql " in line or "curl " in line)]
    expect("every call to Patroni's API and to the server is given a time limit: "
           + "; ".join(c for c in calls if not limited(c)), calls and all(limited(c) for c in calls))

    # A lowered setting (consensus 1227v, point 2). A standby cannot run
    # below its primary, so no handover applies a lowering: the leader
    # restarts first, in place. What each member runs on, with whether its
    # server receives from the leader, against the settings Patroni holds;
    # and of the others, why Patroni says each is pending (GET /cluster
    # gives the old and the new value of each setting, 4.0.6).
    def why(**settings) -> dict:
        return {"pending_restart": True, "pending_restart_reason": {
            name: {"old_value": str(was), "new_value": str(now)} for name, (was, now) in settings.items()}}
    down = why(max_connections=(303, 107), max_locks_per_transaction=(512, 256))
    up = why(max_connections=(107, 303), max_locks_per_transaction=(256, 512))
    receiving = "receiving=streaming "
    d0, d1, d2 = leader, dict(third, name="d-1"), third
    replica = dict(replica)

    def each(members: list, runs: dict, held: str) -> list[str]:
        return [decided(members, "0", runs[m["name"]], me=m["name"], held=held) for m in members]
    waits_leader = "wait: a standby running above what the cluster holds, until the leader has restarted: d-0 (running)"
    after_named = "wait: a standby, after the standbys named before it"
    for shape, standbys in (("ha", [d1, d2]), ("tolerant with a read replica", [replica])):
        last = standbys[-1]["name"]
        # Rule 1, raised only: as before.
        runs = dict.fromkeys(("d-0", "d-1", "d-2"), low + receiving)
        said = each([dict(d0, **up)] + [dict(m, **up) for m in standbys], runs, high)
        expect(f"{shape}, raised: the standbys first, the lowest name first, the leader after them: {said}",
               said[1] == "restart" and said[0].startswith("wait: the leader, after each standby still pending")
               and said[2:] == [after_named] * (len(standbys) - 1))
        said = each([dict(d0, **up)] + standbys, dict(runs, **{m["name"]: old + receiving for m in standbys}), high)
        expect(f"{shape}, raised: the leader last, by handover, or in place beside a read replica alone: {said}",
               said == (["switchover"] if shape == "ha" else ["restart"]) + ["none"] * len(standbys))
        # Rule 2, lowered only: the leader first, in place, its standbys pending or not.
        runs = dict.fromkeys(("d-0", "d-1", "d-2"), old + receiving)
        said = each([dict(d0, **down)] + [dict(m, **down) for m in standbys], runs, chart)
        expect(f"{shape}, lowered: the leader restarts in place first and every standby waits for it: {said}",
               said == ["restart"] + [waits_leader] * len(standbys))
        expect(f"{shape}, lowered: where only Postgres says so the leader is still restarted in place, never handed "
               "over", decided([d0] + [dict(m, **down) for m in standbys], "2", old, held=chart)
               == "restart-whatever")
        said = decided([dict(d0, **down)] + [dict(m, **down, state="") if m["name"] == last else dict(m, **down)
                                             for m in standbys], "0", old, held=chart)
        expect(f"{shape}, lowered: the leader restarts only while every other member runs: {said}",
               said == f"wait: the leader, to restart in place for a lowered setting once every other member runs: "
               f"{last} ()")
        # Rule 3: then the standbys, by their order, each once its server receives from the leader again.
        said = each([d0] + [dict(m, **down) for m in standbys], dict(runs, **{"d-0": low}), chart)
        expect(f"{shape}, lowered: the leader restarted, the standbys restart by their order: {said}",
               said == ["none", "restart-lowered"] + [after_named] * (len(standbys) - 1))
        for silent in (old, old + "receiving=startup ", old + "receiving=waiting "):
            said = decided([d0] + [dict(m, **down) for m in standbys], "0", silent, me="d-1", held=chart)
            expect(f"{shape}, lowered: a standby whose server does not yet receive from the restarted leader "
                   f"waits: {said}", said == "wait: a standby running above what the cluster holds, until its "
                   "server receives from the leader that restarted")
        said = decided([d0] + [dict(m, **down) for m in standbys], "0", "", me="d-1", held=chart)
        expect(f"{shape}, lowered: a standby whose server does not answer is known by Patroni's reason and waits: "
               f"{said}", said.startswith("wait: a standby running above what the cluster holds, until its server"))
        said = decided([dict(m, **down) for m in standbys], "0", old + receiving, me="d-1", held=chart)
        expect(f"{shape}, lowered: with no leader listed a standby restarts nothing: {said}",
               said == "wait: a standby running above what the cluster holds, with no leader listed")
        # Rule 4, one raised and one lowered: the raise first by rule 1.
        mixed = json.dumps({"postgresql": {"parameters": {"max_connections": 400, "max_locks_per_transaction": 256}}})
        both = why(max_connections=(303, 400), max_locks_per_transaction=(512, 256))
        locks = why(max_locks_per_transaction=(512, 256))
        raised = "max_connections=400 max_locks_per_transaction=512 " + receiving
        said = each([dict(d0, **both)] + [dict(m, **both) for m in standbys], runs, mixed)
        expect(f"{shape}, one raised and one lowered: the standbys first, never the leader: {said}",
               said[1] == "restart" and said[0].startswith("wait: the leader, after each standby still pending")
               and said[2:] == [after_named] * (len(standbys) - 1))
        if shape == "ha":
            said = each([dict(d0, **both), dict(d1, **locks), dict(d2, **both)], dict(runs, **{"d-1": raised}), mixed)
            expect("ha, one raised and one lowered: a standby that took the raise and is pending for the lowering "
                   f"alone holds up neither the next standby nor, later, the leader: {said}",
                   said == ["wait: the leader, after each standby still pending its own: d-2 (streaming)",
                            waits_leader, "restart"])
        said = each([dict(d0, **both)] + [dict(m, **locks) for m in standbys],
                    dict(runs, **{m["name"]: raised for m in standbys}), mixed)
        expect(f"{shape}, one raised and one lowered: the leader then hands over for the raise, or restarts in "
               f"place beside a read replica alone, the standbys waiting for the lowering: {said}",
               said == (["switchover"] if shape == "ha" else ["restart"]) + [waits_leader] * len(standbys))
        if shape == "ha":
            # After the handover d-1 leads: everything raised, every member above on the locks.
            led = [dict(d0, role="quorum_standby", state="streaming", **locks), dict(d1, role="leader",
                                                                                     state="running", **locks),
                   dict(d2, **locks)]
            said = each(led, dict.fromkeys(("d-0", "d-1", "d-2"), raised), mixed)
            expect(f"ha, one raised and one lowered: after the handover the lowering goes by rules 2 and 3: {said}",
                   said == [waits_leader.replace("d-0", "d-1"), "restart", waits_leader.replace("d-0", "d-1")])
            said = decided([dict(d0, role="quorum_standby", state="streaming", **both), dict(d1, role="leader",
                           state="running", **locks), dict(d2, **locks)], "0", raised, me="d-1", held=mixed)
            expect(f"never the leader first while anything is raised: a leader above only, beside a standby still "
                   f"pending a raise, waits for it: {said}",
                   said == "wait: the leader, after each standby still pending its own: d-0 (streaming)")
        # Why a standby is pending not told (a Patroni that gives no reason): as before, the leader waits.
        said = decided([dict(d0, **down)] + [dict(m, pending_restart=True) for m in standbys], "0", old, held=chart)
        expect(f"{shape}: a leader waits for a standby whose reason it is not told: {said}",
               said.startswith("wait: the leader, after each standby still pending its own"))
    # Rule 3's last part, in the loop: a standby still above after its
    # restart is not restarted again until it has seen the leader pending anew.
    led = lambda leader_pending: {  # noqa: E731
        "members": [dict(d0, **(down if leader_pending else {})), dict(d1, **down), d2], "runs": old + receiving,
        "held": chart}
    said = looped(text, "d-1", [led(True), led(False), led(False), led(False), led(True), led(False), led(False)])
    expect(f"a standby still above after its restart for a lowered setting is restarted again only once it has "
           f"seen the leader pending anew, and says so once: {said}",
           [line for line in said if line.startswith("asked")] == ['asked restart {"restart_pending": true}'] * 2
           and sum("still runs above what the cluster holds after its restart" in line for line in said) == 2
           and sum(waits_leader in line for line in said) == 2)
    gone = dict(led(False), members=[dict(d1, **down), d2])
    said = looped(text, "d-1", [led(False), gone, led(False)])
    expect(f"a pass with no leader listed is not the leader seen pending: {said}",
           [line for line in said if line.startswith("asked")] == ['asked restart {"restart_pending": true}'])
    runs_low = dict(led(False), members=[d0, d1, d2], runs=low + receiving)
    said = looped(text, "d-1", [led(False), runs_low, led(False)])
    expect(f"one that came back on what the cluster holds is restarted for the next lowering as for the first: "
           f"{said}", [line for line in said if line.startswith("asked")]
           == ['asked restart {"restart_pending": true}'] * 2)
    expect("the loop asks the server whether it receives from the leader, with what it runs on",
           "select 'receiving=' || status from pg_stat_wal_receiver" in text)
    # The loop itself, over what it is told at each pass.
    alone = {"members": [leader], "here": "2", "runs": low, "held": chart}
    said = looped(text, "d-0", [alone] * 4)
    expect("what only Postgres says is pending is asked once, and where Postgres still says so after, that is "
           f"said once and nothing asked again: {said}",
           said == ['asked restart {}', "database.sh: restarted for a setting read only at start",
                    "database.sh: this server's Postgres still says a setting read only at start is pending, after "
                    "the restart or handover asked for it once; not asked again"])
    said = looped(text, "d-0", [alone] * 3, {"restart": 28})
    expect(f"a restart Patroni did not answer in time is taken as asked, never asked again: {said}",
           [line for line in said if line.startswith("asked")] == ["asked restart {}"]
           and any("did not answer the restart" in line for line in said))

    for name in wrong:
        print(f"chart_starts self-test FAILED: {name}", file=sys.stderr)
    if not wrong:
        print("chart_starts: self-test OK")
    return 1 if wrong else 0


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        return self_test()
    keys = "--private-keys" in argv
    argv = [a for a in argv if a != "--private-keys"]
    if len(argv) % 2 or any(flag not in ("--fullname", "--expect", "--root-kept") for flag in argv[::2]):
        print(__doc__, file=sys.stderr)
        return 2
    fullname = dict(zip(argv[::2], argv[1::2])).get("--fullname", FULLNAME)
    expected = {value for flag, value in zip(argv[::2], argv[1::2]) if flag == "--expect"}
    kept = [value for flag, value in zip(argv[::2], argv[1::2]) if flag == "--root-kept"]
    text_in = sys.stdin.read()
    # Asked for pods kept root, it judges those alone: the starts are run
    # where it is fed renders without --root-kept.
    found = [] if kept else starts(text_in, fullname)
    failures = [f"no start {what} was rendered, so this proves nothing for it"
                for what in sorted(expected - {what for _, what, *_ in found})]
    left = 0
    for where, what, image, user, group, env, text, path, files, flags, empty in found:
        ok, said = run(image, user, group, env, text, path, files, flags, empty)
        as_who = f"uid {user}" if user is not None else "its image's user"
        if keys and ok:
            n, open_ = private(said)
            left += n
            failures += [f"{where} ({what}) in {image} as {as_who}: {o}" for o in open_]
        if ok:
            print(f"chart_starts: {where} ({what}) in {image} as {as_who}: ran to its mark")
        else:
            last = said.splitlines()[-3:] if said else ["(said nothing)"]
            failures.append(f"{where} ({what}) in {image} as {as_who}, group {group}, stopped before its mark: "
                            + " | ".join(last))
    if keys and found and not left:
        failures.append("no start left a key on an emptyDir, so --private-keys proves nothing")
    failures += [f"root kept: {f}" for f in root_kept(text_in, fullname, kept)]
    for failure in failures:
        print(f"chart_starts FAILED: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
