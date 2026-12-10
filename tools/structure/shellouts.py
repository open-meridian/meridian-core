"""S9: each kubectl and helm call names its kind."""

from __future__ import annotations

import re
from pathlib import Path

from .common import TRAILER, matches, text_of, tracked

#
# Every kubectl or helm call names its kind, tool + verb (+ resource, for a
# verb that takes one), in an `// S9: kubectl get secret` comment on its lines
# or above its statement (several kinds separated by `;`), and every kind is
# listed with its reason in the kinds file. What is a call is read from the
# code, not trusted to the comments:
# - a "kubectl" or "helm" string literal given to a call is a call;
# - a function or closure that hands one of its own string or list
#   parameters to a call's verb or resource (or as the whole argument list)
#   is a wrapper; each call of it names its kind instead, found by name, to a
#   fixed point. A helper can move a call; it cannot hide its kind;
# - a tool name outside a call fails: its kind would be out of sight;
# - each word of a named kind is in a string of that file, of a function its
#   function calls, or of a wrapper, so a comment cannot name a kind the code
#   does not have. A kubectl resource is listed by its plural name.

TOOL_LITERAL = re.compile(r"^(kubectl|helm)$")
KIND = re.compile(r"^(kubectl|helm)((?: -{0,2}[a-z0-9][a-z0-9-]*){1,2})$")
ANNOTATION = re.compile(r"//\s*S9:\s*(.*)")
WORD = re.compile(r"-{0,2}[a-z0-9][a-z0-9-]*")
IDENT = re.compile(r"(?<![\w.:])([A-Za-z_]\w*)")
STRINGLIKE = re.compile(r"\bstr\b|\bString\b|\bVec\b|\[")
# The verbs that take no resource: the word after one is a name, not part of
# its kind. Any other verb's next word is its resource.
NO_RESOURCE = {
    "kubectl": {"logs", "exec", "cp", "apply", "cluster-info", "version", "debug", "port-forward",
                "run", "attach", "proxy", "drain", "cordon", "uncordon", "taint"},
    "helm": {"install", "upgrade", "uninstall", "status", "list", "history", "rollback", "version",
             "template", "lint", "package", "pull", "push", "test", "env"},
}


# kubectl's resources, by the plural name a kind is listed under; a short or
# singular name in the code or a comment stands for it.
RESOURCES = {"configmaps", "cronjobs", "daemonsets", "deployments", "endpoints", "events",
             "ingressclasses", "ingresses", "jobs", "leases", "namespaces", "networkpolicies",
             "nodes", "persistentvolumeclaims", "persistentvolumes", "poddisruptionbudgets", "pods",
             "replicasets", "rolebindings", "roles", "secrets", "serviceaccounts", "services",
             "statefulsets", "storageclasses"}
SHORT = {"cm": "configmaps", "cj": "cronjobs", "ds": "daemonsets", "deploy": "deployments",
         "ns": "namespaces", "netpol": "networkpolicies", "pvc": "persistentvolumeclaims",
         "pv": "persistentvolumes", "pdb": "poddisruptionbudgets", "po": "pods", "rs": "replicasets",
         "sa": "serviceaccounts", "svc": "services", "sts": "statefulsets", "sc": "storageclasses"}


def resource(word: str) -> str:
    """A kubectl resource by its plural name."""
    for name in (SHORT.get(word, word), word + "s", word + "es", word[:-1] + "ies"):
        if name in RESOURCES:
            return name
    return word


def canonical(kind: str) -> str:
    """A kind with its kubectl resource by its plural name."""
    words = kind.split()
    if words[0] == "kubectl" and len(words) == 3:
        words[2] = resource(words[2])
    return " ".join(words)


def rust_lex(text: str) -> tuple[str, list[tuple[int, int, str]]]:
    """The text with comments and strings' contents blanked (offsets kept),
    and each string literal as (start, end, content)."""
    out, strings, i, n = list(text), [], 0, len(text)

    def blank(a: int, b: int) -> None:
        for k in range(a, b):
            if out[k] != "\n":
                out[k] = " "

    while i < n:
        c = text[i]
        word_before = i > 0 and (text[i - 1].isalnum() or text[i - 1] == "_")
        if text.startswith("//", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            blank(i, j)
            i = j
        elif text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            blank(i, j)
            i = j
        elif not word_before and (m := re.match(r'b?r(#*)"', text[i:i + 260])):
            close, start = '"' + m.group(1), i + len(m.group(0))
            j = text.find(close, start)
            j = n if j < 0 else j
            strings.append((i, j + len(close), text[start:j]))
            blank(start, j)
            i = j + len(close)
        elif c == '"' or (c == "b" and not word_before and text.startswith('b"', i)):
            start = i + (2 if c == "b" else 1)
            j = start
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            strings.append((i, j + 1, text[start:j]))
            blank(start, j)
            i = j + 1
        elif c == "'" and (m := re.match(r"'(\\.[^']*|[^\\'])'", text[i:i + 12])):
            blank(i + 1, i + len(m.group(0)) - 1)
            i += len(m.group(0))
        else:
            i += 1
    return "".join(out), strings


def closing(code: str, i: int) -> int:
    """The index of the bracket that closes the one at i."""
    pairs = {"(": ")", "[": "]", "{": "}"}
    depth, j = 0, i
    while j < len(code):
        if code[j] in pairs:
            depth += 1
        elif code[j] in ")]}":
            depth -= 1
            if depth == 0:
                return j
        j += 1
    return len(code) - 1


def split_top(code: str, a: int, b: int) -> list[tuple[int, int]]:
    """code[a:b] split at the commas outside brackets, as spans."""
    spans, depth, start = [], 0, a
    for j in range(a, b):
        if code[j] in "([{":
            depth += 1
        elif code[j] in ")]}":
            depth -= 1
        elif code[j] == "," and depth == 0:
            spans.append((start, j))
            start = j + 1
    if code[start:b].strip():
        spans.append((start, b))
    return spans


def test_regions(code: str) -> list[tuple[int, int]]:
    regions = []
    for m in re.finditer(r"#\[cfg\(test\)\]", code):
        j = m.end()
        while j < len(code) and code[j] not in "{;":
            j += 1
        if j < len(code) and code[j] == "{":
            regions.append((m.start(), closing(code, j)))
    return regions


def parameters(parts: list[str]) -> tuple[list[tuple[str, bool]], bool]:
    """Each parameter as (name, string-like), self aside, and whether there
    was a self."""
    params, method = [], False
    for part in parts:
        name, typed, kind = part.partition(":")
        name = name.strip().replace("mut ", "").lstrip("&").strip()
        if name.endswith("self"):
            method = True
        elif name:
            params.append((name, bool(STRINGLIKE.search(kind)) or not typed))
    return params, method


def scopes(code: str) -> list[dict]:
    """Each fn and named closure: name, whether a method, parameters, body."""
    found = []
    arrows = code.replace("->", "=>")
    for m in re.finditer(r"\bfn\s+(\w+)\s*", code):
        j = m.end()
        if code[j:j + 1] == "<":
            depth = 0
            while j < len(code):
                depth += {"<": 1, ">": -1}.get(arrows[j], 0)
                j += 1
                if depth == 0:
                    break
        if code[j:j + 1] != "(":
            continue
        end = closing(code, j)
        params, method = parameters([arrows[a:b] for a, b in split_top(arrows, j + 1, end)])
        k = end
        while k < len(code) and code[k] not in "{;":
            k += 1
        if k < len(code) and code[k] == "{":
            line_start = code.rfind("\n", 0, m.start()) + 1
            public = re.search(r"\bpub\b", code[line_start:m.start()]) is not None
            found.append({"name": m.group(1), "method": method, "params": params,
                          "span": (k, closing(code, k)), "within": None if public or method else "module"})
    for m in re.finditer(r"\blet\s+(?:mut\s+)?(\w+)\s*=\s*(?:move\s+)?\|([^|]*)\|", code):
        params, _ = parameters(m.group(2).split(","))
        j, depth = m.end(), 0
        while j < len(code) and not (code[j] == ";" and depth == 0):
            depth += 1 if code[j] in "([{" else -1 if code[j] in ")]}" else 0
            j += 1
        found.append({"name": m.group(1), "method": False, "params": params, "span": (m.end(), j),
                      "within": (m.start(), j)})
    for closure in found:
        if isinstance(closure["within"], tuple):
            around = [s for s in found if not isinstance(s["within"], tuple)
                      and s["span"][0] <= closure["within"][0] <= s["span"][1]]
            if around:
                closure["within"] = min((s["span"] for s in around), key=lambda s: s[1] - s[0])
    return found


def kind_names(code: str, strings: dict[int, str], spans: list[tuple[int, int]], tool: str) -> set[str]:
    """The names that reach a call's kind: a list given in place gives those
    in its verb's place and, for a verb that takes one, its resource's; any
    other argument gives all of its own."""
    names: set[str] = set()

    def idents(a: int, b: int) -> None:
        names.update(IDENT.findall(code[a:b]))
        names.update(n for s, c in strings.items() if a <= s < b for n in re.findall(r"\{(\w+)", c))

    for a, b in spans:
        if not re.match(r"\s*&?\s*(?:vec!\s*)?\[", code[a:b]):
            idents(a, b)
            continue
        open_at = code.index("[", a)
        places = 2
        for n, (ea, eb) in enumerate(split_top(code, open_at + 1, closing(code, open_at))):
            if n >= places:
                break
            lead = ea + len(code[ea:eb]) - len(code[ea:eb].lstrip())
            if lead not in strings:
                idents(ea, eb)
            elif strings[lead].startswith("-"):
                break
            elif n == 0 and strings[lead] in NO_RESOURCE.get(tool, set()):
                places = 1
    return names


def shellout_sites(root: Path, cfg: dict) -> tuple[list[dict], list[str], dict, dict]:
    """Each call that must name its kind, the findings on the way, the
    wrappers ((name, method): tools and parameter places), and the files."""
    spec = cfg["shellouts"]
    files = {}
    for path in tracked(root):
        if matches(path, spec["count"]) and not matches(path, spec.get("skip", [])):
            text = text_of(root, path) or ""
            code, strings = rust_lex(text)
            files[path] = {"text": text, "code": code, "strings": strings, "tests": test_regions(code),
                           "scopes": scopes(code), "at": {s: c for s, _, c in strings}}

    def in_tests(f: dict, i: int) -> bool:
        return any(a <= i <= b for a, b in f["tests"])

    def scope_of(f: dict, i: int) -> dict | None:
        inside = [s for s in f["scopes"] if s["span"][0] <= i <= s["span"][1]]
        return min(inside, key=lambda s: s["span"][1] - s["span"][0]) if inside else None

    findings: list[str] = []
    literal_sites = []
    for path, f in files.items():
        code = f["code"]
        for start, end, content in f["strings"]:
            if not TOOL_LITERAL.match(content) or in_tests(f, start):
                continue
            line = code.count("\n", 0, start) + 1
            j, depth = start - 1, 0
            while j >= 0 and not (code[j] in "([{;" and depth == 0):
                depth += 1 if code[j] in ")]}" else -1 if code[j] in "([{" else 0
                j -= 1
            if j < 0 or code[j] != "(":
                findings.append(f"S9: {path}:{line}: \"{content}\" outside a call: give it to the "
                                "call, so its kind is named where it is made")
                continue
            close = closing(code, j)
            if re.search(r"\bnew\s*$", code[:j]):
                lists, single, k = [], [], close + 1
                while m := re.match(r"\s*\.\s*(\w+)\s*\(", code[k:]):
                    o = k + m.end() - 1
                    {"args": lists, "arg": single}.get(m.group(1), []).append((o + 1, closing(code, o)))
                    k = closing(code, o) + 1
                spans = lists + single[:2]
            else:
                spans = [s for s in split_top(code, j + 1, close) if s[0] >= end][:1]
            last = max([close] + [b for _, b in spans])
            literal_sites.append({"path": path, "at": start, "line": line, "tools": {content},
                                  "spans": spans, "wrapper": None, "last": code.count("\n", 0, last) + 1})

    wrappers: dict[tuple[str, bool], dict] = {}
    while True:
        sites = list(literal_sites)
        for path, f in files.items():
            code = f["code"]
            for (name, method, within), wrapper in wrappers.items():
                # A closure is called within its function; a private fn within
                # its module and the modules under it; the rest anywhere.
                if within and not (path == within[0] or (len(within) == 2 and path.startswith(within[1]))):
                    continue
                for m in re.finditer(rf"\b{name}\b(?=\s*\()", code):
                    i = m.start()
                    before = code[max(0, i - 300):i]
                    dot = re.search(r"\.\s*$", before) is not None
                    if (in_tests(f, i) or re.search(r"\bfn\s+$", before)
                            or (within and len(within) == 3 and not within[1] <= i <= within[2])
                            or (method and not (dot or re.search(r"\bSelf\s*::\s*$", before)))
                            or (not method and dot)):
                        continue
                    o = code.index("(", m.end())
                    args = split_top(code, o + 1, closing(code, o))
                    last = code.count("\n", 0, closing(code, o)) + 1
                    shift = 1 if method and not dot else 0
                    sites.append({"path": path, "at": i, "line": code.count("\n", 0, i) + 1,
                                  "tools": wrapper["tools"], "wrapper": name, "last": last,
                                  "spans": [s for n, s in enumerate(args) if n - shift in wrapper["places"]]})
        grown, required = False, []
        for site in sites:
            f = files[site["path"]]
            scope = scope_of(f, site["at"])
            names: set[str] = set()
            for tool in site["tools"]:
                names |= kind_names(f["code"], f["at"], site["spans"], tool)
            places = {n for n, (p, stringlike) in enumerate(scope["params"]) if stringlike and p in names} \
                if scope else set()
            if not places:
                required.append(site)
                continue
            if scope["within"] == "module":
                stem = site["path"].removesuffix(".rs").removesuffix("/mod")
                within = (site["path"], "" if stem in ("src/main", "src/lib") else stem + "/")
            else:
                within = (site["path"], *scope["within"]) if scope["within"] else None
            known = wrappers.setdefault((scope["name"], scope["method"], within),
                                        {"tools": set(), "places": set()})
            if not (site["tools"] <= known["tools"] and places <= known["places"]):
                known["tools"] |= site["tools"]
                known["places"] |= places
                grown = True
        if not grown:
            break
    return required, list(dict.fromkeys(findings)), wrappers, files


def annotations_at(text: str, line: int, last: int) -> list[str]:
    """The kinds named for a call from this line to that: in an `// S9:`
    comment on its lines, on the lines of its statement above it, or just
    above that."""
    lines = text.splitlines()
    named = [kind.strip() for raw in lines[line:last] if (m := ANNOTATION.search(raw))
             for kind in m.group(1).split(";") if kind.strip()]
    k = line - 1
    while k >= 0:
        raw = lines[k]
        if k < line - 1:
            code = re.sub(r"//.*", "", raw).rstrip()
            if code and (code.endswith((";", "{", "}")) or ("=>" in code and code.endswith(","))):
                break
        if m := ANNOTATION.search(raw):
            named += [kind.strip() for kind in m.group(1).split(";") if kind.strip()]
        k -= 1
    return named


def read_kinds(text: str) -> dict[str, str]:
    """The kinds file: kind, a tab, and its reason (empty where none yet)."""
    kinds = {}
    for line in text.splitlines():
        if line.strip() and not line.startswith("#"):
            kind, _, reason = line.partition("\t")
            kinds[kind.strip()] = reason.strip()
    return kinds


def shellout_kinds(root: Path, cfg: dict) -> tuple[dict[str, list[str]], list[str]]:
    """Each kind named at a call, with its places, and the findings. A kind's
    words are looked for in the strings of the call's file, of the functions
    its function calls, and, for a wrapper's call, of the wrappers."""
    required, findings, wrappers, files = shellout_sites(root, cfg)

    def words_of(f: dict, a: int, b: int) -> set[str]:
        return {w for start, _, c in f["strings"] if a <= start <= b for w in WORD.findall(c.lower())}

    by_name: dict[str, set[str]] = {}
    wrapper_words: set[str] = set()
    for f in files.values():
        for s in f["scopes"]:
            found = words_of(f, *s["span"])
            by_name.setdefault(s["name"], set()).update(found)
            if any(k[:2] == (s["name"], s["method"]) for k in wrappers):
                wrapper_words |= found
    used: dict[str, list[str]] = {}
    for site in required:
        f = files[site["path"]]
        place = f"{site['path']}:{site['line']}"
        named = annotations_at(f["text"], site["line"], site["last"])
        what = f"this call of `{site['wrapper']}`" if site["wrapper"] else "this call"
        if not named:
            findings.append(f"S9: {place}: {what} names no kind; add `// S9: <tool> <verb> [<resource>]` "
                            "on its lines or above its statement")
            continue
        words = words_of(f, 0, len(f["code"]))
        inside = [s for s in f["scopes"] if s["span"][0] <= site["at"] <= s["span"][1]]
        for s in inside:
            for called in set(re.findall(r"\b(\w+)\s*\(", f["code"][s["span"][0]:s["span"][1]])):
                words |= by_name.get(called, set())
        if site["wrapper"]:
            words |= wrapper_words
        words |= {resource(w) for w in words}
        for kind in named:
            m = KIND.match(kind)
            if not m:
                findings.append(f"S9: {place}: `{kind}` is not a kind: <kubectl|helm> <verb> [<resource>]")
            elif m.group(1) not in site["tools"]:
                findings.append(f"S9: {place}: `{kind}` names {m.group(1)}; {what} runs "
                                f"{' or '.join(sorted(site['tools']))}")
            elif canonical(kind) != kind:
                findings.append(f"S9: {place}: write `{kind}` as `{canonical(kind)}`, by the "
                                "resource's plural name")
            elif missing := [w for w in m.group(2).split() if resource(w) not in words]:
                findings.append(f"S9: {place}: `{kind}`: {', '.join(missing)} is in no string of "
                                f"{site['path']} or of what it calls")
            else:
                used.setdefault(kind, []).append(place)
    return used, findings


def check_shellouts(root: Path, cfg: dict) -> list[str]:
    listed_at = cfg["shellouts"]["kinds"]
    listed = read_kinds(text_of(root, listed_at) or "")
    used, findings = shellout_kinds(root, cfg)
    for kind, places in sorted(used.items()):
        if kind not in listed:
            findings.append(f"S9: {places[0]}: `{kind}` is not in {listed_at}: call the deployment's API "
                            f"instead, or list it with its reason and a `{TRAILER}` trailer naming it")
    for kind in listed:
        if not KIND.match(kind):
            findings.append(f"S9: {listed_at}: `{kind}` is not a kind: <kubectl|helm> <verb> [<resource>]")
        elif canonical(kind) != kind:
            findings.append(f"S9: {listed_at}: `{kind}` is listed as `{canonical(kind)}`, by the "
                            "resource's plural name")
        elif kind not in used:
            findings.append(f"S9: {listed_at}: `{kind}` is no longer called: remove it, with a "
                            f"`{TRAILER}` trailer")
    return findings
