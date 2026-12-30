"""kube.py's own tests, no container: run by `make e2e-harness-check`. The
Job's grants are answered as a cluster answers them, or a Job that gives them
up in the wrong order passes here and is refused there."""
import json
import sys
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import kube

BINDINGS = "/apis/rbac.authorization.k8s.io/v1/namespaces/firm/rolebindings"
SECRET = "/api/v1/namespaces/firm/secrets/first-run-database"
OWN, FORMER = f"{BINDINGS}/first-run", f"{BINDINGS}/first-run-former"


def main():
    kube.Handler.log_message = lambda *_: None
    server = ThreadingHTTPServer(("127.0.0.1", 0), kube.Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def asked(method, path, body=None):
        request = urllib.request.Request(f"http://127.0.0.1:{server.server_port}{path}", method=method,
                                         data=json.dumps(body).encode() if body else None)
        try:
            with urllib.request.urlopen(request, timeout=10) as reply:
                return reply.status, json.load(reply)
        except urllib.error.HTTPError as refused:
            return refused.code, json.load(refused)

    def only(uid):
        return {"preconditions": {"uid": uid}}

    failures = []

    def holds(got, want, what):
        if got != want:
            failures.append(f"{what}: {got!r}, not {want!r}")

    uid = asked("GET", OWN)[1].get("metadata", {}).get("uid")
    holds(asked("DELETE", f"{BINDINGS}/another")[0], 404, "a binding that isn't there")
    holds(asked("DELETE", OWN, only("another's"))[0], 409, "a uid that isn't the binding's")
    holds(asked("DELETE", FORMER)[0], 200, "the former name, there")
    holds(asked("DELETE", FORMER)[0], 404, "the former name, gone, with the Job's own there")
    holds(asked("GET", SECRET)[0], 200, "a Secret, with the Job's own there")
    holds(asked("DELETE", OWN, only(uid))[0], 200, "the Job's own, by its uid")
    holds(asked("GET", "/e2e/state")[1]["deleted"], ["first-run-former", "first-run"], "what was deleted, in order")
    for method, path in (("GET", OWN), ("DELETE", FORMER), ("DELETE", OWN), ("GET", SECRET), ("PATCH", SECRET)):
        holds(asked(method, path, {} if method == "PATCH" else None)[0], 403, f"{method} {path} with no grant left")
    holds(len(asked("GET", "/e2e/state")[1]["refused"]), 5, "each of those is evidence")
    for failure in failures:
        print(f"first-run's stand-in for Kubernetes: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
