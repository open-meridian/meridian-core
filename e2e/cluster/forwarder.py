"""The dashboard, reached from a pod at its own address.

A pod's browser has to reach the dashboard at the address the dashboard was
told is its own, a name under `.localhost` (e2e/cluster/run.py's HOST): a
provider sends the browser back there, a browser keeps one host's cookies for
that host, and the dashboard takes a form only from its own page -- by the
Fetch Metadata a browser sends an address it trusts, `.localhost` or https,
and never sends a Service's plain-http name, whose Origin is not the
dashboard's own either. A browser resolves every name under `.localhost` to
loopback by itself, so loopback is where this listens: on the port the
dashboard believes is its own, forwarding to wherever the pod was told the
dashboard is. The pod's `hostAliases` (HOST_ALIASES) say the same to
everything in it that is not a browser.
"""

import socket
import threading
import time
import urllib.error
import urllib.request

PORT = 80


def forward(upstream, family, address):
    host, _, port = upstream.partition(":")
    try:
        listening = socket.create_server((address, PORT), family=family)
    except OSError:
        return  # no IPv6 in this pod: IPv4 alone serves

    def pipe(source, sink):
        try:
            while data := source.recv(65536):
                sink.sendall(data)
        except OSError:
            pass
        finally:
            for end in (source, sink):
                try:
                    end.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def serve(client):
        # A new pod's first seconds are refused by the cluster's policy
        # engine, so the first connection is retried rather than trusted.
        for _ in range(30):
            try:
                reached = socket.create_connection((host, int(port or 80)), timeout=5)
                break
            except OSError:
                time.sleep(1)
        else:
            client.close()
            return
        reached.settimeout(None)
        threading.Thread(target=pipe, args=(client, reached), daemon=True).start()
        threading.Thread(target=pipe, args=(reached, client), daemon=True).start()

    while True:
        client, _ = listening.accept()
        threading.Thread(target=serve, args=(client,), daemon=True).start()


def start(upstream, dashboard):
    """Forward both loopbacks to `upstream` (host[:port]), because `localhost`
    is either and a browser tries both; then whether `dashboard`, its own
    address, answered through it within two minutes."""
    for family, address in ((socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")):
        threading.Thread(target=forward, args=(upstream, family, address), daemon=True).start()
    for _ in range(120):
        try:
            if urllib.request.urlopen(f"{dashboard}/healthz", timeout=5).status == 200:
                return True
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(1)
    return False
