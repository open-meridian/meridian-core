"""First run on a real cluster, against a real platform, with nobody in it.

Path 1 of the five in spec/installation-and-first-run: a database this
deployment brings, and a platform running beside it. Every other end-to-end
test here stands something in -- a Kubernetes that records calls without
performing them, a platform that implements three endpoints in Python. This
one stands in nothing, and that is the point: what it proves is the wiring
none of the others can reach, where the first-run Job writes a name into a
Secret, the chart hands it to the conductor as an environment variable, and
the conductor writes a permission when it restarts.

It needs a cluster and the platform's compose, and it needs no person: the
deployment is registered, its enrolment code issued and its first-run code
issued by management commands rather than by somebody clicking.

Run by `make e2e-cluster`.
"""

import datetime
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

import footprint_pods
import rollout
import staying

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "tools"))
import broker_logins  # noqa: E402
import chart_restricted  # noqa: E402

# What home's header shows a deployment admin and nobody else: the gear to
# Settings, named for a screen reader.
ADMIN_HOME = 'href="/admin" aria-label="Settings"'
# What home said to a deployment admin in charts published before this one,
# which the upgrade test's published chart still says until it is upgraded:
# the words before the one header, the header's link before one button, and
# that button before it was a gear.
ADMIN_HOME_BEFORE = (
    "You are a deployment admin",
    'href="/admin">Admin portal<',
    'href="/admin">Admin<',
)


def administers(page, installed_chart_is_published=False):
    """Whether home says the person signed in administers the deployment."""
    return ADMIN_HOME in page or (
        installed_chart_is_published and any(said in page for said in ADMIN_HOME_BEFORE)
    )

NAMESPACE = os.environ.get("E2E_NAMESPACE", "meridian-e2e")
RELEASE = os.environ.get("E2E_RELEASE", "trial")
CHART = os.environ.get("E2E_CHART", "deploy/chart")
IMAGE = os.environ.get("E2E_IMAGE", "")
PLATFORM_DIR = os.environ.get("PLATFORM", "../meridian-platform")

# What a pod calls the machine this runs on. The platform's compose publishes
# 9290, and a k3s pod resolves this name to the host.
PLATFORM_FROM_POD = os.environ.get("E2E_PLATFORM_FROM_POD", "http://host.docker.internal:9290")
PLATFORM_FROM_HERE = os.environ.get("E2E_PLATFORM_FROM_HERE", "http://127.0.0.1:9290")

# A new deployment every run, because a deployment that has enrolled cannot
# enrol again: `issue_enrolment_code` refuses one that already holds a key,
# deliberately, and `register_deployment` is idempotent on the name. Reusing
# the name meant the second run asked for a code against the first run's
# deployment and was told no -- correctly.
RUN = os.environ.get("E2E_RUN", str(int(time.time())))

# Which of the wizard's two database routes this run takes. `brought` starts
# the Postgres the chart ships; `external` points at one somebody already
# runs, which here is a container outside the cluster -- a firm's own
# database, a managed one from a cloud, or one in Docker like this.
ROUTE = os.environ.get("E2E_DB_ROUTE", "brought")
EXTERNAL_HOST = os.environ.get("E2E_EXTERNAL_HOST", "host.docker.internal")
EXTERNAL_PORT = os.environ.get("E2E_EXTERNAL_PORT", "15440")
EXTERNAL_CONTAINER = os.environ.get("E2E_EXTERNAL_CONTAINER", "meridian-e2e-database")
EXTERNAL_PASSWORD = os.environ.get("E2E_EXTERNAL_PASSWORD", "e2e-dev-only")
# The external database's private CA, where it serves TLS under one: given to
# the deployment in a Secret named by database.caSecret (ruled 2026-11-08).
EXTERNAL_CA = os.environ.get("E2E_EXTERNAL_CA", "")

# How people sign in, which is the other half of what the wizard asks. The
# database route and this are independent: each branch is the same install
# with different answers, so a failure says which half it came from.
#
# `local` is an account this deployment holds. `ldap` is the firm's directory,
# run as a container outside the cluster exactly as the external database is:
# from in here a firm's LDAP is a host and a port. The tree is the compose
# suite's (e2e/dashboard/ldap), so both suites mean the same people.
SIGN_IN = os.environ.get("E2E_SIGN_IN", "local")
LDAP_SERVER = os.environ.get("E2E_LDAP_SERVER", "ldap://host.docker.internal:15389")
LDAP_GROUP_A = "cn=ldap-group-a,ou=groups,dc=example,dc=org"  # alice and bob
LDAP_GROUP_B = "cn=ldap-group-b,ou=groups,dc=example,dc=org"  # bob alone

# The firm's own provider, stood in for by e2e/dashboard/fake_idp.py outside
# the cluster. Its issuer is one name for the pod and for the browser, as a
# real one's is: the pod resolves host.docker.internal, and this runner --
# the browser -- connects to 127.0.0.1 for that name (see `fetch`).
IDP_ISSUER = os.environ.get("E2E_IDP_ISSUER", "http://host.docker.internal:18100")

WAYS_IN = {
    "local": {
        "answers": {
            "backend": "local",
            "admin_login": "ada",
            "admin_email": "ada@example.org",
            "admin_given_name": "Ada",
            "admin_password": "Password1!-e2e",
            "admin_group": "",
        },
        # What G finds in the user group, and who H signs in as.
        "granted": "local|ada",
        "administrator": ("ada", "Password1!-e2e"),
        "somebody_else": None,
        "by": "password",
    },
    "ldap": {
        "answers": {
            "backend": "ldap",
            "ldap_servers": LDAP_SERVER,
            "ldap_base_dn": "ou=people,dc=example,dc=org",
            "ldap_bind_dn": "cn=admin,dc=example,dc=org",
            "ldap_bind_password": "ldap-admin-dev-only",
            # A group only bob is in, so that alice -- who is in the
            # directory and may sign in -- is the case where a person gets in
            # and is not an administrator. Every person in the other group
            # would be one, which proves nothing about the group.
            "admin_group": LDAP_GROUP_B,
        },
        "granted": LDAP_GROUP_B,
        "administrator": ("bob", "bobpass"),
        "somebody_else": ("alice", "alicepass"),
        "by": "password",
    },
    "oidc": {
        "answers": {
            "backend": "oidc",
            "oidc_issuer": IDP_ISSUER,
            "oidc_client_id": "meridian-dashboard",
            "oidc_client_secret": "idp-dev-only-secret",
            # Empty is the default claim, `groups`, which the stand-in uses.
            "oidc_groups_claim": "",
            "admin_group": "meridian-admins",
        },
        "granted": "meridian-admins",
        # Nobody types a password here: the provider decides who they are.
        # Ada is its default person, in meridian-admins; Ben is in staff.
        "administrator": ("", None),
        "somebody_else": ("ben", None),
        "by": "redirect",
    },
}
if SIGN_IN not in WAYS_IN:
    raise SystemExit(f"E2E_SIGN_IN is {SIGN_IN!r}; it is one of {sorted(WAYS_IN)}")
WAY_IN = WAYS_IN[SIGN_IN]


# Who installs the chart and answers the wizard: this runner (`runner`), or
# `meridian up --params`, as a person does (`cli`), from E2E_CLI_IMAGE --
# meridian-cli's `e2e` image, the binary with the helm and kubectl it drives.
DRIVER = os.environ.get("E2E_DRIVER", "runner")
CLI_IMAGE = os.environ.get("E2E_CLI_IMAGE", "meridian-cli-e2e:local")

# An upgrade in place (task kernel/upgrading-a-deployment-in-place): install
# the chart published last from E2E_UPGRADE_FROM, set it up, then upgrade to
# this checkout's chart and image as an administrator does. Empty is an
# install of this checkout's chart, as every other run is. The version is
# the latest published unless E2E_UPGRADE_VERSION names one.
UPGRADE_FROM = os.environ.get("E2E_UPGRADE_FROM", "")
UPGRADE_VERSION = os.environ.get("E2E_UPGRADE_VERSION", "")
# The images this checkout's pods and hooks start from (IfNotPresent), and
# the harness's own import that hands them to a cluster not on the daemon
# that built them (k3d: e2e/cluster/image-load.sh); empty, the cluster sees
# the daemon's own (images_on_every_node).
NODE_IMAGES = os.environ.get("E2E_NODE_IMAGES", "").split()
IMAGE_LOAD = os.environ.get("E2E_IMAGE_LOAD", "")
# The helm this installs and upgrades with. CI gives the upgrade Helm 4, whose
# --wait waits for every resource a release names to exist, which Helm 3's
# never did: it is what found a RoleBinding the chart's own Job deletes.
HELM = os.environ.get("E2E_HELM", "helm")
# A Helm 3 beside it, where the run is given one (CI gives the upgrade one):
# the client whose merge is client-side, for what this checkout's chart
# renders for it over a release Helm 4 applied. Empty leaves that unasked.
HELM_3 = os.environ.get("E2E_HELM_3", "")
# The chart the release was installed from, as `helm` is given it: set by the
# install where the run upgrades from the published one.
PUBLISHED = []
# A run of its own for storage that takes no group (on_host_paths): a
# deployment of the published chart on hostPath volumes, upgraded to this
# checkout's, and nothing else. Needs E2E_UPGRADE_FROM and E2E_IMAGE.
HOST_PATHS = os.environ.get("E2E_HOST_PATHS", "") == "1"

# The upgrade's backups : kept on a claim made for them
# (backup.existingClaim), a `local` volume that takes the pod's group, the
# newest alone, with the WAL archive beside them, from the published chart's
# install: written before the upgrade as the published chart runs the
# backup, by the conductor's user after, which removes the one before in its
# rotation. Sealed to a recipient whose identity
# no one keeps: nothing sealed here is opened.
UPGRADE_BACKUP_CLAIM = "e2e-backups"
UPGRADE_RECIPIENT = "age1l3rzqkwdt4puv2atznv6sstkjfxlc9c9cu0wdglnemhzwfkun4gq760k7v"
UPGRADE_BACKUPS = bool(UPGRADE_FROM) and ROUTE == "brought"
# An edge plugin's storage: a sidecars[] instance holding
# custody, its plugin this checkout's runtime image doing nothing, as a
# numeric user of its own, while its storage is written and read.
STORE_INSTANCE = "e2e-store"

def free_registry_port():
    """The chart's registry.hostPort for this run: the first from 5000 that no
    pod in the cluster holds as a host port.

    A host port is the node's, not the namespace's, so a deployment already
    on this cluster -- somebody's own, at the chart's default 5000 -- keeps
    this run's node proxy from scheduling, and the node then pulls this run's
    images from that deployment's registry instead, which has none of them.
    The scheduler decides by the host ports pods declare, so those are what
    is asked. E2E_REGISTRY_PORT names one instead.
    """
    if os.environ.get("E2E_REGISTRY_PORT"):
        return int(os.environ["E2E_REGISTRY_PORT"])
    held = subprocess.run(
        ["kubectl", "get", "pods", "--all-namespaces", "-o",
         "jsonpath={.items[*].spec.containers[*].ports[*].hostPort}"],
        capture_output=True, text=True,
    errors="replace", )
    if held.returncode != 0:
        raise SystemExit(f"the cluster's host ports could not be read\n{held.stderr}")
    taken = {int(port) for port in held.stdout.split()}
    return next(port for port in range(5000, 6000) if port not in taken)


# The registry's node proxy port, as the chart's registry.hostPort, which
# both drivers install with.
REGISTRY_PORT = free_registry_port()

# Headless Chromium, built beside the runtime image (e2e/cluster/browser.py).
BROWSER_IMAGE = os.environ.get("E2E_BROWSER_IMAGE", "meridian-e2e-browser:local")
# Reached through the chart's Ingress and the cluster's own controller -- on
# Rancher Desktop, Traefik on this machine's port 80 -- by a name under
# `.localhost`, which this machine resolves to itself, as every browser does
# (spec/live-plugin-development, ruling 1). The dashboard is told the same
# name as its address, so each plugin's page is `<instance>.plugins.<HOST>`,
# through the same controller. No port-forward anywhere.
HOST = os.environ.get("E2E_HOST", f"{NAMESPACE}.localhost")
INGRESS_CLASS = os.environ.get("E2E_INGRESS_CLASS", "traefik")
# The controller, from inside the cluster: a pod's browser reaches the
# deployment through it by name, as this machine does.
INGRESS_UPSTREAM = os.environ.get(
    "E2E_INGRESS_UPSTREAM", "traefik.kube-system.svc.cluster.local:80"
)
DASHBOARD_URL = f"http://{HOST}"
WIZARD = DASHBOARD_URL
# The enforced install's own name (enforced_install), a deployment of its
# own ahead of this run's: reached the same way, through the controller.
ENFORCED_HOST = f"{NAMESPACE}-restricted.localhost"
# And the host-paths deployment's wizard (on_host_paths), the same way.
HOSTPATH_HOST = f"{NAMESPACE}-hostpath.localhost"
# This machine's port the cluster's port 80 is published on (the Makefile's
# E2E_CLUSTER_HTTP_PORT, 80 by default, as CI runs). On a laptop whose own
# cluster holds 80 -- Rancher Desktop forwards it to its own ingress -- a run
# publishes another, and this runner reaches the dashboard there: the
# connection goes to 127.0.0.1 at that port and the name stays in the Host
# header, so the deployment sees what it sees on 80. Only this runner's own
# requests move; the dashboard's address, and every pod's, stays on 80.
HTTP_PORT = int(os.environ.get("E2E_CLUSTER_HTTP_PORT") or 80)


def here(url):
    """`url` as this runner reaches it: (address, extra headers). A name of
    the deployment's, on a port other than 80, goes to 127.0.0.1 there."""
    import urllib.parse

    parts = urllib.parse.urlsplit(url)
    name = parts.hostname or ""
    if HTTP_PORT == 80 or parts.port not in (None, 80) or not (
        name in (HOST, ENFORCED_HOST, HOSTPATH_HOST) or name.endswith(f".{HOST}")
    ):
        return url, {}
    target = urllib.parse.urlunsplit(parts._replace(netloc=f"127.0.0.1:{HTTP_PORT}"))
    return target, {"Host": name}


def opened(url):
    """urlopen, through `here`."""
    target, headers = here(url)
    return urllib.request.urlopen(urllib.request.Request(target, headers=headers))
# What an ingress controller answers when the dashboard behind it is not
# there, and how long to keep asking: the dashboard restarts twice after
# apply, once for the Secrets and once more with the conductor.
GATEWAY = (502, 503, 504)
GATEWAY_RETRIES = 60
# A pod has no resolver for `.localhost`, so it is told: the deployment's name
# is its own loopback, where its forwarder takes the controller's place.
HOST_ALIASES = f"""
  hostAliases:
    - ip: "127.0.0.1"
      hostnames: ["{HOST}"]"""
# The plugins section P launches, by the names their pages are found under:
# the reference plugin as `meridian plugin new` makes it, declaring nothing,
# and a copy of it declaring `custody`, which is what recording a statement
# needs, so that acting-for is what decides.
PLUGIN_INSTANCE = "reference-plugin"
CUSTODY_INSTANCE = "reference-custody"


class Scorecard:
    def __init__(self):
        self.failures = []

    def check(self, held, said):
        print(f"    {'ok' if held else 'FAILED'}: {said}", flush=True)
        if not held:
            self.failures.append(said)

    def note(self, said):
        print(f"    {said}", flush=True)


def run(*command, **kwargs):
    """A command that must work, with its output returned."""
    done = subprocess.run(command, capture_output=True, text=True, errors="replace", **kwargs)
    if done.returncode != 0:
        raise SystemExit(
            f"{' '.join(command)} failed ({done.returncode})\n{done.stdout}\n{done.stderr}"
        )
    return done.stdout.strip()


def kubectl(*args):
    return run("kubectl", "--namespace", NAMESPACE, *args)


def psql(sql, database="meridian"):
    """A query against whichever database this deployment was given.

    Returns "" when it cannot be answered yet. Waiting for a schema means
    asking for a table that does not exist, and a helper that raised there
    turned "not yet" into "stop" -- which is how the first run of this ended,
    on a relation the conductor had not made.
    """
    if ROUTE == "brought":
        where = ["kubectl", "--namespace", NAMESPACE, "exec",
                 f"{RELEASE}-meridian-runtime-database-0", "--"]
    else:
        where = ["docker", "exec", EXTERNAL_CONTAINER]
    done = subprocess.run(
        [*where, "psql", "-U", "postgres", "-d", database, "-Atc", sql],
        capture_output=True,
        text=True,
    errors="replace", )
    return done.stdout.strip() if done.returncode == 0 else ""


# The components whose logins hold a seat in the ownership record (M2 2.1;
# crates/changes/src/serving.rs SEAT_HOLDERS): on a database somebody else
# runs, each is its administrator's to make, and first run refuses while
# one is missing (the coordinator and the CTO, 2026-12-13).
SEAT_HOLDERS = ["meridian_lake", "meridian_bor", "meridian_instrument", "meridian_street",
                "meridian_conductor"]


def made_by_the_administrator(sql):
    """`sql` run on the external database as its administrator, as a firm's
    database administrator runs what the deployment asks for; stopped with
    what Postgres said where it fails."""
    done = subprocess.run(
        ["docker", "exec", EXTERNAL_CONTAINER, "psql", "-U", "postgres", "-d", "meridian",
         "-v", "ON_ERROR_STOP=1", "-c", sql],
        capture_output=True, text=True, errors="replace")
    if done.returncode != 0:
        raise SystemExit(f"the administrator's SQL failed: {done.stderr.strip()}\n{sql}")


def seat_holders_missing():
    """The seat holders' logins the external database does not hold."""
    held = psql("select rolname from pg_roles where rolname like 'meridian\\_%'").split()
    return [login for login in SEAT_HOLDERS if login not in held]


def refused_by_name(s, cookies):
    """First run on a database somebody else runs, with a seat holder's login
    left for its administrator (the Makefile's external database makes the
    others): the check refuses before anything is written, naming each
    missing login with the SQL that makes it as a member of the serving role
    it was told; the administrator runs that SQL, password filled in, and the
    check is asked again by the caller. Before 2026-12-13 nothing asked, and
    the migrate Job stopped a minute in at its seed (debug-245-r2 cause 4)."""
    import html
    import re

    missing = seat_holders_missing()
    s.check(bool(missing), f"the external database leaves a seat holder's login to make: {missing}")
    if not missing:
        return
    status, page = post("/first-run/check", the_answers(), cookies)
    findings = [html.unescape(f) for f in re.findall(r"<li>(.*?)</li>", page, re.S)]
    said = next((f for f in findings if all(login in f for login in missing)), "")
    s.note(f"findings: {findings} ({status})")
    s.check(
        "Everything answered so far passes" not in page and "CREATE ROLE" in said
        and "IN ROLE meridian_app;" in said and "GRANT" not in said,
        f"first run refuses {', '.join(missing)} by name, with the SQL that makes "
        f"{'it' if len(missing) == 1 else 'them'} and nothing on the record",
    )
    sql = said[said.index("CREATE ROLE"):] if "CREATE ROLE" in said else ""
    made_by_the_administrator(
        sql.replace("'<the serving role''s password>'", f"'{EXTERNAL_PASSWORD}'"))
    s.check(seat_holders_missing() == [], "and the SQL it printed makes them, run as the administrator")


def a_failed_migrate():
    """The release's migrate Job that failed, if one has: its pods' every
    container's log printed, which the make's log keeps (the CI job uploads
    it), and the run stopped by name. A deployment whose migrate failed
    never comes up, and a step waiting on it otherwise waited out the job's
    limit with no log of why (debug-245-r2: two rounds read as a timeout)."""
    listed = subprocess.run(["kubectl", "--namespace", NAMESPACE, "get", "jobs", "-o", "json"],
                            capture_output=True, text=True, errors="replace")
    if listed.returncode != 0:
        return
    for job in json.loads(listed.stdout or "{}").get("items", []):
        name = job["metadata"]["name"]
        failed = any(c.get("type") == "Failed" and c.get("status") == "True"
                     for c in job.get("status", {}).get("conditions", []))
        if "-migrate-" in name and failed:
            said = subprocess.run(
                ["kubectl", "--namespace", NAMESPACE, "logs", "-l", f"job-name={name}",
                 "--all-containers", "--prefix", "--tail=-1"],
                capture_output=True, text=True, errors="replace")
            print(f"--- {name}'s pods, every container ---\n{said.stdout}{said.stderr}"
                  f"--- the end of {name}'s log ---", flush=True)
            raise SystemExit(f"{name} failed, so the deployment never comes up: its log is above")


def unless_the_migrate_failed(ready):
    """`ready`, asked only while no migrate Job has failed ([`a_failed_migrate`])."""
    def asked():
        a_failed_migrate()
        return ready()
    return asked


def platform(*args):
    """A management command in the platform's own compose."""
    return run(
        "docker",
        "compose",
        "--project-directory",
        PLATFORM_DIR,
        "-f",
        f"{PLATFORM_DIR}/docker-compose.yaml",
        "run",
        "--rm",
        "-T",
        "site",
        "python",
        "-m",
        "django",
        *args,
        "--settings",
        "platform_site.web.settings",
    )


def platform_psql(sql):
    """A query against the platform's own database."""
    return run(
        "docker", "compose", "--project-directory", PLATFORM_DIR,
        "-f", f"{PLATFORM_DIR}/docker-compose.yaml",
        "exec", "-T", "postgres", "psql", "-U", "meridian", "-d", "platform", "-Atc", sql,
    )


def post(path, fields, cookies, at=None):
    import urllib.parse

    data = urllib.parse.urlencode(fields).encode()
    target, headers = here(f"{at or WIZARD}{path}")
    request = urllib.request.Request(target, data=data, method="POST", headers=headers)
    request.add_header("Content-Type", "application/x-www-form-urlencoded")
    if cookies:
        request.add_header("Cookie", "; ".join(f"{k}={v}" for k, v in cookies.items()))

    class NoRedirects(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *_a, **_k):
            return None

    opener = urllib.request.build_opener(NoRedirects)
    # Through the Ingress, a gateway's 502, 503 or 504 is the controller
    # saying the dashboard was not there -- it restarts twice after apply --
    # never the dashboard's answer, so it is asked again. Anything the
    # dashboard itself says is returned as it is.
    for _ in range(GATEWAY_RETRIES):
        try:
            answered = opener.open(request)
            status, body, headers = answered.status, answered.read().decode(), answered.headers
        except urllib.error.HTTPError as refused:
            status, body, headers = refused.code, refused.read().decode(), refused.headers
        if status not in GATEWAY:
            break
        time.sleep(2)
    for value in headers.get_all("Set-Cookie") or []:
        name, _, rest = value.partition("=")
        cookies[name] = rest.split(";")[0]
    return status, body


def get(path, cookies):
    target, headers = here(f"{WIZARD}{path}")
    request = urllib.request.Request(target, headers=headers)
    request.add_header("Cookie", "; ".join(f"{k}={v}" for k, v in cookies.items()))
    for _ in range(GATEWAY_RETRIES):
        try:
            return urllib.request.urlopen(request).read().decode()
        except urllib.error.HTTPError as refused:
            if refused.code not in GATEWAY:
                return refused.read().decode()
        time.sleep(2)
    return ""


def fetch(method, url, cookies, fields=None, sent=None):
    """One request, as a browser would make it, following nothing; `sent`
    any headers a browser adds, such as its Fetch Metadata.

    `host.docker.internal` is what the pod calls this machine, and a real
    provider's issuer is one name everybody resolves. This machine does not
    resolve that one, so the connection goes to 127.0.0.1 and the name stays
    in the Host header -- a hosts entry, in effect, and the issuer string the
    dashboard checks is the same on both sides.
    """
    import urllib.parse

    parts = urllib.parse.urlsplit(url)
    target = url
    headers = {}
    if parts.hostname == "host.docker.internal":
        target = urllib.parse.urlunsplit(parts._replace(netloc=f"127.0.0.1:{parts.port}"))
        headers["Host"] = parts.netloc
    else:
        target, headers = here(url)
    data = urllib.parse.urlencode(fields).encode() if fields is not None else None
    request = urllib.request.Request(target, data=data, method=method,
                                     headers={**headers, **(sent or {})})
    if cookies:
        request.add_header("Cookie", "; ".join(f"{k}={v}" for k, v in cookies.items()))

    class NoRedirects(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *_a, **_k):
            return None

    # A gateway's 502 to 504 is the dashboard not being there yet, as in post.
    for _ in range(GATEWAY_RETRIES):
        try:
            answered = urllib.request.build_opener(NoRedirects).open(request)
        except urllib.error.HTTPError as refused:
            answered = refused
        if getattr(answered, "status", None) not in GATEWAY and getattr(answered, "code", None) not in GATEWAY:
            break
        time.sleep(2)
    for value in answered.headers.get_all("Set-Cookie") or []:
        name, _, rest = value.partition("=")
        cookies[name] = rest.split(";")[0]
    return answered.status if hasattr(answered, "status") else answered.code, \
        answered.headers.get("Location"), answered.read().decode()


def sign_in_at_provider(hint):
    """Start at the dashboard, sign in at the provider, and come back.

    Returns the callback's status and the dashboard's cookies. The provider
    is given none of them, as a browser would give it none.
    """
    session = {}
    status, away, _ = fetch("GET", f"{WIZARD}/sign-in", session)
    if status not in (302, 303) or "/authorize" not in (away or ""):
        return status, session
    if hint:
        away += f"&login_hint={hint}"
    status, back, _ = fetch("GET", away, {})
    if status not in (302, 303) or not back:
        return status, session
    status, _, _ = fetch("GET", back, session)
    return status, session


def the_answers():
    """What the wizard is told, whichever driver tells it.

    One place, because the runner and `meridian up --params` must answer the
    same questions the same way, or a difference between them is a difference
    in what was asked rather than in who asked it.
    """
    return {
        "db_route": ROUTE,
        "db_name": "meridian",
        "db_serving_role": "meridian_app",
        "db_migrating_role": "meridian_migrate",
        **WAY_IN["answers"],
        **(
            {}
            if ROUTE == "brought"
            else {
                # A database somebody already runs, reached by the name a
                # pod can resolve. Its two roles were made before any of
                # this, as a firm's own database administrator would.
                "db_host": EXTERNAL_HOST,
                "db_port": EXTERNAL_PORT,
                "db_sslmode": "disable",
                "db_serving_password": EXTERNAL_PASSWORD,
                "db_migrating_password": EXTERNAL_PASSWORD,
            }
        ),
        "dashboard_url": DASHBOARD_URL,
    }


def by_cli(s, deployment_id, enrolment_code):
    """Install and answer the wizard with `meridian up --params`, as a person does.

    Result 1 of plans/a-person-reaches-a-plugin, and spec/the-cli's `e2e-up`:
    the chart installed and the wizard answered by the CLI rather than by this
    runner's own HTTP calls. It runs in a container holding the binary and the
    helm and kubectl it drives, on this machine's network, so its kubeconfig
    is this machine's, and it finds the cluster's ingress controller and
    installs through it by `--host`, as a person's `meridian up` does.

    `--no-doctor`: the doctor asks the registry whether the image exists, and
    this image is the working tree's, built here and in no registry. Every
    other check is the machine's, which the rest of this run proves anyway.
    """
    import tempfile

    first_run_code = platform(
        "issue_claim_code", "--deployment", deployment_id, "--purpose", "first-run"
    ).splitlines()[-1]

    # On a database somebody else runs, the seat holders' logins its
    # administrator makes first, by the statements core prints for them
    # (serving::logins_sql; INSTALL.md): the login, then its two session
    # bounds. First run's refusal of one left out is the runner's to prove
    # (refused_by_name).
    if ROUTE != "brought" and seat_holders_missing():
        made_by_the_administrator(" ".join(
            f"CREATE ROLE {login} LOGIN PASSWORD '{EXTERNAL_PASSWORD}' IN ROLE meridian_app; "
            f"ALTER ROLE {login} SET statement_timeout = '5s'; "
            f"ALTER ROLE {login} SET jit = off;"
            for login in seat_holders_missing()))

    # Credentials never go in the params file -- the CLI refuses one that holds
    # any -- so each comes from MERIDIAN_<FIELD>, as a person's would.
    answers = the_answers()
    secret = {k: v for k, v in answers.items() if k.endswith(("password", "secret"))}
    plain = {k: v for k, v in answers.items() if k not in secret}
    params = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False)
    params.write("".join(f"{k}: {json.dumps(v)}\n" for k, v in plain.items()))
    params.close()
    os.chmod(params.name, 0o644)
    # The registry's port, in a values file as a person gives the chart
    # anything `meridian up` does not ask: `-f`.
    registry = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False)
    registry.write(f"registry:\n  hostPort: {REGISTRY_PORT}\n")
    registry.close()
    os.chmod(registry.name, 0o644)

    kubeconfig = os.environ.get("KUBECONFIG") or os.path.expanduser("~/.kube/config")
    environment = {
        "MERIDIAN_ENROLMENT_CODE": enrolment_code,
        "MERIDIAN_FIRST_RUN_CODE": first_run_code,
        **{f"MERIDIAN_{k.upper()}": v for k, v in secret.items()},
    }
    command = [
        "docker", "run", "--rm", "--network", "host",
        "--add-host", "host.docker.internal:host-gateway",
        # This machine's `.localhost` is the VM's here, where the controller
        # listens too; the container has no resolver for it.
        "--add-host", f"{HOST}:127.0.0.1",
        "-v", f"{kubeconfig}:/kube/config:ro", "-e", "KUBECONFIG=/kube/config",
        "-v", f"{os.path.abspath(CHART)}:/chart:ro",
        "-v", f"{params.name}:/params.yaml:ro",
        "-v", f"{registry.name}:/registry.yaml:ro",
        *[flag for name in environment for flag in ("-e", name)],
        CLI_IMAGE, "up",
        "--namespace", NAMESPACE, "--release", RELEASE, "--chart", "/chart",
        "--id", deployment_id, "--platform", PLATFORM_FROM_POD,
        *(["--image", IMAGE] if IMAGE else []),
        "--params", "/params.yaml", "-f", "/registry.yaml",
        "--host", HOST, "--development", "--no-doctor",
        # Plain HTTP and no certificate, as the runner's own install: for testing.
        "--plain-http",
    ]
    done = subprocess.run(
        command, capture_output=True, text=True, errors="replace", env={**os.environ, **environment}
    )
    os.unlink(params.name)
    os.unlink(registry.name)
    for line in (done.stdout + done.stderr).splitlines():
        print(f"    | {line}", flush=True)
    s.check(done.returncode == 0, f"meridian up finished: exit {done.returncode}")
    s.check(
        "administers this deployment" in done.stdout,
        "and said who administers the deployment it configured",
    )
    held = platform_psql(
        f"select fingerprint from domain_deploymentkey where deployment_id = '{deployment_id}'"
    )
    s.check(bool(held), "the platform holds the key the conductor enrolled")


def apply(manifest):
    """A manifest applied in this run's namespace."""
    done = subprocess.run(
        ["kubectl", "--namespace", NAMESPACE, "apply", "-f", "-"],
        input=manifest, capture_output=True, text=True,
    errors="replace", )
    if done.returncode != 0:
        raise SystemExit(f"kubectl apply failed\n{done.stdout}\n{done.stderr}")


def every_container_ready(listing):
    """Whether `kubectl get pods --no-headers` lists a pod, and every pod it
    lists has all its containers ready: 1/1, or 2/2 where the database's pod
    has its archive beside it."""
    counts = [line.split()[1].split("/") for line in listing.splitlines() if len(line.split()) > 1]
    return bool(counts) and all(len(count) == 2 and count[0] == count[1] for count in counts)


def wait_for(what, ready, seconds=420):
    """Wait until `ready()` answers something true, and answer what it
    answered: a reading taken again later can differ from the one that
    ended the wait."""
    for _ in range(seconds):
        try:
            said = ready()
            if said:
                return said
        except Exception:
            pass
        time.sleep(1)
    raise SystemExit(f"{what} never happened")


def rolled_out(s, what, seconds=600):
    """After an upgrade, every Deployment and StatefulSet of the release
    rolled out, as `meridian upgrade-deployment` waits for it before it says
    the upgrade is done (e2e/cluster/rollout.py), not only Available;
    checked, and says whether."""
    def left():
        items = {kind: json.loads(kubectl("get", kind, "-l", f"app.kubernetes.io/instance={RELEASE}",
                                          "-o", "json"))["items"]
                 for kind in ("deployments", "statefulsets")}
        return rollout.unfinished(items["deployments"], items["statefulsets"])
    said = ["not read"]
    for _ in range(seconds // 5):
        try:
            said = left()
        except SystemExit as failed:
            said = [str(failed)[:200]]
        if not said:
            break
        time.sleep(5)
    s.check(not said, f"{what}: every workload of the release rolled out"
            + (f"; not: {'; '.join(said[:4])}" if said else ""))
    return not said


def schemas_now(ask=psql):
    """Each store's schema version, as its migration table holds it now."""
    return rollout.schemas_read(ask(rollout.SCHEMAS_SQL))


def moved_by_the_upgrade(s, before, ask=psql, what=""):
    """The stores whose schema the upgrade moved since `before`
    (schemas_now, read before it), which a rollback to the release before
    does not serve: those the rollback arms are ruled for (rollout.py,
    RULED_AHEAD), and each one's migration rows as the upgrade left them.
    Every moved store is said first. A store moved that is not ruled fails
    here, by name, and None is answered: the arm ends there, before its
    rollback, rather than wait on a state no ruling names to the job's
    limit (amendment 5 of 2026-12-12)."""
    now = schemas_now(ask)
    if not before or not now:
        s.note(f"{what}the stores' schema versions were not read (before the upgrade: {before or 'none'}; "
               f"now: {now or 'none'}): the rollback is held to every workload rolled out")
    moved = rollout.schemas_moved(before, now)
    if moved:
        s.note(f"{what}the upgrade moved: " + ", ".join(f"{store} {before[store]} to {now[store]}" for store in moved)
               + "; the release before refuses to start on it")
    for store in rollout.not_ruled(moved):
        s.check(False, f"{what}the upgrade moved the {store} store's schema ({before[store]} to {now[store]}), and "
                f"a rollback across a {store} migration is not ruled yet: only the "
                f"{', '.join(rollout.RULED_AHEAD)} stores' are (e2e/cluster/rollout.py, RULED_AHEAD; v33 item 2). "
                f"It is ruled before its change goes to CI; the arm ends here, before its rollback")
    if rollout.not_ruled(moved):
        return None
    if moved:
        s.note(f"{what}the rollback is held to that, as ruled for {', '.join(rollout.held_back(moved))} (rollout.py)")
    return {store: (now[store], ask(rollout.migrations_sql(store))) for store in moved}


# The generation floor as each arm holds it, by (namespace, fullname)
# (rollout.FloorHeld): its data at the arm's write, and the config
# database's identity at each look.
FLOOR_WRITTEN = {}


def control_identity(ask=psql, seconds=60):
    """The config database's identity as a member's look reads it
    (rollout.IDENTITY_SQL), asked until it answers one, within `seconds`:
    "" where it never did (not answering, or in recovery)."""
    for _ in range(seconds):
        said = ask(rollout.IDENTITY_SQL)
        if said:
            return said
        time.sleep(1)
    return ""


def floor_found(schemas, namespace=None, full=None, ask=psql):
    """The generation floor read before an arm's upgrade, with each store's
    schema version then (`schemas`, schemas_now) and, after it, the config
    database's identity: the raises it lists, the last of which the upgrade
    that applies config's 0044 repeats once (rollout.ruled_repeat). Nothing
    where the chart has no floor."""
    if rollout.floor_carried(CHART):
        where = (namespace or NAMESPACE, full or FULL)
        arm = FLOOR_WRITTEN.setdefault(where, rollout.FloorHeld())
        arm.found(rollout.floor_asked(*where), schemas)
        arm.saw(control_identity(ask))


def floor_held(s, what, written=False, namespace=None, full=None, release=None, ask=psql, rolled_back=False):
    """The generation floor, where this checkout's chart carries it
    (rollout.floor_carried): written now if `written` -- where no member
    with a lease raised it yet; where one did, its raise for the first
    identity is held to (floor 2 with one entry, the config database at one
    identity) -- and held to standing against what was written, its
    release's (rollout.floor_stands), with the config database's identity
    read at each look (`ask`): a raise added names an identity it was seen
    at since, and where a member with a lease raised, the identity now is
    one listed while this chart's members run (not `rolled_back`). The right
    to it is held with it (rollout.floor_grant). Nothing where the chart has
    none."""
    if not rollout.floor_carried(CHART):
        return
    where = (namespace or NAMESPACE, full or FULL)
    said = rollout.floor_asked(*where, write=written)
    arm = FLOOR_WRITTEN.setdefault(where, rollout.FloorHeld())
    # A member with a lease started on this chart where the floor the arm
    # holds lists a raise.
    data = rollout.floor_data(said)[0] if written else arm.held
    leased = bool(data and "raises" in data) and not rolled_back
    left = arm.faults(said, release or RELEASE, control_identity(ask), written, leased,
                      schemas_now(ask) if written else None)
    if written and arm.unread:
        s.note(f"{what}: not judged, whether the floor's last raise had to be repeated: not read: "
               f"{'; '.join(arm.unread)}")
    if written and arm.unheld:
        s.note(f"{what}: not judged, whether the floor still lists what it did before the upgrade: {arm.unheld}")
    s.check(not left, f"{what}: the generation floor {'written and ' if written else ''}standing "
            f"({'; '.join(left) or 'as written'})")
    # With no lease the conductor alone is told it, and a rollback leaves none.
    lost, asked = rollout.floor_grant(*where, release or RELEASE, () if rolled_back else ("conductor",),
                                      not rolled_back, helm=HELM)
    s.check(not lost, f"{what}: the right to the generation floor held ({'; '.join(lost) or ', '.join(asked) or 'no pod told it'})")


def none_serving(moved, namespace=None):
    """The moved stores' workloads a rollback leaves with no copy serving
    (rollout.none_serving), from the release's Deployments now."""
    if not moved:
        return []
    done = subprocess.run(["kubectl", "--namespace", namespace or NAMESPACE, "get", "deployments", "-o", "json"],
                          capture_output=True, text=True, errors="replace")
    return rollout.none_serving(sorted(moved), json.loads(done.stdout)["items"] if done.returncode == 0 else [])


def across_the_grammar(s, what="", namespace=None, release=None):
    """Whether a rollback from this checkout onto the release as it runs
    now, the published one, crosses the bus's grammar change (rollout.py,
    BROKER_REFUSED): read before the upgrade, from what a server of its
    broker granted at its start. Counts are said, never the configuration;
    not across where no server was read."""
    def asked(*args):
        return subprocess.run(["kubectl", "--namespace", namespace or NAMESPACE, *args], capture_output=True,
                              text=True, errors="replace")
    servers = asked("get", "pods", "-l", f"app.kubernetes.io/instance={release or RELEASE},"
                    "meridian.dev/component=broker", "-o", "name").stdout.split()
    said = next((done.stdout for done in (asked("exec", server, "-c", "broker", "--", "cat", "/etc/nats/nats.conf")
                                          for server in servers) if done.returncode == 0), "")
    across, granted = rollout.rolls_back_across_the_grammar(said)
    s.note(f"{what}before the upgrade: {granted}: a rollback {'crosses' if across else 'does not cross'} the bus's "
           f"grammar change")
    return across


def conductor_down(moved, across, namespace=None, release=None):
    """Whether no copy of the conductor serves the rolled-back release:
    across a config migration, as ruled (none_serving), or, `across` the
    bus's grammar change, where no pod of it on the rolled-back release is
    ready, the upgraded broker having refused it (rolled_back_as_ruled
    judged why)."""
    if "conductor" in none_serving(moved, namespace):
        return True
    if not across:
        return False
    done = subprocess.run(["kubectl", "--namespace", namespace or NAMESPACE, "get", "pods", "-l",
                           f"app.kubernetes.io/instance={release or RELEASE},meridian.dev/component=conductor",
                           "-o", "json"], capture_output=True, text=True, errors="replace")
    return not any(rollout.pod_ready(pod) and not pod["metadata"].get("deletionTimestamp")
                   and IMAGE not in [c.get("image") for c in pod.get("spec", {}).get("containers", [])]
                   for pod in (json.loads(done.stdout)["items"] if done.returncode == 0 else []))


def waiting_for_the_raise(s, what, release, namespace, seconds=300):
    """After an upgrade that applied config's 0044 with no conductor to
    raise: the street store's, the book's and the lake's upgraded pods each
    unready, saying what they wait for (rollout.not_waiting), checked, the
    words printed so the run's log keeps them. Answers why each is not."""
    left, said = {workload: ["not read"] for workload in rollout.WAITING}, {}

    def waiting():
        nonlocal left, said
        left, said = rollout.waiting_read(namespace, release, IMAGE)
        return not any(left.values())
    try:
        wait_for("the stores' members waiting for the raise", waiting, seconds=seconds)
    except SystemExit:
        pass
    for pod, line in sorted(said.items()):
        print(f"    | {pod}: {line[:500] or 'said nothing of it'}", flush=True)
    for workload, why in left.items():
        s.check(not why, f"{what}: with no conductor to raise, the {workload} workload's upgraded pod is not ready and says it "
                f"waits for the raise" + (f"; not: {'; '.join(why)}" if why else ""))
    return left


def street_taken_over(s, what, release, namespace, ask, wrote, seconds=300):
    """The street store, upgraded again over the published release's pod,
    which wrote at the token `wrote` begins with: taken over by its upgraded pod
    (rollout.not_taken_over), waited for within `seconds` and checked.
    Answers the epoch and the last sequence committed below it, or None."""
    left, now = ["not read"], None

    def taken():
        nonlocal left, now
        done = subprocess.run(["kubectl", "--namespace", namespace, "get", "pods", "-l",
                               f"app.kubernetes.io/instance={release}", "-o", "json"], capture_output=True, text=True,
                              errors="replace")
        now = rollout.street_take(ask(rollout.STREET_TAKE_SQL))
        left = rollout.not_taken_over(wrote[:2], now, [p["metadata"]["name"] for p in rollout.upgraded_pods(
            "street", json.loads(done.stdout)["items"], IMAGE)])
        return not left
    try:
        wait_for("the street store's takeover", taken, seconds=seconds)
    except SystemExit:
        pass
    s.check(not left, f"{what}: the street store taken over from the published pod by its upgraded one, a WriterTookOver "
            f"above the token it wrote at ({wrote[:2]} then {now and now['took']})" + (f"; not: {'; '.join(left)}" if left else ""))
    return None if left else (now["took"][1], now["last_below"])


def rolled_back_as_ruled(s, what, moved, release=None, namespace=None, seconds=600, across=False,
                         unraised=()):
    """After a rollback: every workload of the release rolled out
    (rolled_out), or, where the upgrade moved a ruled store's schema
    (`moved`, moved_by_the_upgrade), the state ruled until v33 item 2:
    everything rolled out but that store's workload, whose pod on the
    rolled-back release is refused -- restarted, exit 1, saying its schema is
    newer than its binary understands -- its other copies still the upgraded
    release's and serving, or, for a workload in `unraised`, still waiting
    for the raise (rollout.refused_as_ruled). Waited for within the
    limit `rolled_out` has, no longer; what the refused pod said is printed,
    so the run's log keeps it.

    `across` the bus's grammar change (rollout.py, BROKER_REFUSED): every
    other workload rolled out too, or each of its pods that is not ready
    the rolled-back release's and refused by the upgraded broker, by what
    it said; nothing is restarted."""
    state, left, said = rollout.rollback_settled(
        namespace or NAMESPACE, release or RELEASE, sorted(moved), IMAGE, seconds, across=across,
        unraised=unraised)
    for pod, lines in sorted(said.items()):
        print("\n".join(f"    | {pod}: {line[:300]}" for line in lines.splitlines()[-12:]), flush=True)
    if state == "refused as ruled" and across:
        s.check(True, f"{what}, across the bus's grammar change: every workload of the release rolled out, or each "
                f"of its pods that is not ready held to its reason by what it said, a schema ahead of it"
                f"{' (' + ', '.join(rollout.RULED_AHEAD[store] for store in sorted(moved)) + ', as ruled)' if moved else ''}"
                f" or {rollout.REFUSED_BY_THE_UPGRADED_BROKER}, and any waiting on one of those; nothing restarted "
                f"({'; '.join(left[:6])}; {'; '.join(rollout.refusal_said(said)[:8])})")
    elif state == "refused as ruled":
        s.check(True, f"{what}: every workload of the release rolled out but the "
                f"{', '.join(rollout.RULED_AHEAD[store] for store in sorted(moved))}'s, refused on a schema ahead "
                f"of it with exit 1 and its upgraded copies, as its strategy keeps them, serving"
                f"{' or still waiting for the raise' if unraised else ''}, and any that "
                f"waits on one with none serving up and not ready, as ruled until v33 item 2 "
                f"({'; '.join(left[:2])}; {'; '.join(rollout.refusal_said(said)[:2])})")
    else:
        s.check(state == "rolled out", f"{what}: every workload of the release rolled out"
                + (f"; not: {'; '.join(left[:4])}" if left else ""))
    return state


def migrated_nothing(s, what, moved, ask=psql):
    """After the upgrade made again over a rollback across `moved`
    (moved_by_the_upgrade): each store's schema where the first upgrade left
    it, its migration rows the same ones, so the migration Job applied
    nothing."""
    now = schemas_now(ask)
    for store, (at, rows) in sorted(moved.items()):
        again = ask(rollout.migrations_sql(store))
        s.check(now.get(store) == at and bool(rows) and again == rows,
                f"{what}: the {store} store's schema is where the first upgrade left it, at {at}, and its "
                f"migration applied nothing again ({rows or 'not read'}; now {again or 'not read'})")


def published_chart(s):
    """The published chart, as `helm` is given it, at E2E_UPGRADE_VERSION
    or its latest: kept in PUBLISHED."""
    version = UPGRADE_VERSION or next(
        line.split(":", 1)[1].strip().strip('"')
        for line in run(HELM, "show", "chart", UPGRADE_FROM).splitlines()
        if line.startswith("version:")
    )
    s.note(f"from {UPGRADE_FROM} {version}")
    PUBLISHED[:] = [UPGRADE_FROM, "--version", version]
    return list(PUBLISHED)


def main():
    s = Scorecard()

    wait_for(
        "the platform",
        lambda: urllib.request.urlopen(f"{PLATFORM_FROM_HERE}/health").status == 200,
        seconds=120,
    )

    if HOST_PATHS:
        if not (UPGRADE_FROM and IMAGE):
            raise SystemExit("E2E_HOST_PATHS needs E2E_UPGRADE_FROM and E2E_IMAGE")
        published_chart(s)
        on_host_paths(s)
        return verdict(s)

    print("A: a deployment on the platform, with no key and no person", flush=True)
    deployment_id = platform(
        "register_deployment", "--organisation", "E2E", "--deployment", f"{RELEASE}-{RUN}"
    ).splitlines()[-1]
    s.check(deployment_id.startswith("DEP-"), f"registered {deployment_id}")
    enrolment_code = platform(
        "issue_enrolment_code", "--deployment", deployment_id
    ).splitlines()[-1]
    s.check(enrolment_code.startswith("ENR-"), "and it has an enrolment code to carry")

    if ENFORCED_INSTALL:
        enforced_install(s)

    if DRIVER == "cli":
        print("B-E: meridian up, answering the wizard from a file", flush=True)
        by_cli(s, deployment_id, enrolment_code)
    else:
        print("B: installed, carrying only those two values", flush=True)
        run("kubectl", "create", "namespace", NAMESPACE)
        # A new namespace's default service account is made by a controller
        # a moment later, and a pod asking for it before then is refused: the
        # install's hooks would wait on pods that were never made.
        wait_for(
            f"the default service account in {NAMESPACE}",
            lambda: subprocess.run(
                ["kubectl", "--namespace", NAMESPACE, "get", "serviceaccount", "default"],
                capture_output=True,
            ).returncode == 0,
            seconds=120,
        )
        s.note(f"{NAMESPACE} has its default service account")
        values = [
            "--set", f"deployment.id={deployment_id}",
            "--set", f"deployment.enrolmentCode={enrolment_code}",
            "--set", f"platform.address={PLATFORM_FROM_POD}",
        ]
        if ROUTE != "brought" and EXTERNAL_CA:
            # The firm's database under its own CA: the CA in a Secret of
            # the firm's, named to the chart.
            run("kubectl", "--namespace", NAMESPACE, "create", "secret", "generic",
                "e2e-database-ca", f"--from-file=ca.crt={EXTERNAL_CA}")
            values += ["--set", "database.caSecret=e2e-database-ca"]
        chart = [CHART]
        if UPGRADE_FROM:
            # The published chart, with the image it was published beside:
            # what a deployment made before this checkout is running.
            chart = published_chart(s)
        elif IMAGE:
            repository, _, tag = IMAGE.rpartition(":")
            values += ["--set", f"image.repository={repository}", "--set", f"image.tag={tag}"]
        values += [
            # For development: the live shape is part of what this run proves.
            "--set", "development=true",
            "--set", "ingress.enabled=true",
            "--set", f"ingress.host={HOST}",
            "--set", f"ingress.className={INGRESS_CLASS}",
            # Plain HTTP, which the chart serves only when told and only for
            # testing: this run reaches Traefik on :80 (task kernel/a-
            # development-deployment-serves-https, ruling 3).
            "--set", "ingress.plainHttp=true",
            "--set", f"registry.hostPort={REGISTRY_PORT}",
        ]
        if ACCESS_RULES_HERE:
            values += [arg for n, rule in enumerate(ACCESS_RULES)
                       for arg in ("--set", f"database.brought.pgHba[{n}]={rule}")]
        if UPGRADE_BACKUPS:
            apply(f"""
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {{name: {UPGRADE_BACKUP_CLAIM}}}
spec:
  accessModes: [ReadWriteOnce]
  resources: {{requests: {{storage: 1Gi}}}}
""")
            values += ["--set", f"backup.recipient={UPGRADE_RECIPIENT}",
                       "--set", f"backup.existingClaim={UPGRADE_BACKUP_CLAIM}",
                       "--set", "backup.keep=1", "--set", "backup.walArchive.enabled=true"]
        if UPGRADE_FROM and IMAGE:
            values += ["--set", f"sidecars[0].instanceId={STORE_INSTANCE}", "--set", "sidecars[0].roles={custody}",
                       "--set", f"sidecars[0].plugin.image={IMAGE}", "--set", "sidecars[0].plugin.pullPolicy=IfNotPresent",
                       "--set", "sidecars[0].plugin.args={sh,-c,exec sleep infinity}"]
        run(HELM, "upgrade", "--install", RELEASE, *chart, "--namespace", NAMESPACE, *values)

        wait_for(
            "the dashboard",
            lambda: "1/1" in kubectl("get", "pods", "-l", "meridian.dev/component=dashboard", "--no-headers"),
        )
        s.check(True, "the dashboard is up")

        # Through the Ingress: the controller takes a moment to read it.
        wait_for(
            "the dashboard through the Ingress",
            lambda: opened(f"{WIZARD}/healthz").status == 200,
        )
        s.check(True, f"the dashboard answers at {WIZARD}, through the cluster's ingress controller")

        print("C: the conductor enrolled its own key", flush=True)
        wait_for(
            "enrolment",
            lambda: "not registered"
            not in opened(f"{WIZARD}/first-run").read().decode(),
            seconds=180,
        )
        page = opened(f"{WIZARD}/first-run").read().decode()
        # Requirement 8, and the reason it exists: an administrator comparing
        # the two is how a code somebody else spent is noticed. Both sides are
        # asked here, which no other test does -- the stand-in platform simply
        # returns a fingerprint the runner already knows.
        held = platform_psql(
            f"select fingerprint from domain_deploymentkey "
            f"where deployment_id = '{deployment_id}'"
        )
        s.note(f"the platform holds {held}")
        s.check(bool(held), "the platform holds a key nobody handled")
        s.check(held in page, "and the wizard shows that same fingerprint")

        print("D: the wizard, opened with a first-run code", flush=True)
        first_run_code = platform(
            "issue_claim_code", "--deployment", deployment_id, "--purpose", "first-run"
        ).splitlines()[-1]
        cookies = {}
        status, page = post("/first-run/claim", {"code": first_run_code}, cookies)
        # Redeeming is a signed call through the conductor, so a yes here is
        # the platform verifying a signature against the key it registered.
        # Nothing else in this run proves enrolment as directly.
        s.check(status == 303, f"the code is redeemed, so the signature held: {status}")

        print(
            f"E: applied, on a database it {'brings' if ROUTE == 'brought' else 'was pointed at'}, "
            f"signing people in with {dict(local='an account it holds', ldap='the firm LDAP', oidc='the firm provider')[SIGN_IN]}",
            flush=True,
        )
        answers = the_answers()
        passes = "Everything answered so far passes"
        if SIGN_IN == "ldap":
            # The check binds to the directory from the Job, in the cluster,
            # as the dashboard will. Until 2026-09-25 it dialled nothing and
            # passed this; a wrong password was found by the first sign-in.
            wrong = {**answers, "ldap_bind_password": "not-the-bind-password"}
            status, page = post("/first-run/check", wrong, cookies)
            s.check(
                passes not in page and "could not sign in to the directory" in page,
                "a wrong bind password is refused before anything is written",
            )
        if SIGN_IN == "oidc":
            # Read from the pod, as the dashboard will: the discovery
            # document names its issuer, and one character off is another.
            wrong = {**answers, "oidc_issuer": IDP_ISSUER + "/"}
            status, page = post("/first-run/check", wrong, cookies)
            import re

            # The findings, not the page: the form itself has an issuer field.
            findings = re.findall(r"<li>([^<]*)</li>", page)
            s.note(f"findings: {findings}")
            s.check(
                passes not in page and any("issuer" in f for f in findings),
                "an issuer the provider does not call itself is refused before anything is written",
            )
        if ROUTE != "brought":
            refused_by_name(s, cookies)
        status, page = post("/first-run/check", answers, cookies)
        if passes not in page:
            import re

            # What the check found, or the run says only that it failed.
            s.note(f"findings: {re.findall(r'<li>([^<]*)</li>', page)} ({status})")
        s.check(passes in page, "the answers pass")
        status, page = post("/first-run/apply", answers, cookies)
        if "administers this deployment" not in page:
            import re as _re

            s.note(f"page: {_re.sub(r'<[^>]*>', ' ', page)[:400]}")
        s.check("administers this deployment" in page, "applied, and it names who administers it")

    print("F: the database", flush=True)
    if ROUTE == "brought":
        wait_for(
            "the database",
            lambda: every_container_ready(
                kubectl("get", "pods", "-l", "meridian.dev/component=database", "--no-headers")),
            seconds=300,
        )
        s.check(True, "a Postgres that did not exist before the wizard is running")
    else:
        s.check(
            kubectl("get", "pods", "-l", "meridian.dev/component=database", "--no-headers") == "",
            "the Postgres this chart could have brought was left at zero, unasked for",
        )
    if ROUTE != "brought" and EXTERNAL_CA:
        # Every connection the deployment holds to it is over TLS, verified
        # against the CA it was given by the name it reached the server at;
        # none in the clear.
        def counted():
            said = psql(
                "select count(*) filter (where s.ssl) || '|' || count(*) filter (where not s.ssl) "
                "from pg_stat_activity a join pg_stat_ssl s using (pid) "
                "where a.usename like 'meridian\\_%' and a.client_addr is not null")
            return said if said and not said.startswith("0|") else ""

        # The reading that ended the wait, never a second one: between two
        # reads every pooled connection can be idle-closed and the count
        # read as none (CI run 43179029235, int('')).
        said = wait_for("the deployment's connections to the external database", counted, seconds=120)
        secured, clear = (int(n) for n in said.split("|"))
        s.check(secured > 0 and clear == 0,
                f"the external database under a private CA: {secured} connections over TLS, "
                f"verified by database.caSecret's CA, {clear} in the clear")
    roles = psql("select rolname from pg_roles where rolname like 'meridian\\_%'")
    s.note(f"roles: {roles.split()}")
    s.check(
        "meridian_app" in roles and "meridian_migrate" in roles,
        "with both roles" + (" made" if ROUTE == "brought" else " it was pointed at"),
    )
    s.check(
        psql("select has_schema_privilege('meridian_app','public','CREATE')") == "f",
        "and the serving role may not create tables",
    )
    if ACCESS_RULES_HERE:
        access_rules(s)

    footprint(s)
    if not UPGRADE_FROM:
        restricted(s)

    print("G: the administrator the wizard named", flush=True)
    # The thing no other test here can reach: the Job wrote the name into a
    # Secret, the chart handed it to the conductor, and the conductor wrote
    # the permission when it restarted onto the store it had just been given.
    wait_for(
        "the permission",
        unless_the_migrate_failed(
            lambda: "deployment-admin" in psql("select access_group_id from config_permission")),
        seconds=300,
    )
    groups = psql("select logins, directory_groups from config_user_group")
    s.note(f"user groups: {groups}")
    s.check(
        WAY_IN["granted"] in groups,
        f"{WAY_IN['granted']}, as the wizard named it, holds deployment admin",
    )

    print("H: and they sign in, which is what the permission was for", flush=True)
    # G is a row. A row was what the compose run asserted for weeks while the
    # account it named did not exist, so nobody could have used it. This is
    # the dashboard in its target configuration, on this cluster, checking a
    # password against the hash the Job wrote and the store the chart gave it.
    # Through the Ingress, which reaches whichever dashboard pod is running:
    # a port-forward to one that apply restarted used to exit, and waiting on
    # it was 300 seconds of asking a closed port.

    def signing_in():
        # Out of first run, which looks different by the way in: a form for
        # a password, or a redirect to the provider.
        status, away, page = fetch("GET", f"{WIZARD}/sign-in", {})
        if WAY_IN["by"] == "password":
            return 'name="password"' in page
        return status in (302, 303) and (away or "").startswith(IDP_ISSUER)

    wait_for("the dashboard, out of first run", unless_the_migrate_failed(signing_in), seconds=300)
    def signed_in(name, password):
        if WAY_IN["by"] == "redirect":
            return sign_in_at_provider(name)
        session = {}
        status, _ = post("/sign-in", {"name": name, "password": password}, session)
        return status, session

    name, password = WAY_IN["administrator"]
    who = name or "the provider's person"
    if WAY_IN["by"] == "password":
        status, _ = post("/sign-in", {"name": name, "password": "not-the-password"}, {})
        s.check(status == 401, f"a wrong password for {name} is refused: {status}")
    status, session = signed_in(name, password)
    s.check(status == 303 and bool(session), f"{who} signs in and holds a session: {status}")
    home = get("/", session)
    published = bool(UPGRADE_FROM)
    if not administers(home, published):
        import re

        s.note(f"home: {re.sub(r'<[^>]*>', ' ', home.split('</style>')[-1])[:300]}")
    s.check(administers(home, published), f"and home says {who} administers it")
    if WAY_IN["somebody_else"]:
        # In the directory, so in; not in the group, so not an
        # administrator. Without this, a permission granted to everybody
        # who signs in passes every check above.
        name, password = WAY_IN["somebody_else"]
        status, session = signed_in(name, password)
        s.check(status == 303 and bool(session), f"{name} signs in too: {status}")
        s.check(
            not administers(get("/", session), published),
            f"and is not an administrator, being outside the group the wizard named",
        )
    if SIGN_IN == "oidc" and not UPGRADE_FROM:
        staying.stays_signed_in(s, fetch, psql, WIZARD)

    if UPGRADE_FROM:
        # A plugin as the launcher leaves one, made before the upgrade so the
        # upgrade's revision is rendered while the broker holds its credential.
        settled = published_again(s)
        launched_stand_in(s)
        held = co_owned(s)
        told_by_helms_own_entry(s)
        owned = volume_owners()
        s.check(owned["conductor"] == PUBLISHED_USERS["conductor"]
                and (ROUTE != "brought" or owned.get("database") == PUBLISHED_USERS["database"]),
                f"before the upgrade: the conductor and the database run as the published chart runs them ({owned})")
        backed = backed_up_before(s) if UPGRADE_BACKUPS else None
        stored = stored_before(s) if IMAGE else None
        pushed_before(s)
        schemas = schemas_now()
        across = across_the_grammar(s)
        floor_found(schemas)
        logins = broker_logins_held(s)
        upgraded(s)
        logins.upgraded()
        kept_by_the_first_upgrade(s, held)
        owned_after_the_upgrade(s, owned)
        if backed is not None:
            backed_up_after(s, backed)
        if stored is not None:
            stored_after(s, stored)
            if backed is not None:
                backed_up_with_storage(s)
        registry_after_the_upgrade(s)
        # Held once every pod is this checkout's chart's: the published
        # chart's were rendered before the restricted defaults.
        restricted(s)
        # The lake's rows partitioned by the upgrade's own migration (step
        # 3d, stage T; the resilience spec's section 15, the online
        # conversions): `lake_row` a partitioned table over what the release
        # before kept. That every read answers each row once while its
        # writer copies them behind, under write load, is the lake's own
        # test against Postgres (lake_rows_are_partitioned_online_under_
        # write_load_with_equal_answers): this install holds no rows to read.
        kind = psql("select relkind from pg_class where relname = 'lake_row' "
                    "and relnamespace = 'public'::regnamespace")
        s.check(kind.strip() == "p",
                f"after the upgrade the lake's rows are a partitioned table ({kind.strip() or 'not read'})")
        # And the deployment it upgraded is the same one: the administrator
        # the wizard named signs in to the new version.
        status, session = signed_in(*WAY_IN["administrator"])
        s.check(
            status == 303 and ADMIN_HOME in get("/", session),
            f"after the upgrade {who} signs in, and is still a deployment admin: {status}",
        )
        rolled_back(s)
        logins.upgraded_over_itself()
        not_walked_again(s)
        rolled_back_to_published(s, settled, owned, schemas, session, across, logins)
        return verdict(s)

    if WAY_IN["by"] == "password":
        print("I: and in a real browser", flush=True)
        # Everything above is an HTTP client copying a cookie by hand, which
        # proves the server's half. This is Chromium keeping and sending the
        # cookie itself, honouring HttpOnly and SameSite, and carrying the
        # sign-out form's token. In the cluster, as a pod, reaching the Service
        # and opening the dashboard at its own address, forwarded to it in the
        # pod: a sign-in is taken only from the dashboard's own page. Not on the
        # provider's branch: its way back is the runner's forward, not a pod's.
        name, password = WAY_IN["administrator"]
        kubectl("delete", "pod", "e2e-browser", "--ignore-not-found", "--wait")
        kubectl(
            "run", "e2e-browser", f"--image={BROWSER_IMAGE}",
            "--image-pull-policy=Never", "--restart=Never",
            f"--env=E2E_DASHBOARD=http://{RELEASE}-meridian-runtime-dashboard", f"--env=E2E_HOST={HOST}",
            f"--env=E2E_NAME={name}", f"--env=E2E_PASSWORD={password}",
            "--overrides=" + json.dumps({"spec": {"hostAliases": [{"ip": "127.0.0.1", "hostnames": [HOST]}]}}))
        phase = ""
        for _ in range(300):
            phase = kubectl("get", "pod", "e2e-browser", "-o", "jsonpath={.status.phase}")
            if phase in ("Succeeded", "Failed"):
                break
            time.sleep(1)
        for line in kubectl("logs", "e2e-browser").splitlines():
            print(f"    {line}" if line else "", flush=True)
        s.check(phase == "Succeeded", f"the browser's checks held: {phase or 'it never ran'}")

    print("T: a terminal connects, as the person running it", flush=True)
    # W6.13 and W6.14. The loopback redirect needs the terminal and the
    # browser on one machine, and a pod is one: its containers share
    # 127.0.0.1. So they run together, with a forwarder to the dashboard on
    # the port the dashboard thinks is its address -- which is also what
    # lets a provider's redirect back land in here, on every branch. The
    # terminal is the real CLI where this run has its image (E2E_DRIVER=cli,
    # meridian-cli's `make e2e-up`) and a stand-in for it where it does not.
    name, password = WAY_IN["administrator"]
    real_cli = DRIVER == "cli"
    kubectl("delete", "pod", "e2e-terminal", "--ignore-not-found", "--wait")
    cli_container = f"""
    - name: cli
      image: {CLI_IMAGE}
      imagePullPolicy: Never
      env: [{{name: XDG_CONFIG_HOME, value: /shared/config}}]
      volumeMounts: [{{name: shared, mountPath: /shared}}]
      command:
        - sh
        - -c
        - |
          i=0; until [ -f /shared/forwarding ] || [ $i -ge 600 ]; do sleep 0.2; i=$((i+1)); done
          meridian connect {DASHBOARD_URL} > /shared/connect-1.out 2>&1; echo "exit=$?" >> /shared/connect-1.out
          until [ -f /shared/sign-out-now ]; do sleep 1; done
          meridian sign-out > /shared/sign-out.out 2>&1; echo "exit=$?" >> /shared/sign-out.out
          until [ -f /shared/connect-again ]; do sleep 1; done
          meridian connect {DASHBOARD_URL} > /shared/connect-2.out 2>&1; echo "exit=$?" >> /shared/connect-2.out
""" if real_cli else ""
    apply(f"""
apiVersion: v1
kind: Pod
metadata: {{name: e2e-terminal}}
spec:
  restartPolicy: Never{HOST_ALIASES}
  volumes: [{{name: shared, emptyDir: {{}}}}]
  containers:
    - name: browser
      image: {BROWSER_IMAGE}
      imagePullPolicy: Never
      command: [python, /e2e/terminal.py]
      volumeMounts: [{{name: shared, mountPath: /shared}}]
      env:
        - {{name: E2E_DASHBOARD, value: "http://{INGRESS_UPSTREAM}"}}
        - {{name: E2E_HOST, value: "{HOST}"}}
        - {{name: E2E_BY, value: "{WAY_IN['by']}"}}
        - {{name: E2E_NAME, value: "{name}"}}
        - {{name: E2E_PASSWORD, value: "{password or ''}"}}
        - {{name: E2E_TERMINAL, value: "{'cli' if real_cli else 'python'}"}}
{cli_container}""")
    phase = ""
    for _ in range(420):
        phase = kubectl("get", "pod", "e2e-terminal", "-o", "jsonpath={.status.phase}")
        if phase in ("Succeeded", "Failed"):
            break
        time.sleep(1)
    for line in kubectl("logs", "e2e-terminal", "-c", "browser").splitlines():
        print(f"    {line}" if line else "", flush=True)
    s.check(
        phase == "Succeeded",
        f"a terminal connected, signed out and was ended, by {'the real CLI' if real_cli else 'a stand-in'}: "
        f"{phase or 'it never ran'}",
    )

    print("R: the deployment's own registry", flush=True)
    # spec/the-local-plugin-registry: an image put in the registry from inside
    # the cluster is pulled by the node from its own localhost, through the
    # node's proxy, with nothing configured on the node. The Job stands in for
    # the dashboard's upload, which is what will put plugins there; it carries
    # the release's label because the registry admits this release's pods and
    # nothing else.
    registry = f"{RELEASE}-meridian-runtime-registry"
    wait_for(
        "the registry",
        lambda: "1/1" in kubectl("get", "statefulset", registry, "--no-headers"),
        seconds=300,
    )
    apply(f"""
apiVersion: batch/v1
kind: Job
metadata: {{name: e2e-upload}}
spec:
  backoffLimit: 4
  template:
    metadata: {{labels: {{app.kubernetes.io/instance: {RELEASE}}}}}
    spec:
      restartPolicy: Never
      # Until the registry answers. A pod's first seconds are refused by the
      # registry's NetworkPolicy while the cluster's policy engine learns the
      # new address, so a pod that copies the moment it starts is refused
      # every time -- and each retry of the Job is a new pod with a new one.
      initContainers:
        - name: until-reachable
          image: curlimages/curl:8.10.1
          command: [sh, -c, "for i in $(seq 1 60); do curl -sf -o /dev/null http://{registry}:5000/v2/ && exit 0; sleep 1; done; exit 1"]
      containers:
        - name: copy
          image: gcr.io/go-containerregistry/crane:v0.22.1
          args: [copy, --insecure, "{PUSHED_FROM}", "{registry}:5000/e2e/busybox:1"]
""")
    wait_for(
        "the upload",
        lambda: kubectl("get", "job", "e2e-upload", "-o", "jsonpath={.status.succeeded}") == "1",
        seconds=300,
    )
    apply(f"""
apiVersion: v1
kind: Pod
metadata: {{name: e2e-pulled}}
spec:
  restartPolicy: Never
  containers:
    - name: pulled
      image: localhost:{REGISTRY_PORT}/e2e/busybox:1
      imagePullPolicy: Always
      command: [echo, pulled]
""")
    wait_for(
        "the pull",
        lambda: kubectl("get", "pod", "e2e-pulled", "-o", "jsonpath={.status.phase}")
        in ("Succeeded", "Failed"),
        seconds=180,
    )
    s.check(
        kubectl("get", "pod", "e2e-pulled", "-o", "jsonpath={.status.phase}") == "Succeeded",
        f"the node pulled localhost:{REGISTRY_PORT}/e2e/busybox:1 from the registry",
    )

    print("L: the launcher, and the broker learning what it launches", flush=True)
    # decisions/019 and the registry spec's decision 3. The launcher serving
    # means it read its template, reached the cluster's API as its own
    # account, and joined the bus with its own credential; the broker's own
    # process watching means it read the Deployments and its Secret. Launching
    # through them is section P, once uploads arrive (W8.1).
    launcher = f"deployment/{RELEASE}-meridian-runtime-launcher"
    wait_for(
        "the launcher serving",
        lambda: "the launcher is serving" in kubectl("logs", launcher),
        seconds=300,
    )
    s.check(True, "the launcher reached the cluster's API and the bus as itself")
    broker_log = kubectl("logs", f"statefulset/{RELEASE}-meridian-runtime-broker")
    s.check(
        "the broker is running" in broker_log
        and "launched plugins could not be read" not in broker_log,
        "the broker runs as its own process's child, and reads the Deployments and its Secret",
    )

    edge_storage(s)

    if SIGN_IN == "local":
        # W6.16. The only administrator's password is lost, and a code from
        # the platform is the way back: nothing is learned from the cluster
        # and no namespace is deleted. After every stage that signs in with
        # the password the wizard was given, and before P, which ends by
        # withdrawing her deployment admin (a reset is for a login holding
        # it) and upgrading the deployment, which recreates the dashboard:
        # P signs in with the new password instead.
        print("Z: a lost password, and a code from the platform the way back", flush=True)
        name, password = WAY_IN["administrator"]
        status, before = signed_in(name, password)
        s.check(status == 303 and bool(before), f"{name} holds a session before the reset: {status}")
        reset_code = platform(
            "issue_claim_code", "--deployment", deployment_id, "--purpose", "reset-local-admin"
        ).splitlines()[-1]
        renewed = "Renewed-e2e-password"
        status, _ = post(
            "/sign-in/reset",
            {"code": reset_code, "login": name, "password": renewed, "password_again": renewed},
            {},
        )
        s.check(status == 303, f"the code is redeemed and the password set: {status}")
        status, _ = post("/sign-in", {"name": name, "password": password}, {})
        s.check(status == 401, f"the lost password is refused now: {status}")
        status, after = signed_in(name, renewed)
        s.check(status == 303 and bool(after), f"the new one signs {name} in: {status}")
        if status == 303:
            WAY_IN["administrator"] = (name, renewed)
        s.check(ADMIN_HOME in get("/", after), "still a deployment admin")
        s.check(
            ADMIN_HOME not in get("/", before),
            "and the session held before the reset has ended",
        )
        status, _ = post(
            "/sign-in/reset",
            {"code": reset_code, "login": name, "password": renewed, "password_again": renewed},
            {},
        )
        s.check(status != 303, f"and the code, once spent, is refused: {status}")

    print("P: a person makes a plugin, launches it, and opens its page", flush=True)
    # Results 2 and 3 of plans/a-person-reaches-a-plugin, by the real CLI:
    # `meridian plugin new`, `connect`, `upload`, `launch` and `list`, then
    # the page in a real browser (e2e/cluster/plugin.py). The CLI builds with
    # docker as it does on a person's machine, and is given the node's own
    # daemon to do it with -- which exists on Rancher Desktop and Docker
    # Desktop, the local clusters the registry is for, and not on k3d or kind.
    if DRIVER != "cli":
        s.note("skipped: it is the real CLI's, which meridian-cli's `make e2e-up` runs")
    else:
        name, password = WAY_IN["administrator"]
        instance = PLUGIN_INSTANCE
        kubectl("delete", "pod", "e2e-plugin", "--ignore-not-found", "--wait")
        step = lambda said, command: (
            f"          {command} > /shared/{said}.out 2>&1; echo \"exit=$?\" >> /shared/{said}.out"
        )
        script = "\n".join([
            # Once the browser's forwarder answers, which `connect` goes through.
            "          i=0; until [ -f /shared/forwarding ] || [ $i -ge 600 ]; do sleep 0.2; i=$((i+1)); done",
            step("new", "meridian plugin new reference-plugin --into /shared/reference-plugin"),
            step("connect", f"meridian connect {DASHBOARD_URL}"),
            step("upload", "meridian plugin upload --dir /shared/reference-plugin"),
            step("launch", f"meridian plugin launch reference-plugin 0.1.0 --instance {instance} --yes"),
            # The copy: made the same way, with `custody` declared in its own
            # pyproject.toml, as an author declares a role.
            step("new-custody", "meridian plugin new reference-custody --into /shared/reference-custody"),
            step("declare-custody",
                 "sed -i 's/^roles = \\[\\]$/roles = [\"custody\"]/' /shared/reference-custody/pyproject.toml"
                 " && grep '^roles' /shared/reference-custody/pyproject.toml"),
            step("upload-custody", "meridian plugin upload --dir /shared/reference-custody"),
            step("launch-custody",
                 f"meridian plugin launch reference-custody 0.1.0 --instance {CUSTODY_INSTANCE} --yes"),
            step("list", "meridian plugin list"),
            # Until the browser has withdrawn her permission, whatever it asks
            # the CLI to run: the live loop's commands, each written as
            # /shared/ask/<n>.sh and answered in <n>.out with its exit.
            "          mkdir -p /shared/ask",
            "          until [ -f /shared/list-again ]; do",
            "            for asked in /shared/ask/*.sh; do",
            "              [ -e \"$asked\" ] || continue",
            "              sh \"$asked\" > \"${asked%.sh}.tmp\" 2>&1; echo \"exit=$?\" >> \"${asked%.sh}.tmp\"",
            "              mv \"${asked%.sh}.tmp\" \"${asked%.sh}.out\"; rm \"$asked\"",
            "            done",
            "            sleep 0.2",
            "          done",
            # Then: the same session.
            step("list-again", "meridian plugin list"),
        ])
        apply(f"""
apiVersion: v1
kind: Pod
metadata: {{name: e2e-plugin}}
spec:
  restartPolicy: Never{HOST_ALIASES}
  volumes:
    - {{name: shared, emptyDir: {{}}}}
    - {{name: docker, hostPath: {{path: /var/run/docker.sock, type: Socket}}}}
  containers:
    - name: browser
      image: {BROWSER_IMAGE}
      imagePullPolicy: Never
      command: [python, /e2e/plugin.py]
      volumeMounts: [{{name: shared, mountPath: /shared}}]
      env:
        - {{name: E2E_DASHBOARD, value: "http://{INGRESS_UPSTREAM}"}}
        - {{name: E2E_HOST, value: "{HOST}"}}
        - {{name: E2E_BY, value: "{WAY_IN['by']}"}}
        - {{name: E2E_NAME, value: "{name}"}}
        - {{name: E2E_PASSWORD, value: "{password or ''}"}}
        - {{name: E2E_INSTANCE, value: "{instance}"}}
        - {{name: E2E_CUSTODY_INSTANCE, value: "{CUSTODY_INSTANCE}"}}
    - name: cli
      image: {CLI_IMAGE}
      imagePullPolicy: Never
      env: [{{name: XDG_CONFIG_HOME, value: /shared/config}}]
      volumeMounts:
        - {{name: shared, mountPath: /shared}}
        - {{name: docker, mountPath: /var/run/docker.sock}}
      command:
        - sh
        - -c
        - |
{script}
""")
        # Up means available: its sidecar registered with the broker's new
        # credential and its plugin reported. Then the browser is told.
        deployments = [f"{RELEASE}-meridian-runtime-plugin-{each}" for each in (instance, CUSTODY_INSTANCE)]
        up = False
        for _ in range(1200):
            phase = kubectl("get", "pod", "e2e-plugin", "-o", "jsonpath={.status.phase}")
            if phase in ("Succeeded", "Failed"):
                break
            available = [
                kubectl("get", "deployment", each, "--ignore-not-found",
                        "-o", "jsonpath={.status.availableReplicas}")
                for each in deployments
            ]
            if available == ["1", "1"]:
                up = True
                break
            time.sleep(1)
        s.check(up, f"the launcher made {' and '.join(deployments)}, and they came up")
        if up:
            # decisions/028: the custody copy holds an edge role, so the
            # launcher made its instance's claim, labelled with its plugin,
            # and its pod mounts it; the reference plugin holds none.
            claim = f"{RELEASE}-meridian-runtime-storage-{CUSTODY_INSTANCE}"
            held = json.loads(kubectl("get", "pvc", claim, "--ignore-not-found", "-o", "json") or "{}")
            s.check(
                held.get("status", {}).get("phase") == "Bound"
                and held["metadata"]["labels"].get("meridian.dev/plugin") == "reference-custody",
                f"the custody plugin's storage, {claim}, is made, bound and its plugin's: "
                f"{held.get('status', {}).get('phase', 'absent')}",
            )
            volumes = kubectl("get", "deployment", deployments[1], "-o",
                              "jsonpath={.spec.template.spec.volumes[*].persistentVolumeClaim.claimName}")
            s.check(volumes == claim, f"and its pod mounts that claim and no other: {volumes or 'none'}")
            s.check(
                kubectl("get", "pvc", f"{RELEASE}-meridian-runtime-storage-{instance}",
                        "--ignore-not-found", "-o", "name") == "",
                "the reference plugin, holding no edge role, has no storage",
            )
        if up:
            kubectl("exec", "e2e-plugin", "-c", "browser", "--", "touch", "/shared/open-now")
        phase = ""
        for _ in range(600):
            phase = kubectl("get", "pod", "e2e-plugin", "-o", "jsonpath={.status.phase}")
            if phase in ("Succeeded", "Failed"):
                break
            time.sleep(1)
        for line in kubectl("logs", "e2e-plugin", "-c", "browser").splitlines():
            print(f"    {line}" if line else "", flush=True)
        s.check(
            phase == "Succeeded",
            f"the reference plugin and its custody copy were made, uploaded, launched and "
            f"opened, acting-for decided, and the terminal's session held to its permission: "
            f"{phase or 'it never ran'}",
        )
        # And turned off: the launcher, restarted by the upgrade, removes what
        # it made live, and the chart no longer renders the live shape for it
        # (spec/live-plugin-development, ruling 2). Last, since the upgrade
        # restarts the dashboard and every session with it.
        live_deployment = f"{RELEASE}-meridian-runtime-plugin-reference-live"
        was_live = kubectl("get", "deployment", live_deployment, "--ignore-not-found", "-o", "name")
        s.check(bool(was_live), f"{live_deployment} ran while the deployment was for development")
        run("helm", "upgrade", RELEASE, CHART, "--namespace", NAMESPACE,
            "--reuse-values", "--set", "development=false")
        gone = False
        for _ in range(300):
            if not kubectl("get", "deployment", live_deployment, "--ignore-not-found", "-o", "name"):
                gone = True
                break
            time.sleep(1)
        s.check(gone, "turned off, the live instance is removed by the restarted launcher")
        rolled_out(s, "turned off")
        template = kubectl("get", "configmap", f"{RELEASE}-meridian-runtime-launcher-template", "-o", "json")
        s.check("plugin-live.json" not in template, "and the launcher holds no live shape to make")
        s.check(
            kubectl("get", "deployment", f"{RELEASE}-meridian-runtime-plugin-{instance}",
                    "--ignore-not-found", "-o", "name") != "",
            "while the plugins launched as versions keep running",
        )
        if phase != "Succeeded" or not up:
            # For reading, and never the reason the run stops: the plugin
            # may not exist to be read.
            for deployment, container in [(d, c) for d in deployments for c in ("sidecar", "plugin")]:
                s.note(f"{deployment}, {container}:")
                try:
                    said = kubectl("logs", f"deployment/{deployment}", "-c", container, "--tail=40")
                except SystemExit as failed:
                    said = str(failed)
                for line in said.splitlines():
                    print(f"      {line}", flush=True)

    if METRICS_PORT and DRIVER != "cli":
        observed(s)
    return verdict(s)


def edge_storage(s):
    """decisions/028, as the chart installed it: the launcher holds an edge
    plugin's shape and the claim it makes, and, where the cluster has
    ValidatingAdmissionPolicy, a plugin's pod mounting any storage but its
    own instance's claim, or that claim without an edge role, is refused.

    Asked of the API server by server-side dry run, so nothing is made: a
    pod carrying the plugin label, a sidecar holding the roles, and the
    volume under test. Launching an edge plugin for real is section P's.
    """
    print("S: an edge plugin's storage, and the policy on plugin pods", flush=True)
    template = json.loads(kubectl(
        "get", "configmap", f"{RELEASE}-meridian-runtime-launcher-template", "-o", "json"))["data"]
    s.check(
        {"plugin-storage.json", "claim.json"} <= set(template),
        f"the launcher holds an edge plugin's shape and its claim: {sorted(template)}",
    )
    policy = f"{RELEASE}-meridian-runtime-plugin-storage"
    if not subprocess.run(["kubectl", "get", "validatingadmissionpolicy", policy],
                          capture_output=True).returncode == 0:
        s.note("skipped the policy: this cluster has no ValidatingAdmissionPolicy (before 1.30)")
        return
    own = f"{RELEASE}-meridian-runtime-storage-e2e-edge"

    def admitted(roles, volume):
        manifest = json.dumps({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "e2e-edge", "labels": {
                "meridian.dev/component": "sidecar", "meridian.dev/instance": "e2e-edge"}},
            "spec": {
                "containers": [
                    {"name": "sidecar", "image": "busybox:1",
                     "env": [{"name": "MERIDIAN_PLUGIN_ROLES", "value": roles}]},
                    {"name": "plugin", "image": "busybox:1",
                     "volumeMounts": [{"name": "storage", "mountPath": "/var/lib/meridian/storage"}]},
                ],
                "volumes": [{"name": "storage", **volume}],
            },
        })
        done = subprocess.run(
            ["kubectl", "--namespace", NAMESPACE, "create", "--dry-run=server", "-f", "-"],
            input=manifest, capture_output=True, text=True,
        errors="replace", )
        return done.returncode == 0, (done.stdout + done.stderr).strip()

    claim = lambda name: {"persistentVolumeClaim": {"claimName": name}}
    ok, said = admitted("custody", claim(own))
    s.check(ok, f"a custody plugin's pod mounting its own instance's claim is admitted: {said}")
    ok, said = admitted("operations,reporting", claim(own))
    s.check(ok, f"so is one holding reporting, an outbound edge, beside operations: {said}")
    for roles, volume, why, words in [
        ("custody", claim(f"{RELEASE}-meridian-runtime-storage-another"),
         "another instance's claim", "its own instance's claim"),
        ("custody", {"hostPath": {"path": "/var/lib"}}, "a host path", "its own instance's claim"),
        ("operations", claim(own), "its own claim, holding no edge role", "edge role"),
        ("", claim(own), "its own claim, holding no role", "edge role"),
    ]:
        ok, said = admitted(roles, volume)
        s.check(not ok and words in said, f"a plugin's pod mounting {why} is refused: {said}")


# Who may connect to the brought database, as a chart value (v31a item 6):
# one role refused by name, then every role by password, as the chart's own
# rule does. This checkout's chart alone, where it brings the database: a
# published one installed for an upgrade has no such value.
ACCESS_RULES = ("host all e2e_hba_refused all reject", "host all all all scram-sha-256")
ACCESS_RULES_HERE = ROUTE == "brought" and not UPGRADE_FROM


def access_rules(s):
    """database.brought.pgHba in force at the server: a role the rules admit
    connects over the network by password, and the role they refuse by name
    is refused by them, with the right password. Over the pod's own address,
    never the loopback, which the pod's own lines admit before the rules."""
    psql("create role e2e_hba_admitted login password 'e2e-hba'; "
         "create role e2e_hba_refused login password 'e2e-hba'")

    def connects(role):
        done = subprocess.run(
            ["kubectl", "--namespace", NAMESPACE, "exec", f"{RELEASE}-meridian-runtime-database-0", "--",
             "sh", "-c", f'PGPASSWORD=e2e-hba psql -h "$(hostname -i | cut -d" " -f1)" -U {role} '
             f'-d meridian -Atc "select 1"'],
            capture_output=True, text=True, errors="replace")
        return done.returncode, (done.stdout + done.stderr).strip()

    admitted, refused = connects("e2e_hba_admitted"), connects("e2e_hba_refused")
    psql("drop role e2e_hba_admitted; drop role e2e_hba_refused")
    s.check(admitted == (0, "1"),
            f"the database's access rules from database.brought.pgHba admit a role over the network: {admitted}")
    s.check(refused[0] != 0 and "pg_hba.conf rejects connection" in refused[1],
            f"and refuse the role they name, its password right: {refused}")


# The chart installed where Pod Security's restricted level is enforced (v31b
# item 7), ahead of this run's own install: each pod holding a volume runs
# as a numeric user of its own, its fresh claim given the pod's group. A
# pre-step of one cluster job, the plain base install's (tools/ci_tier.py
# CLUSTERS, "enforced"), which sets E2E_ENFORCED_INSTALL; the other runs of
# this harness do what they did before it.
ENFORCED_INSTALL = os.environ.get("E2E_ENFORCED_INSTALL", "") == "1"


def enforced_install(s):
    """The chart into a namespace of its own labelled enforce=restricted,
    with a deployment of its own on the platform, taken through first run:
    the wizard answered as this run answers its own, so the database's
    member is made and writes its fresh claim, the components that read the
    database's address start, and first run's Jobs are admitted. Then every
    pod of the release admitted and Ready, each pod holding a volume as its
    own user (`id -u`: the conductor 10001, the database 70), and `meridian
    status` serving. Uninstalled and its namespace deleted after, before
    this run's own install.

    Its values are the deployment's two and the platform's address, and:
    - registry.enabled=false: its node proxy's host port is refused at
      baseline until v33;
    - ingress.enabled, ingress.host, ingress.className and
      ingress.plainHttp: the wizard is reached through the cluster's
      ingress controller at a name of this install's own, over plain HTTP,
      as this run reaches its own. Not development=true: the wizard needs
      none.

    One limit, 600 s from the install, holds the wizard's steps and every
    pod Ready together. A run that stops says what the namespace held
    before it is deleted."""
    namespace, release = f"{NAMESPACE}-restricted", f"{RELEASE}-restricted"
    wizard = f"http://{ENFORCED_HOST}"
    print(f"R0: installed in {namespace}, where Pod Security's restricted level is enforced, through first run",
          flush=True)
    deployment_id = platform(
        "register_deployment", "--organisation", "E2E", "--deployment", f"{release}-{RUN}"
    ).splitlines()[-1]
    enrolment_code = platform("issue_enrolment_code", "--deployment", deployment_id).splitlines()[-1]
    run("kubectl", "create", "namespace", namespace)
    run("kubectl", "label", "namespace", namespace, "pod-security.kubernetes.io/enforce=restricted",
        "pod-security.kubernetes.io/warn=restricted", "pod-security.kubernetes.io/audit=restricted")
    wait_for(
        f"the default service account in {namespace}",
        lambda: subprocess.run(
            ["kubectl", "--namespace", namespace, "get", "serviceaccount", "default"], capture_output=True,
        ).returncode == 0,
        seconds=120,
    )
    values = [
        "--set", f"deployment.id={deployment_id}",
        "--set", f"deployment.enrolmentCode={enrolment_code}",
        "--set", f"platform.address={PLATFORM_FROM_POD}",
        "--set", "registry.enabled=false",
        "--set", "ingress.enabled=true",
        "--set", f"ingress.host={ENFORCED_HOST}",
        "--set", f"ingress.className={INGRESS_CLASS}",
        "--set", "ingress.plainHttp=true",
    ]
    if IMAGE:
        repository, _, tag = IMAGE.rpartition(":")
        values += ["--set", f"image.repository={repository}", "--set", f"image.tag={tag}"]

    def there(*args):
        return subprocess.run(["kubectl", "--namespace", namespace, *args],
                              capture_output=True, text=True, errors="replace")

    def listed(*selector):
        return json.loads(there("get", "pods", "-l", ",".join((f"app.kubernetes.io/instance={release}", *selector)),
                                "-o", "json").stdout or "{}").get("items", [])

    stopped = len(s.failures)
    try:
        installed = subprocess.run([HELM, "install", release, CHART, "--namespace", namespace, *values],
                                   capture_output=True, text=True, errors="replace")
        s.check(installed.returncode == 0, f"helm install where restricted is enforced: exit {installed.returncode}"
                + (f": {installed.stderr.strip()[-300:]}" if installed.returncode else ""))
        until = time.time() + 600

        def left():
            return max(1, int(until - time.time()))

        def refused():
            # A pod restricted refuses is never made: its ReplicaSet,
            # StatefulSet or Job says why in its events.
            said = there("get", "events", "-o", "json")
            return sorted({e.get("message", "")[:200] for e in json.loads(said.stdout or "{}").get("items", [])
                           if "violates PodSecurity" in e.get("message", "")})

        def ready():
            return rollout.every_pod_ready(listed(), ("database",)) and not refused()

        try:
            wait_for("the dashboard where restricted is enforced, through the Ingress",
                     lambda: opened(f"{wizard}/healthz").status == 200, seconds=left())
            wait_for("enrolment where restricted is enforced",
                     lambda: "not registered" not in opened(f"{wizard}/first-run").read().decode(), seconds=left())
            first_run_code = platform(
                "issue_claim_code", "--deployment", deployment_id, "--purpose", "first-run"
            ).splitlines()[-1]
            cookies = {}
            status, _ = post("/first-run/claim", {"code": first_run_code}, cookies, at=wizard)
            s.check(status == 303, f"where restricted is enforced, the first-run code is redeemed: {status}")
            answers = {**the_answers(), "dashboard_url": wizard}
            status, page = post("/first-run/check", answers, cookies, at=wizard)
            passes = "Everything answered so far passes" in page
            if not passes:
                import re

                s.note(f"findings: {re.findall(r'<li>([^<]*)</li>', page)} ({status})")
            s.check(passes, "where restricted is enforced, the wizard's answers pass")
            status, page = post("/first-run/apply", answers, cookies, at=wizard)
            s.check("administers this deployment" in page,
                    f"where restricted is enforced, first run applied, and it names who administers it ({status})")
        except SystemExit as never:
            s.check(False, f"first run where restricted is enforced: {never}; refused: "
                    + ("; ".join(refused()[:4]) or "none"))
        try:
            wait_for(f"every pod in {namespace} Ready", ready, seconds=left())
            s.check(True, "every pod of the release admitted where restricted is enforced, through first run, "
                    "and Ready")
        except SystemExit:
            s.check(False, "every pod of the release admitted where restricted is enforced, through first run, "
                    "and Ready; refused: " + ("; ".join(refused()[:4]) or "none, but not every pod is Ready"))
        users = {(component, p["metadata"]["name"]): there("exec", p["metadata"]["name"], "-c", container, "--",
                                                           "id", "-u").stdout.strip() or "unread"
                 for component, (container, _) in ENFORCED_USERS.items()
                 for p in rollout.staying(listed(f"meridian.dev/component={component}"))}
        s.check(rollout.own_users(users, {c: user for c, (_, user) in ENFORCED_USERS.items()}),
                "where restricted is enforced, each pod holding a volume runs as its own user, the conductor "
                f"10001 and the database 70 ({', '.join(f'{pod}: {got}' for (_, pod), got in sorted(users.items()))})")
        kubeconfig = os.environ.get("KUBECONFIG") or os.path.expanduser("~/.kube/config")
        status = subprocess.run(
            ["docker", "run", "--rm", "--network", "host",
             "-v", f"{kubeconfig}:/kube/config:ro", "-e", "KUBECONFIG=/kube/config",
             CLI_IMAGE, "status", "--release", release, "-n", namespace],
            capture_output=True, text=True, errors="replace")
        for line in status.stdout.splitlines():
            print(f"    {line}", flush=True)
        s.check(status.returncode == 0, f"meridian status serves it: exit {status.returncode}"
                + (f": {status.stderr.strip()[-300:]}" if status.returncode else ""))
    finally:
        if len(s.failures) > stopped:
            # What the namespace held when it stopped, before it is deleted:
            # the run's own log is read after, and finds nothing there.
            for asked in (("get", "pods,pvc,jobs", "-o", "wide"), ("get", "events", "--sort-by=.lastTimestamp")):
                print("\n".join(f"    | {line[:300]}" for line in there(*asked).stdout.splitlines()[-40:]),
                      flush=True)
        subprocess.run([HELM, "uninstall", release, "--namespace", namespace, "--wait"], capture_output=True)
        subprocess.run(["kubectl", "delete", "namespace", namespace, "--wait", "--timeout=300s"],
                       capture_output=True)


# Each pod holding a volume in the enforced install: its component, its
# container and the user this chart runs it as.
ENFORCED_USERS = {"conductor": ("conductor", "10001"), "database": ("postgres", "70")}


def restricted(s):
    """Pod Security's restricted level on the namespace (v31b item 7): warn
    and audit labelled on it, and every pod of the release the API server
    would refuse under enforce=restricted one tools/chart_restricted.py's
    exceptions name, the check's own reading of each pod agreeing with the
    server's."""
    print("R: the release's pods, at Pod Security's restricted level", flush=True)
    s.check(chart_restricted.cluster(NAMESPACE, f"{RELEASE}-meridian-runtime") == 0,
            "every pod the API server would refuse at restricted is one the exceptions list")


def footprint(s):
    """The desktop footprint (ruling 1058): the default profile, as the wizard
    left it -- one node, no plugin -- held to v29's baseline in
    deploy/footprint-baseline.yaml. Its pods, and the memory and CPU they
    request, are the chart's (chart-check holds them); what is measured here
    is the memory its pods hold at their peak over a minute, by the
    cluster's metrics, and the disk its record takes, each printed and held
    to the baseline's figure where the baseline has one."""
    print("F2: the footprint", flush=True)

    def settled():
        # Every workload of the release at its replicas, ready: the profile
        # whole, so a pod still starting is never left out of the figures.
        said = json.loads(kubectl("get", "deployments,statefulsets", "-o", "json") or "{}")
        ours = [w for w in said.get("items", [])
                if w["metadata"].get("labels", {}).get("app.kubernetes.io/instance") == RELEASE]
        return ours and all((w.get("status", {}).get("readyReplicas") or 0) >= (w["spec"].get("replicas") or 0)
                            for w in ours)

    for _ in range(60):
        if settled():
            break
        time.sleep(5)
    held = json.loads(kubectl("get", "pods", "-o", "json") or "{}").get("items", [])
    ours = {
        pod["metadata"]["name"]
        for pod in held
        if pod["metadata"].get("labels", {}).get("app.kubernetes.io/instance") == RELEASE
        and "meridian.dev/component" in pod["metadata"].get("labels", {})
        and pod.get("status", {}).get("phase") == "Running"
    }
    def reading():
        """One `kubectl top pods`, tried three times: its output, or None and
        why. A non-zero exit here once ended the whole run with no FAILED
        line (core#139's queue run); a reading it cannot give is recorded as
        missing instead, and the run goes on."""
        why = ""
        for attempt in range(3):
            if attempt:
                time.sleep(2)
            try:
                done = subprocess.run(
                    ["kubectl", "--namespace", NAMESPACE, "top", "pods", "--no-headers"],
                    capture_output=True, text=True, errors="replace", timeout=20)
            except subprocess.TimeoutExpired:
                why = "no answer in 20 s"
                continue
            if done.returncode == 0 and done.stdout.strip():
                return done.stdout, ""
            said = (done.stderr.strip() or done.stdout.strip()).splitlines()
            why = f"exit {done.returncode}: {said[-1] if said else 'no output'}"
        return None, why

    readings, missing, why = 12, 0, ""
    peak, at_peak = None, {}
    for _ in range(readings):
        said, failed = reading()
        if said is None:
            missing, why = missing + 1, failed
        else:
            held = footprint_pods.of_top(said, ours)
            total = sum(held.values())
            if peak is None or total > peak:
                peak, at_peak = total, held
        time.sleep(5)
    disk = None
    if ROUTE == "brought":
        size = psql("select sum(pg_database_size(datname)) from pg_database")
        disk = round(int(size) / 1048576, 1) if size.isdigit() else None
    s.note(f"footprint: {len(ours)} pods running, memory at its peak {peak} MiB "
           f"({readings - missing} of {readings} readings), disk {disk} MiB")
    for line in footprint_pods.lines(at_peak, footprint_pods.of_kubelet(footprint_pods.summaries(), ours)):
        s.note(line)
    # A missing reading may have been the peak, so it never passes as within
    # the baseline: any missing fails this check, and the peak is then not
    # written for footprint-judge, which holds the median of the jobs that
    # read every time (this job is red by this check).
    s.check(missing == 0,
            f"the memory was read every 5 s for a minute: {missing} of {readings} readings of "
            f"`kubectl top pods` missing after three tries each" + (f" (last: {why})" if why else ""))
    if missing:
        peak = None
    command = [sys.executable, "tools/footprint.py", "measured",
               "--baseline", "deploy/footprint-baseline.yaml"]
    if peak is not None:
        # Judged by the median of the cluster jobs' peaks, never one job's
        # (step 3b, decided under A): written where CI's footprint-judge
        # job reads every job's.
        command += ["--peak-mib", f"{peak:.1f}",
                    "--peak-to", os.environ.get("E2E_FOOTPRINT_PEAK", ".e2e-footprint-peak.txt")]
    if disk is not None:
        command += ["--disk-mib", f"{disk:.1f}"]
    done = subprocess.run(command, capture_output=True, text=True, errors="replace")
    s.note((done.stdout + done.stderr).strip())
    unread = "" if peak is not None else (
        ": its disk alone, the memory peak not having been read" if disk is not None
        else ": nothing judged here, the memory peak not having been read")
    s.check(done.returncode == 0, "the default profile's footprint is within v29's baseline (ruling 1058)" + unread)


# The port each component serves /metrics on in the base run (the Makefile's
# E2E_CLUSTER_METRICS_PORT), set by an upgrade once the run's other checks,
# the footprint's among them, are done with everything off; empty in the
# other runs, which scrape nothing.
METRICS_PORT = os.environ.get("E2E_METRICS_PORT", "")
# The long-running components, by their pods' meridian.dev/component, each
# scraped: the sidecars a plugin's launch made are scraped where they serve
# one, never required to.
SCRAPED = ("analytics-coordinator", "analytics-worker", "bor", "broker", "conductor", "dashboard",
           "instrument", "lake", "launcher", "street")
# The five `meridian.outcome` values (ruled 2026-12-08), kept here apart from
# the crate's own list, so a sixth the crate grew would fail.
OUTCOMES = ("ok", "already_recorded", "refused", "not_known", "error")
# Beyond the closed set, read from the crate (crates/telemetry/src/
# attributes.rs): a histogram's bucket, the instrumentation scope, and the
# job and instance a scraper adds; target_info carries the resource alone.
ADMITTED = ("le", "job", "instance")
TARGET_INFO = ("service_name", "service_version", "telemetry_sdk_language", "telemetry_sdk_name",
               "telemetry_sdk_version", "job", "instance")


def closed_keys():
    """The closed set's attribute keys, from the crate that defines them."""
    import re
    source = open("crates/telemetry/src/attributes.rs").read()
    return set(re.findall(r'pub const [A-Z_]+: &str = "(meridian\.[a-z.]+)";', source))


def closed_set():
    """The closed set's attribute keys as /metrics names them."""
    return {key.replace(".", "_") for key in closed_keys()}


def series_faults(text, admitted):
    """Each series in an OpenMetrics text that carries an attribute outside
    the closed set and the few admitted beside it, or a `meridian_outcome`
    that is not one of the five: none where every series keeps to them."""
    import re
    faults = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        sample = re.match(r"([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s", line)
        if not sample:
            faults.append(f"not a sample: {line[:120]}")
            continue
        name, labels = sample.group(1), sample.group(2) or ""
        allowed = set(TARGET_INFO) if name == "target_info" else admitted
        for key, value in re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', labels):
            if key not in allowed and not key.startswith("otel_scope_"):
                faults.append(f"{name} carries {key}")
            if key == "meridian_outcome" and value not in OUTCOMES:
                faults.append(f"{name} carries meridian_outcome={value}")
    return faults


def forwarded(pod, port):
    """A local port forwarded to the pod's, and the process holding it.
    kubectl ends the forward for good at the first connection the pod
    refuses, so forward only to a port already listening."""
    held = subprocess.Popen(["kubectl", "--namespace", NAMESPACE, "port-forward", f"pod/{pod}", f":{port}"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = held.stdout.readline()  # "Forwarding from 127.0.0.1:NNNNN -> PORT"
    if "Forwarding from" not in line:
        held.kill()
        raise SystemExit(f"no port forwarded to {pod}: {line.strip() or held.stderr.read().strip() or 'nothing said'}")
    return int(line.split("->")[0].rsplit(":", 1)[1]), held


def scraped(s):
    """The observability spec's /metrics, in the base run (v31b item 7),
    once `observed` has set its port: every long-running component serving
    GET /metrics on it and nothing else, and every series it gives held to
    the closed set and the five outcomes; the judgement red on a sixth
    outcome and on an attribute outside the set, planted."""
    print(f"M: /metrics on port {METRICS_PORT}, every series held to the closed set", flush=True)
    admitted = closed_set() | set(ADMITTED)
    s.check(len(admitted) == 7 + len(ADMITTED), f"the closed set read from the crate: {sorted(admitted)}")
    pods = json.loads(kubectl("get", "pods", "-l", f"app.kubernetes.io/instance={RELEASE}", "-o", "json"))["items"]
    seen, texts = set(), []
    for pod in pods:
        component = pod["metadata"].get("labels", {}).get("meridian.dev/component", "")
        if pod.get("status", {}).get("phase") != "Running" or pod["metadata"].get("deletionTimestamp"):
            continue
        ports = [p["containerPort"] for c in pod["spec"]["containers"] for p in c.get("ports", [])
                 if p.get("name") == "metrics"]
        if component in SCRAPED:
            s.check(ports == [int(METRICS_PORT)], f"{component} renders its metrics port ({ports})")
        if not ports:
            continue
        name = pod["metadata"]["name"]
        try:
            local, held = forwarded(name, ports[0])
        except SystemExit as failed:
            s.check(False, str(failed))
            continue
        try:
            url = f"http://127.0.0.1:{local}"
            text = wait_for(f"{name}'s /metrics", lambda: opened(f"{url}/metrics").read().decode(), seconds=30)
            post = urllib.request.Request(f"{url}/metrics", data=b"", method="POST")
            try:
                posted = urllib.request.urlopen(post, timeout=10).status
            except urllib.error.HTTPError as refused:
                posted = refused.code
            try:
                elsewhere = urllib.request.urlopen(f"{url}/", timeout=10).status
            except urllib.error.HTTPError as refused:
                elsewhere = refused.code
        finally:
            held.kill()
        seen.add(component)
        texts.append(text)
        faults = series_faults(text, admitted)
        s.check(text.rstrip().endswith("# EOF") and "target_info{" in text and not faults,
                f"{name}: /metrics answers OpenMetrics, every series in the closed set"
                + (f"; not: {'; '.join(faults[:5])}" if faults else ""))
        s.check(posted != 200 and elsewhere != 200,
                f"{name}: GET /metrics alone is answered (POST {posted}, GET / {elsewhere})")
    missing = [c for c in SCRAPED if c not in seen]
    s.check(not missing, "every long-running component scraped" + (f"; not: {missing}" if missing else ""))
    outcomes = sorted({v for text in texts for v in OUTCOMES if f'meridian_outcome="{v}"' in text})
    s.note(f"outcomes seen across the scrapes: {outcomes or 'none yet'}")
    if texts:
        base = texts[0].replace("# EOF", "").rstrip("\n")
        sixth = base + '\nmeridian_request_duration_seconds_count{meridian_outcome="answered"} 1\n# EOF\n'
        outside = base + '\nmeridian_request_duration_seconds_count{account="ACC-7"} 1\n# EOF\n'
        s.check(any("answered" in f for f in series_faults(sixth, admitted)),
                "the judgement is red on a sixth outcome value, planted")
        s.check(any("account" in f for f in series_faults(outside, admitted)),
                "the judgement is red on an attribute outside the set, planted")


# The OTLP half (the PO's U-1, 2026-12-07): a receiver of the test's own,
# run beside the release in the base run and given as
# observability.otlp.endpoint, which keeps every body it is sent and hands
# them back on GET. Test-only: no chart value and no product code names it.
OTLP_RECEIVER = "e2e-otlp"
OTLP_PORT = 4318
OTLP_ENV = "OTEL_EXPORTER_OTLP_ENDPOINT"
RECEIVER = r'''
import base64, http.server, json, threading
got, lock = [], threading.Lock()
class Receiver(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        with lock:
            got.append({"path": self.path, "from": self.client_address[0],
                        "encoding": self.headers.get("Content-Encoding") or "",
                        "body": base64.b64encode(body).decode()})
        self.send_response(200)
        self.send_header("Content-Type", "application/x-protobuf")
        self.send_header("Content-Length", "0")
        self.end_headers()
    def do_GET(self):
        with lock:
            said = json.dumps(got).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(said)))
        self.end_headers()
        self.wfile.write(said)
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("", 4318), Receiver).serve_forever()
'''
# The eleven binaries that start meridian-telemetry, each pushing as its own
# service.name.
TELEMETRY_BINARIES = tuple(f"meridian-{b}" for b in (
    "street", "bor", "lake", "instrument", "sidecar", "conductor", "dashboard", "broker-config",
    "first-run", "launcher", "analytics"))
# A pushed resource's attributes: the service and the SDK, as /metrics's
# target_info carries them.
RESOURCE = ("service.name", "service.version", "telemetry.sdk.language", "telemetry.sdk.name",
            "telemetry.sdk.version")
# Where each kind of metric keeps its points (field numbers of
# opentelemetry-proto's metrics/v1 Metric: gauge, sum, histogram,
# exponential histogram, summary), and where each such point keeps its
# attributes.
POINT_ATTRIBUTES = {5: 7, 7: 7, 9: 9, 10: 1, 11: 7}


def varint(data, i):
    shift = value = 0
    while True:
        if i >= len(data):
            raise ValueError("a varint runs past the end")
        byte = data[i]
        i += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, i
        shift += 7


def proto_fields(data):
    """A protobuf message's fields in order, (number, value), a
    length-delimited value as its bytes; refused where it is not one."""
    i, fields = 0, []
    while i < len(data):
        key, i = varint(data, i)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, i = varint(data, i)
        elif wire == 1:
            value, i = data[i:i + 8], i + 8
        elif wire == 2:
            length, i = varint(data, i)
            value, i = data[i:i + length], i + length
        elif wire == 5:
            value, i = data[i:i + 4], i + 4
        else:
            raise ValueError(f"wire type {wire}")
        if i > len(data) or number == 0:
            raise ValueError("a field runs past the end")
        fields.append((number, value))
    return fields


def proto_attributes(message, number):
    """The KeyValues at `number` of `message`, as (key, value) pairs, a
    value other than a string shown as its kind."""
    pairs = []
    for field, kv in proto_fields(message):
        if field != number:
            continue
        key, value = "", ""
        for f, v in proto_fields(kv):
            if f == 1:
                key = v.decode()
            elif f == 2:
                value = next((x.decode() if k == 1 else f"<field {k}>" for k, x in proto_fields(v)), "")
        pairs.append((key, value))
    return pairs


def otlp_metrics(body):
    """An OTLP ExportMetricsServiceRequest, as each resource's attributes and
    its metrics' points: [(resource, [(metric, point attributes)])]."""
    resources = []
    for field, resource_metrics in proto_fields(body):
        if field != 1:
            continue
        resource, points = [], []
        for f, v in proto_fields(resource_metrics):
            if f == 1:
                resource = proto_attributes(v, 1)
            elif f == 2:
                for g, metric in proto_fields(v):
                    if g != 2:
                        continue
                    fields = proto_fields(metric)
                    name = next((x.decode() for k, x in fields if k == 1), "")
                    for kind, data in fields:
                        if kind in POINT_ATTRIBUTES:
                            points += [(name, proto_attributes(point, POINT_ATTRIBUTES[kind]))
                                       for p, point in proto_fields(data) if p == 1]
        resources.append((resource, points))
    return resources


def pushed_faults(body, closed):
    """Each attribute of an OTLP metrics body outside the closed set (the
    resource's outside RESOURCE), and each `meridian.outcome` not one of the
    five: none where the body keeps to them."""
    try:
        resources = otlp_metrics(body)
    except (ValueError, UnicodeDecodeError) as unread:
        return [f"not an OTLP metrics body: {unread}"]
    faults = []
    for resource, points in resources:
        faults += [f"the resource carries {key}" for key, _ in resource if key not in RESOURCE]
        for name, attributes in points:
            for key, value in attributes:
                if key not in closed:
                    faults.append(f"{name} carries {key}")
                if key == "meridian.outcome" and value not in OUTCOMES:
                    faults.append(f"{name} carries meridian.outcome={value}")
    return faults


def planted_metrics(service, key, value):
    """An OTLP ResourceMetrics of one point carrying `key`=`value`, as the
    bytes that add it to a body: what the judgement is shown red on."""
    def message(number, value):
        value = value.encode() if isinstance(value, str) else value
        length, size = b"", len(value)
        while True:
            length += bytes([(size & 0x7F) | (0x80 if size > 0x7F else 0)])
            size >>= 7
            if not size:
                break
        return bytes([number << 3 | 2]) + length + value

    def kv(k, v):
        return message(1, k) + message(2, message(1, v))
    point = message(7, kv(key, value))
    metric = message(1, "meridian.request.refusals") + message(7, message(1, point))
    return message(1, message(1, message(1, kv("service.name", service))) + message(2, message(2, metric)))


def watched(text):
    """The pods a `kubectl get pods --watch -o json` has said so far, each
    as its last state and the address it was given, by uid."""
    decoder, pods, i = json.JSONDecoder(), {}, 0
    while True:
        while i < len(text) and text[i].isspace():
            i += 1
        if i >= len(text):
            return pods
        try:
            pod, i = decoder.raw_decode(text, i)
        except ValueError:
            return pods  # the next object, still being written
        uid = pod["metadata"]["uid"]
        address = pod.get("status", {}).get("podIP") or pods.get(uid, {}).get("address")
        pods[uid] = {"pod": pod, "address": address}


def told(pods, endpoint):
    """Each pod a binary of which was told `endpoint`: its name, address,
    component, whether it is a job's, whether it is still serving, and the
    binaries told."""
    found = []
    for seen in pods.values():
        pod = seen["pod"]
        spec, meta = pod.get("spec", {}), pod["metadata"]
        binaries = sorted({(c.get("args") or c.get("command") or [""])[0]
                           for c in spec.get("initContainers", []) + spec.get("containers", [])
                           if any(e.get("name") == OTLP_ENV and e.get("value") == endpoint
                                  for e in c.get("env", []))})
        if not binaries:
            continue
        found.append({
            "name": meta["name"], "address": seen["address"],
            "component": meta.get("labels", {}).get("meridian.dev/component", ""),
            "job": next((o["name"] for o in meta.get("ownerReferences", []) if o.get("kind") == "Job"), ""),
            "serving": pod.get("status", {}).get("phase") == "Running" and not meta.get("deletionTimestamp"),
            "done": pod.get("status", {}).get("phase") in ("Succeeded", "Failed"),
            "binaries": binaries,
        })
    return found


def receiving(s):
    """The test's OTLP receiver, running: its address, and a local port
    forwarded to it with the process holding that."""
    print(f"O: an OTLP receiver of the test's own, {OTLP_RECEIVER}", flush=True)
    apply(json.dumps({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": OTLP_RECEIVER, "labels": {"app.kubernetes.io/name": OTLP_RECEIVER}},
        "spec": {
            "restartPolicy": "Never",
            "securityContext": {"runAsNonRoot": True, "runAsUser": 65534, "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [{
                "name": "receiver", "image": "python:3.12-alpine",
                "command": ["python3", "-u", "-c", RECEIVER],
                "ports": [{"name": "otlp-http", "containerPort": OTLP_PORT}],
                "readinessProbe": {"httpGet": {"path": "/", "port": "otlp-http"}, "periodSeconds": 1},
                "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                    "capabilities": {"drop": ["ALL"]}},
            }],
        },
    }))
    # Ready, not only Running: a container is Running before its process
    # listens, and a forward opened in that gap is ended by its first
    # connection (`forwarded`), so every later try is refused locally.
    address = wait_for(
        "the OTLP receiver ready",
        lambda: kubectl("get", "pod", OTLP_RECEIVER, "-o",
                        r'jsonpath={.status.conditions[?(@.type=="Ready")].status} {.status.podIP}')
        .partition("True ")[2],
        seconds=300,
    )
    local, held = forwarded(OTLP_RECEIVER, OTLP_PORT)

    def answering():
        if held.poll() is not None:
            said = held.stderr.read().strip()
            raise SystemExit(f"the port-forward to {OTLP_RECEIVER} ended: {said or 'nothing said'}")
        return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{local}/", timeout=10).read()) == []
    try:
        wait_for("the OTLP receiver answering", answering, seconds=60)
    except SystemExit:
        held.kill()
        raise
    return address, local, held


def received(local):
    """Every body the receiver was sent, its bytes decoded."""
    import base64
    said = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{local}/", timeout=30).read())
    for body in said:
        body["body"] = base64.b64decode(body["body"])
    return said


def observed(s):
    """The observability spec in the base run (v31b item 7; U-1): the test's
    OTLP receiver started, then one upgrade setting the /metrics port and the
    receiver as the OTLP endpoint while every pod is watched, so the jobs it
    runs are seen however briefly they live; then /metrics scraped
    (`scraped`) and what was pushed judged (`pushed`)."""
    import tempfile
    address, local, receiver = receiving(s)
    endpoint = f"http://{address}:{OTLP_PORT}"
    log = tempfile.TemporaryFile("w+")
    watching = subprocess.Popen(["kubectl", "--namespace", NAMESPACE, "get", "pods", "--watch", "-o", "json"],
                                stdout=log, stderr=subprocess.DEVNULL, text=True)
    try:
        run("helm", "upgrade", RELEASE, CHART, "--namespace", NAMESPACE, "--reuse-values",
            "--set", f"observability.prometheus.port={METRICS_PORT}",
            "--set", f"observability.otlp.endpoint={endpoint}")
        if not rolled_out(s, "/metrics and OTLP turned on"):
            return
        scraped(s)

        def seen():
            log.flush()
            log.seek(0)
            return watched(log.read())
        pushed(s, endpoint, local, seen)
    finally:
        watching.kill()
        receiver.kill()
        log.close()


def pushed(s, endpoint, local, seen):
    """The OTLP half (U-1): every pod told the endpoint -- each long-running
    component still serving and each exiting job the upgrade ran -- pushed
    metrics from its own address as each binary it was told in, and every
    metric pushed holds to the closed set and the five outcomes; the
    judgement red on a sixth outcome and on an attribute outside the set,
    planted."""
    print(f"O: OTLP pushed to {endpoint}, every metric held to the closed set", flush=True)
    closed = closed_keys()

    def left():
        pods = told(seen(), endpoint)
        bodies = received(local)
        services = set()
        for body in bodies:
            if body["path"] != "/v1/metrics":
                continue
            try:
                services |= {(body["from"], value) for resource, _ in otlp_metrics(body["body"])
                             for key, value in resource if key == "service.name"}
            except (ValueError, UnicodeDecodeError):
                pass
        due = [p for p in pods if p["serving"] or p["job"]]
        missing = [(p["name"], b) for p in due for b in p["binaries"]
                   if b in TELEMETRY_BINARIES and (p["address"], b) not in services]
        running = [p["name"] for p in pods if p["job"] and not p["done"]]
        return pods, bodies, missing, running

    # A component pushes every minute (the SDK's default interval) and a job
    # as it exits, so a little over two intervals, and the jobs finished.
    deadline = time.time() + 180
    while True:
        pods, bodies, missing, running = left()
        if (not missing and not running) or time.time() > deadline:
            break
        time.sleep(10)
    serving = sorted({p["component"] for p in pods if p["serving"] and not p["job"]})
    jobs = sorted({p["job"] for p in pods if p["job"]})
    s.check(all(c in serving for c in SCRAPED),
            f"every long-running component told the endpoint: {serving}"
            + (f"; not: {[c for c in SCRAPED if c not in serving]}" if not all(c in serving for c in SCRAPED) else ""))
    s.check(any("-migrate-" in j for j in jobs) and not running,
            f"the exiting jobs the upgrade ran told it, and finished: {jobs}"
            + (f"; still running: {running}" if running else ""))
    for pod in sorted((p for p in pods if p["serving"] or p["job"]), key=lambda p: p["name"]):
        ours = [b for b in pod["binaries"] if b in TELEMETRY_BINARIES]
        gone = [b for b in ours if (pod["name"], b) in missing]
        s.check(ours and not gone,
                f"{pod['name']} ({'job ' + pod['job'] if pod['job'] else 'serving'}, {pod['address']}) pushed as {ours}"
                + (f"; not as: {gone}" if gone else ""))
        others = [b for b in pod["binaries"] if b not in TELEMETRY_BINARIES]
        if others:
            s.note(f"{pod['name']}: also told it, not a binary that starts telemetry: {others}")
    metrics = [b for b in bodies if b["path"] == "/v1/metrics"]
    faults = [f"{b['from']}: {fault}" for b in metrics for fault in pushed_faults(b["body"], closed)]
    faults += [f"{b['from']}: {b['path']} sent as {b['encoding'] or 'plain'}" for b in bodies
               if b["path"] not in ("/v1/metrics", "/v1/logs") or b["encoding"]]
    s.check(metrics and not faults,
            f"{len(metrics)} metrics bodies pushed, every attribute in the closed set and every outcome one of the five"
            + (f"; not: {'; '.join(faults[:5])}" if faults else ""))
    outcomes = sorted({value for b in metrics for _, points in otlp_metrics(b["body"]) for _, attributes in points
                       for key, value in attributes if key == "meridian.outcome"} if not faults else set())
    s.note(f"outcomes pushed: {outcomes or 'none yet'}; log bodies pushed: "
           f"{sum(1 for b in bodies if b['path'] == '/v1/logs')}")
    if metrics:
        base = metrics[0]["body"]
        sixth = base + planted_metrics("meridian-conductor", "meridian.outcome", "answered")
        outside = base + planted_metrics("meridian-conductor", "account", "ACC-7")
        s.check(not pushed_faults(base, closed) and any("answered" in f for f in pushed_faults(sixth, closed)),
                "the OTLP judgement is red on a sixth outcome value, planted")
        s.check(any("carries account" in f for f in pushed_faults(outside, closed)),
                "the OTLP judgement is red on an attribute outside the set, planted")


def verdict(s):
    print(flush=True)
    if s.failures:
        print(f"e2e-cluster FAILED: {len(s.failures)}", flush=True)
        for failure in s.failures:
            print(f"  - {failure}", flush=True)
        return 1
    print("e2e-cluster OK", flush=True)
    return 0


# A launched plugin's stand-in: the Deployment the launcher makes for an
# instance, by its labels, which is all the broker reads to keep the
# instance's credential in its Secret (spec/the-local-plugin-registry,
# decision 3). No pod: the credential is the broker's to make either way.
STAND_IN = "e2e-rollback"
# A second, whose credential's field Helm is left the only owner of before
# the first upgrade onto this checkout's chart.
HELM_ALONE = "e2e-helm-alone"
LAUNCHED_SECRET = f"{RELEASE}-meridian-runtime-broker-launched"


def stand_in(present, instance=STAND_IN):
    name = f"{RELEASE}-meridian-runtime-plugin-{instance}"
    if not present:
        kubectl("delete", "deployment", name, "--ignore-not-found", "--wait")
        return
    labels = {"meridian.dev/launched": "true", "meridian.dev/instance": instance}
    apply(json.dumps({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "labels": labels},
        # Three old ReplicaSets kept, as every Deployment of the namespace
        # is held to after an upgrade.
        "spec": {"replicas": 0, "revisionHistoryLimit": 3, "selector": {"matchLabels": labels},
                 "template": {"metadata": {"labels": labels},
                              "spec": {"containers": [{"name": "plugin", "image": "rancher/mirrored-pause:3.6"}]}}},
    }))


def credential(instance=STAND_IN):
    """A stand-in's credential in the broker's Secret, as a digest: what it
    is, is never printed. Empty where the Secret holds none for it."""
    import hashlib

    data = json.loads(kubectl("get", "secret", LAUNCHED_SECRET, "-o", "json")).get("data") or {}
    held = [data.get(f"{instance}.{key}", "") for key in ("password", "url")]
    return hashlib.sha256("\n".join(held).encode()).hexdigest() if all(held) else ""


def launched_stand_in(s):
    print("U: plugins launched before the upgrade, their credentials the broker's", flush=True)
    for instance in (STAND_IN, HELM_ALONE):
        stand_in(True, instance)
        s.check(bool(wait_for("the broker's credential for the launched plugin",
                              lambda: credential(instance), seconds=120)),
                f"the broker wrote {instance}'s credential to {LAUNCHED_SECRET}")


def owners(instance):
    """Who owns a stand-in's credential, by the Secret's managed fields: each
    entry naming its password's field, as `<operation>:<manager>`. Server-side
    apply's entries are `Apply`, and Helm's alone; the broker's merge patch is
    an `Update`."""
    fields = json.loads(kubectl("get", "secret", LAUNCHED_SECRET, "--show-managed-fields", "-o", "json"))["metadata"].get("managedFields") or []
    return sorted(
        f"{entry.get('operation')}:{entry.get('manager')}"
        for entry in fields
        if f"f:{instance}.password" in ((entry.get("fieldsV1") or {}).get("f:data") or {})
    )


def applied(instance):
    return [owner for owner in owners(instance) if owner.startswith("Apply:")]


def rendered_for(helm):
    """The launched plugins' Secret as this checkout's chart renders it for
    an upgrade `helm` would make, nothing changed: a server dry run, which
    reads the cluster as the upgrade does. Each key it states, with a digest
    of its value; None, and why, where it could not be rendered."""
    repository, _, tag = IMAGE.rpartition(":")
    done = subprocess.run(
        [helm, "upgrade", RELEASE, CHART, "--namespace", NAMESPACE, "--reset-then-reuse-values",
         "--dry-run=server", "-o", "json",
         "--set", f"image.repository={repository}", "--set", f"image.tag={tag}"],
        capture_output=True, text=True, errors="replace",
    )
    # Its output holds every Secret the chart renders: read, never printed.
    if done.returncode != 0:
        return None, f"exit {done.returncode}: {done.stderr.strip()[-300:]}"
    try:
        manifest = json.loads(done.stdout).get("manifest") or ""
    except ValueError:
        return None, "its output was not JSON"
    for document in manifest.split("\n---"):
        lines = document.splitlines()
        if "kind: Secret" not in lines or f"  name: {LAUNCHED_SECRET}" not in lines:
            continue
        data = {}
        if "data:" in lines:
            for line in lines[lines.index("data:") + 1:]:
                if not line.startswith("  "):
                    break
                key, _, value = line.strip().partition(": ")
                data[key] = value.strip("'\"")
        return broker_logins.digests(data), ""
    return None, f"its manifest states no Secret {LAUNCHED_SECRET}"


def co_owned(s):
    """The launched plugins' credentials as a deployment made before this
    checkout holds them when it first upgrades onto this checkout's chart
    (review review-134-29, F7, F3 and F2): answers each stand-in's
    credential, for `kept_by_the_first_upgrade`.

    A chart that rendered the Secret's keys from what it held made Helm an
    owner of each at the first upgrade after a launch: server-side apply of
    the value the broker wrote shares the field. So the published chart is
    upgraded onto once more, over the launched stand-ins, and each credential
    is then Helm's and the broker's. One is then left Helm's alone, as a
    plugin stopped and launched again while an upgrade ran leaves it (Helm's
    forced apply takes the field from the broker): the broker's entry is
    edited out of the Secret's managed fields, the value untouched.

    Then what this checkout's chart renders for a Helm 3 over that release,
    whose merge is client-side and deletes what the manifest before stated
    and the new one does not: every key, as held.
    """
    if not run(HELM, "version", "--short").startswith("v4"):
        s.note("Helm merges client-side here: no field of the launched Secret is Helm's to share or to release")
        return {}
    print("U: upgraded on the published chart over the launched plugins, their credentials Helm's too", flush=True)
    images_on_every_node(s, "before the published chart applied over the launched plugins")
    done = subprocess.run(
        [HELM, "upgrade", RELEASE, *PUBLISHED, "--namespace", NAMESPACE,
         "--reset-then-reuse-values", "--wait", "--timeout", "10m", "--force-conflicts"],
        capture_output=True, text=True, errors="replace",
    )
    for line in (done.stdout + done.stderr).splitlines():
        print(f"    | {line[:300]}", flush=True)
    s.check(done.returncode == 0, f"helm upgrade onto {' '.join(PUBLISHED)} again succeeded: exit {done.returncode}")
    rolled_out(s, "upgraded on the published chart")
    held = {instance: credential(instance) for instance in (STAND_IN, HELM_ALONE)}

    if not applied(STAND_IN):
        # The published chart states no key (this change, once published):
        # Helm is made the co-owner the charts before it made it, by the
        # Secret as it is applied server-side under Helm's own name.
        secret = json.loads(kubectl("get", "secret", LAUNCHED_SECRET, "--show-managed-fields", "-o", "json"))
        manager = next((entry["manager"] for entry in secret["metadata"].get("managedFields") or []
                        if entry.get("operation") == "Apply"), "helm")
        for server_set in ("managedFields", "resourceVersion", "uid", "creationTimestamp"):
            secret["metadata"].pop(server_set, None)
        shared = subprocess.run(
            ["kubectl", "--namespace", NAMESPACE, "apply", "--server-side", "--field-manager", manager, "-f", "-"],
            input=json.dumps(secret), capture_output=True, text=True, errors="replace",
        )
        s.note(f"the published chart states no key: the Secret as held applied as {manager}, "
               f"as the charts before it did (exit {shared.returncode}: {shared.stderr.strip()[-200:]})")
    for instance in (STAND_IN, HELM_ALONE):
        s.check(
            bool(applied(instance)) and len(owners(instance)) > len(applied(instance)),
            f"{instance}'s credential is Helm's and the broker's: {owners(instance)}",
        )

    # Helm's alone: the broker's entry no longer names the field. (kubectl
    # leaves the managed fields out of what it prints unless asked.)
    secret = json.loads(kubectl("get", "secret", LAUNCHED_SECRET, "--show-managed-fields", "-o", "json"))
    edits = []
    for at, entry in enumerate(secret["metadata"].get("managedFields") or []):
        if entry.get("operation") == "Apply":
            continue
        named = [key for key in ("password", "url")
                 if f"f:{HELM_ALONE}.{key}" in ((entry.get("fieldsV1") or {}).get("f:data") or {})]
        if named:
            edits.append({"op": "test", "path": f"/metadata/managedFields/{at}/manager", "value": entry.get("manager")})
        edits += [{"op": "remove", "path": f"/metadata/managedFields/{at}/fieldsV1/f:data/f:{HELM_ALONE}.{key}"}
                  for key in named]
    s.check(len(edits) == 3, f"the broker's entry names {HELM_ALONE}'s two fields: {len(edits)} edits")
    if edits:
        kubectl("patch", "secret", LAUNCHED_SECRET, "--type=json", "-p", json.dumps(edits))
    s.check(
        bool(owners(HELM_ALONE)) and owners(HELM_ALONE) == applied(HELM_ALONE)
        and credential(HELM_ALONE) == held[HELM_ALONE],
        f"{HELM_ALONE}'s credential is Helm's alone, and as it was: {owners(HELM_ALONE)}",
    )

    if HELM_3:
        stated, why = rendered_for(HELM_3)
        now = broker_logins.digests(json.loads(kubectl("get", "secret", LAUNCHED_SECRET, "-o", "json")).get("data"))
        s.check(
            stated is not None and len(now) == 4 and stated == now,
            f"for {run(HELM_3, 'version', '--short')}, whose merge deletes what a manifest stops stating, "
            f"this chart states every launched credential as held: "
            + (f"{sorted(stated)} of {sorted(now)}" if stated is not None else f"not rendered ({why})"),
        )
    else:
        s.note("no Helm 3 here (E2E_HELM_3): what the chart renders for a client-side merge is not asked")
    return held


def stated_over(helm, release, namespace, values):
    """The launched plugins' Secret of `release` in `namespace` as this
    checkout's chart renders it for `helm`, by a server dry run of an
    install over a Secret already there, which reads the cluster as an
    upgrade does: each key it states, with a digest of its value; None, and
    why, where it could not be rendered."""
    done = subprocess.run(
        [helm, "install", release, CHART, "--namespace", namespace, "--dry-run=server", "-o", "json", *values],
        capture_output=True, text=True, errors="replace",
    )
    # Its output holds every Secret the chart renders: read, never printed.
    if done.returncode != 0:
        return None, f"exit {done.returncode}: {done.stderr.strip()[-300:]}"
    try:
        manifest = json.loads(done.stdout).get("manifest") or ""
    except ValueError:
        return None, "its output was not JSON"
    name = f"{release}-meridian-runtime-broker-launched"
    for document in manifest.split("\n---"):
        lines = document.splitlines()
        if "kind: Secret" not in lines or f"  name: {name}" not in lines:
            continue
        data = {}
        if "data:" in lines:
            for line in lines[lines.index("data:") + 1:]:
                if not line.startswith("  "):
                    break
                key, _, value = line.strip().partition(": ")
                data[key] = value.strip("'\"")
        return broker_logins.digests(data), ""
    return None, f"its manifest states no Secret {name}"


def told_by_helms_own_entry(s):
    """Whose server-side apply the chart reads the launched Secret's managed
    fields for (review review-135, findings 4 and 6): Helm's, by the release
    annotation Helm states on everything it applies, and no other's.

    A release a Helm 3 installed is merged client-side by a Helm 4 too
    (`--server-side=auto` follows the revision before), and a client-side
    merge deletes what the manifest before stated and the new one does not.
    So over such a release's Secret this checkout's chart must state every
    key as held, for a Helm 4: as a Helm 3 left it, and still once somebody
    else's server-side apply has written to it (`kubectl apply
    --server-side` of a label, say), which leaves an `Apply` entry that is
    not Helm's. Only Helm's own entry says Helm applies server-side here.

    Rendered, not upgraded: a stand-in Secret in a namespace of its own, as
    each case leaves one, and the chart's server dry run of an install over
    it. A whole second deployment, installed by a Helm 3 and upgraded by a
    Helm 4, is what this stands in for.
    """
    import base64
    import secrets as random

    if not run(HELM, "version", "--short").startswith("v4"):
        s.note("no Helm 4 here: whose server-side apply the chart reads is asked of a Helm 4's render")
        return
    print("U: the chart reads Helm's own server-side apply of the launched Secret, and no other's", flush=True)
    namespace, release = f"{NAMESPACE}-owners", "owners"
    name = f"{release}-meridian-runtime-broker-launched"
    values = ["--set", "deployment.id=DEP-e2e-owners", "--set", "deployment.enrolmentCode=ENR-e2e-owners",
              "--set", f"platform.address={PLATFORM_FROM_POD}"]

    def there(*args, **kwargs):
        return subprocess.run(["kubectl", "--namespace", namespace, *args],
                              capture_output=True, text=True, errors="replace", **kwargs)

    run("kubectl", "create", "namespace", namespace)
    # As a Helm 3 leaves it: made by a client-side create with the release's
    # metadata, its keys written by the broker's merge patch. No `Apply`.
    helms = {
        "labels": {"app.kubernetes.io/managed-by": "Helm"},
        "annotations": {"meta.helm.sh/release-name": release, "meta.helm.sh/release-namespace": namespace,
                        "helm.sh/resource-policy": "keep"},
    }
    made = there("create", "-f", "-", input=json.dumps(
        {"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "metadata": {"name": name, **helms}}))
    held = {f"e2e-owners.{key}": base64.b64encode(random.token_bytes(24)).decode() for key in ("password", "url")}
    written = there("patch", "secret", name, "--type=merge", "-p", json.dumps({"data": held}))
    s.check(made.returncode == 0 and written.returncode == 0,
            f"a launched Secret as a Helm 3's release holds one, in {namespace}: "
            f"exit {made.returncode} and {written.returncode}")

    def entries():
        fields = json.loads(there("get", "secret", name, "--show-managed-fields", "-o", "json").stdout or "{}")
        return sorted(f"{entry.get('operation')}:{entry.get('manager')}"
                      for entry in (fields.get("metadata") or {}).get("managedFields") or [])

    def asked(case, expected):
        stated, why = stated_over(HELM, release, namespace, values)
        s.check(
            stated is not None and stated == broker_logins.digests(expected),
            f"{case}, this chart states {'every key as held' if expected else 'no key'} for a Helm 4: "
            + (f"{sorted(stated)} of {sorted(held)}, the Secret's entries {entries()}"
               if stated is not None else f"not rendered ({why})"),
        )

    asked("over a Secret a Helm 3's release holds, no server-side apply ever made", held)

    labelled = there("apply", "--server-side", "--field-manager", "ops", "-f", "-", input=json.dumps(
        {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "labels": {"e2e.meridian.dev/ops": "true"}}}))
    s.note(f"a label applied server-side by another manager, ops: exit {labelled.returncode} {labelled.stderr.strip()[-200:]}")
    asked("over that Secret once another manager's server-side apply has labelled it", held)

    applied_by_helm = there("apply", "--server-side", "--force-conflicts", "--field-manager", "helm", "-f", "-",
                            input=json.dumps({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
                                              "metadata": {"name": name, **helms}}))
    s.note(f"and Helm's own server-side apply of it, stating no key: exit {applied_by_helm.returncode} "
           f"{applied_by_helm.stderr.strip()[-200:]}")
    asked("over that Secret once Helm's own server-side apply has written it, the keys the broker's", {})

    subprocess.run(["kubectl", "delete", "namespace", namespace, "--wait=false"], capture_output=True)


def kept_by_the_first_upgrade(s, held):
    """After the first upgrade onto this checkout's chart: each launched
    credential as it was, the one Helm shared now the broker's alone, and
    the one that was Helm's alone still stated by the chart, so still there.
    A sidecar reads its credential once, when its pod starts: one deleted
    and made again leaves a running plugin holding the old one."""
    if not held:
        return
    print("U: the first upgrade onto this chart left every launched credential as it was", flush=True)
    s.check(credential(STAND_IN) == held[STAND_IN] and not applied(STAND_IN) and bool(owners(STAND_IN)),
            f"{STAND_IN}'s, which Helm shared, is unchanged and the broker's alone: {owners(STAND_IN)}")
    # The broker makes a credential again within its five seconds: a
    # deleted one shows as another, not as none.
    time.sleep(10)
    s.check(credential(HELM_ALONE) == held[HELM_ALONE] and bool(applied(HELM_ALONE)),
            f"{HELM_ALONE}'s, which was Helm's alone, is unchanged, the chart still stating it: {owners(HELM_ALONE)}")


# What the published chart runs the pods holding a volume as, as this
# checkout's chart runs them: the conductor, the backup and the registry as
# 10001, the database as 70.
PUBLISHED_USERS = {"conductor": "10001", "database": "70", "registry": "10001", "backup": "10001"}


def volume_owners():
    """Who holds the key's and the database's volumes, read inside their
    pods: the conductor's user and its key's digest, the database's user and
    its PGDATA's mode and owner."""
    def said(target, script, *container):
        done = subprocess.run(["kubectl", "--namespace", NAMESPACE, "exec", target, *container, "--",
                               "sh", "-c", script], capture_output=True, text=True, errors="replace")
        return done.stdout.strip() if done.returncode == 0 else f"unread: {done.stderr.strip()[-160:]}"
    conductor = f"deploy/{RELEASE}-meridian-runtime-conductor"
    owned = {"conductor": said(conductor, "id -u"),
             "key": said(conductor, 'sha256sum < "$MERIDIAN_KEY_PATH" | cut -c1-64')}
    if ROUTE == "brought":
        database = f"{RELEASE}-meridian-runtime-database-0"
        owned["database"] = said(database, "id -u", "-c", "postgres")
        owned["pgdata"] = said(database, 'stat -c "%a %u" "$PGDATA"', "-c", "postgres")
    return owned


def owned_after_the_upgrade(s, before):
    """This checkout's chart runs the conductor as 10001 and the database
    as 70, the kubelet giving their volumes the pod's group, and each reads
    what the published chart's pods wrote: the same key, and a PGDATA its
    start left at 0700, owned by 70."""
    print("U: the volumes the published chart wrote, held by the users that run now", flush=True)
    after = volume_owners()
    s.note(f"after the upgrade: {after}")
    s.check(after["conductor"] == "10001", f"after the upgrade the conductor runs as 10001 ({after['conductor']})")
    s.check(len(before["key"]) == 64 and after["key"] == before["key"],
            f"and reads the key written before, the same key ({before['key'][:12]} then {after['key'][:12]})")
    if ROUTE == "brought":
        s.check(after["database"] == "70", f"after the upgrade the database runs as 70 ({after['database']})")
        s.check(after["pgdata"] == "700 70", f"and its PGDATA is 0700, owned by 70 ({after['pgdata']})")
        # Its first start as 70, on a volume the kubelet gave its group:
        # what the next start, with nothing to give, is compared with.
        STARTS.append(database_start())
        s.note(f"the database's start after the upgrade: {STARTS[-1]}")


STARTS = []


def database_start():
    """How long the database's pod took from being made to Ready, in
    seconds, and its readiness probe's period: a walk of its volume by the
    kubelet comes before its container starts, inside this."""
    pod = json.loads(kubectl("get", "pod", f"{FULL}-database-0", "-o", "json"))
    ready = next((c["lastTransitionTime"] for c in pod["status"].get("conditions", [])
                  if c["type"] == "Ready" and c["status"] == "True"), "")
    if not ready:
        return None
    def at(stamp):
        return datetime.datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").timestamp()
    period = next((c.get("readinessProbe", {}).get("periodSeconds", 10) for c in pod["spec"]["containers"]
                   if c["name"] == "postgres"), 10)
    return {"seconds": int(at(ready) - at(pod["metadata"]["creationTimestamp"])), "period": period}


FULL = f"{RELEASE}-meridian-runtime"
# The enrolment marker's digest, read where "$m" names it.
MARKER_READ = 'sha256sum < "$m" | cut -c1-64'


def said_in(target, script, *container):
    """What a shell script printed in a pod, or "unread: <why>"."""
    done = subprocess.run(["kubectl", "--namespace", NAMESPACE, "exec", target, *container, "--", "sh", "-c", script],
                          capture_output=True, text=True, errors="replace")
    return done.stdout.strip() if done.returncode == 0 else f"unread: {done.stderr.strip()[-160:]}"


def helm_conflicts(release=None, namespace=None):
    """Under Helm 4, over a release whose newest revision it applied on
    the server, the chart's own fields taken back, as `meridian
    upgrade-deployment` takes them. Helm 4 applies a release as it last
    applied it, and over a revision a Helm 3 made (`meridian
    rollback-deployment`'s, where its image carries one) it merges on the
    client and refuses the flag: PR CI 48178530238 (host paths),
    "forceConflicts enabled when serverSideApply disabled"."""
    if not run(HELM, "version", "--short").startswith("v4"):
        return []
    metadata = run(HELM, "get", "metadata", release or RELEASE, "--namespace", namespace or NAMESPACE, "-o", "json")
    try:
        return ["--force-conflicts"] if rollout.applied_on_server(metadata) else []
    except ValueError as unread:
        raise SystemExit(f"how Helm last applied {release or RELEASE} could not be read: {unread}") from None


def images_on_every_node(s, when):
    """Before an upgrade or a rollback of the upgrade runs: every node holds
    the images this checkout's pods and hooks start from (NODE_IMAGES), as
    the ha upgrade proves it (e2e/failover/run.py, images_on_every_node):
    one a node lacks handed over again by the harness's own import, every
    node asked again, and the run stopped naming the node and the image
    where one still lacks it. Not asked with no IMAGE_LOAD."""
    if not IMAGE_LOAD:
        return

    def listed(node):
        done = subprocess.run(["docker", "exec", node, "crictl", "images"], capture_output=True, text=True,
                              errors="replace")
        return done.stdout if done.returncode == 0 else None

    def load(images):
        done = subprocess.run([*IMAGE_LOAD.split(), *images], capture_output=True, text=True, errors="replace")
        print("\n".join(f"    | {line[:300]}" for line in (done.stdout + done.stderr).strip().splitlines()[-20:]),
              flush=True)
    nodes = sorted(n["metadata"]["name"] for n in json.loads(run("kubectl", "get", "nodes", "-o", "json"))["items"])
    first, still = rollout.images_held(nodes, NODE_IMAGES, listed, load)
    if first:
        s.note(f"{when}: {'; '.join(f'{node} lacked {image}' for node, image in first)}: handed over again")
    lacking = "; ".join(f"{node} lacks {image}" for node, image in still)
    s.check(not still, f"{when}: every node holds {', '.join(NODE_IMAGES)}" + (f" ({lacking})" if lacking else ""))
    if still:
        raise SystemExit(f"{when}: {lacking}")


def helm_revision():
    return int(json.loads(run(HELM, "status", RELEASE, "--namespace", NAMESPACE, "-o", "json"))["version"])


def published_again(s):
    """The published chart rendered again over the deployment first run set
    up, nothing changed: the revision a rollback to the published chart
    returns to (rolled_back_to_published), as a deployment's revisions after
    its first run are. The install's own was rendered before first run
    started the database, at no members, which a rollback to it would apply."""
    images_on_every_node(s, "before the published chart rendered again")
    done = subprocess.run([HELM, "upgrade", RELEASE, *PUBLISHED, "--namespace", NAMESPACE,
                           "--reset-then-reuse-values", "--timeout", "10m", *helm_conflicts()],
                          capture_output=True, text=True, errors="replace")
    s.check(done.returncode == 0, "the published chart rendered again after first run, nothing changed"
            + ("" if done.returncode == 0 else f": {done.stderr.strip()[-300:]}"))
    rolled_out(s, "the published chart rendered again")
    return helm_revision()


def job_end(name):
    """"ok" or "failed" once the Job has ended, by its conditions; "" before."""
    said = json.loads(kubectl("get", "job", name, "-o", "json"))["status"].get("conditions", [])
    ended = {c["type"] for c in said if c.get("status") == "True"}
    return "ok" if "Complete" in ended else ("failed" if "Failed" in ended else "")


def job_read(name, ok):
    """A Job the harness made, deleted once read: left, it is a finished
    Job from before the next revision, which the release leaves none of
    (PR CI 48178530238: "left: ['e2e-backup-before']"). What its pods said
    is printed first where it failed, since they go with it."""
    if not ok:
        said = subprocess.run(["kubectl", "--namespace", NAMESPACE, "logs", "-l", f"job-name={name}",
                               "--all-containers", "--prefix", "--tail=40"], capture_output=True, text=True,
                              errors="replace")
        print("\n".join(f"    | {line[:300]}" for line in (said.stdout + said.stderr).splitlines()), flush=True)
    subprocess.run(["kubectl", "--namespace", NAMESPACE, "delete", "job", name, "--ignore-not-found", "--wait"],
                   capture_output=True)
    return ok


def harness_jobs_swept():
    """Every Job the harness made itself deleted (rollout.harness_made),
    before a check of the Jobs a revision left: those it deleted."""
    made = rollout.harness_made(kubectl("get", "jobs", "-o", "jsonpath={.items[*].metadata.name}").split())
    for name in made:
        subprocess.run(["kubectl", "--namespace", NAMESPACE, "delete", "job", name, "--ignore-not-found", "--wait"],
                       capture_output=True)
    return made


def job_ran(name, *create):
    """A Job made by `kubectl create job ...` run to its end and deleted:
    whether it succeeded, and its node."""
    subprocess.run(["kubectl", "--namespace", NAMESPACE, "delete", "job", name, "--ignore-not-found", "--wait"],
                   capture_output=True)
    kubectl("create", *create)
    done = wait_for(f"the Job {name}", lambda: job_end(name), seconds=600)
    node = kubectl("get", "pods", "-l", f"job-name={name}", "-o", "jsonpath={.items[0].spec.nodeName}")
    return job_read(name, done == "ok"), node


def node_backups(node):
    """The sealed backups on the backups' claim, read on `node` where its
    volume is, by name, with their owner."""
    volume = kubectl("get", "pvc", UPGRADE_BACKUP_CLAIM, "-o", "jsonpath={.spec.volumeName}")
    spec = json.loads(run("kubectl", "get", "pv", volume, "-o", "json"))["spec"]
    path = (spec.get("local") or spec.get("hostPath") or {}).get("path", "")
    done = subprocess.run(["docker", "exec", node, "sh", "-c",
                           f"cd '{path}' 2>/dev/null && stat -c '%n %u' *.meridian-backup 2>/dev/null"],
                          capture_output=True, text=True, errors="replace")
    return dict(line.rsplit(" ", 1) for line in done.stdout.split("\n") if line.strip())


def archived(*args):
    """pgBackRest in the database's archive container, as the database's
    user: switching to it where the container runs as root."""
    script = ('if [ "$(id -u)" = 0 ]; then exec su-exec postgres pgbackrest --stanza=meridian "$@"; '
              'else exec pgbackrest --stanza=meridian "$@"; fi')
    return subprocess.run(["kubectl", "--namespace", NAMESPACE, "exec", f"{FULL}-database-0", "-c", "archive", "--",
                           "sh", "-c", script, "sh", *args], capture_output=True, text=True, errors="replace")


def base_backups():
    """The archive's base backups by label: none where it cannot be read."""
    said = archived("info", "--output=json")
    try:
        return [b["label"] for stanza in json.loads(said.stdout or "[]") for b in stanza.get("backup", [])]
    except (ValueError, KeyError, TypeError):
        return []


def backed_up_before(s):
    """The backups, before: under the published chart, a
    backup made from the CronJob onto its claim, taking a base backup into
    the WAL archive beside it."""
    print("U: backed up on a claim, the WAL archive beside it, by the published chart", flush=True)
    wait_for("the archive's stanza", lambda: "the stanza holds this database" in subprocess.run(
        ["kubectl", "--namespace", NAMESPACE, "logs", f"{FULL}-database-0", "-c", "archive", "--tail=-1"],
        capture_output=True, text=True, errors="replace").stdout, seconds=300)
    ok, node = job_ran("e2e-backup-before", "job", "e2e-backup-before", f"--from=cronjob/{FULL}-backup")
    files = node_backups(node)
    s.check(ok and len(files) == 1 and set(files.values()) == {PUBLISHED_USERS["backup"]},
            f"before: a backup written to its claim by {PUBLISHED_USERS['backup']}, a base backup into the archive beside it ({files})")
    return {"node": node, "files": files, "sets": base_backups()}


def backed_up_after(s, before):
    """The backups, after: the backup runs as the conductor's user (10001)
    and the database as 70, both in the claim's group. The archive serves
    from what the published chart's wrote; a backup made after writes a new
    sealed file as 10001 and removes the one before in its rotation
    (backup.keep 1);
    the archive takes a new base backup and expires the one taken before
    (backup.keep is also how many base backups the archive keeps), and
    finds a segment archived."""
    print("U: backed up on the claim after the upgrade", flush=True)
    s.check(bool(wait_for("the archive's stanza after the upgrade", lambda: "the stanza holds this database" in
                          subprocess.run(["kubectl", "--namespace", NAMESPACE, "logs", f"{FULL}-database-0", "-c",
                                          "archive", "--tail=-1"], capture_output=True, text=True,
                                         errors="replace").stdout, seconds=300)),
            "after: the archive found its stanza in the archive the published chart's wrote")
    ok, node = job_ran("e2e-backup-after", "job", "e2e-backup-after", f"--from=cronjob/{FULL}-backup")
    files = node_backups(node)
    s.check(ok and len(files) == 1 and set(files.values()) == {"10001"} and not set(files) & set(before["files"]),
            f"after: a backup written to its claim by 10001, its rotation removing the one written before "
            f"({before['files']} then {files})")
    sets = base_backups()
    s.check(rollout.expired_in_place(before["sets"], sets),
            f"after: the archive holds the base backup taken now in place of the one taken before, expired at "
            f"backup.keep 1 ({before['sets']} then {sets})")
    checked = archived("check")
    s.check(checked.returncode == 0, "after: a segment archived and found there (pgBackRest's check)"
            + ("" if checked.returncode == 0 else f": {(checked.stdout + checked.stderr)[-300:]}"))


def store_pod():
    return kubectl("get", "pods", "-l", f"meridian.dev/instance={STORE_INSTANCE}", "--field-selector=status.phase=Running",
                   "-o", "jsonpath={.items[0].metadata.name}")


def stored_before(s):
    """Plugin storage, before: an edge plugin's storage written under the
    published chart, by the plugin's own user, its file's owner read."""
    print("U: an edge plugin's storage written before the upgrade", flush=True)
    pod = wait_for("the edge plugin's pod", store_pod, seconds=300)
    said = said_in(pod, 'echo before > "$MERIDIAN_STORAGE_DIR/e2e-before" && stat -c "%u %g %a" '
                        '"$MERIDIAN_STORAGE_DIR/e2e-before"', "-c", "plugin")
    s.check(not said.startswith("unread") and not said.startswith("0 "),
            f"before: the edge plugin wrote its storage as its own user, not root ({said})")
    return {"pod": pod, "owner": said}


def stored_after(s, before):
    """Plugin storage, after: the plugin's pod made again by this checkout's
    chart, its seccomp profile RuntimeDefault, reads what it wrote before
    and writes again; the plugin's user and the storage's group unchanged."""
    print("U: the edge plugin's storage after the upgrade", flush=True)
    pod = wait_for("the edge plugin's pod made again", lambda: (p := store_pod()) != before["pod"] and p, seconds=300)
    profile = kubectl("get", "pod", pod, "-o", "jsonpath={.spec.securityContext.seccompProfile.type}")
    said = said_in(pod, 'cat "$MERIDIAN_STORAGE_DIR/e2e-before" && stat -c "%u %g %a" "$MERIDIAN_STORAGE_DIR/e2e-before" '
                        '&& echo after > "$MERIDIAN_STORAGE_DIR/e2e-after" && echo written', "-c", "plugin")
    s.check(profile == "RuntimeDefault" and said.split("\n") == ["before", before["owner"], "written"],
            f"after: the edge plugin, seccomp {profile or 'unset'}, read what it wrote before, its owner "
            f"{before['owner']}, and wrote again ({said!r})")


def backed_up_with_storage(s):
    """The backups with plugin storage: `meridian backup` after the
    upgrade, as an administrator takes one, onto the claim, the edge
    plugin's storage read in the backup's pod as the plugins' user and group
    and sealed with the rest."""
    print("U: `meridian backup` after the upgrade, the edge plugin's storage in it", flush=True)
    workdir = tempfile.mkdtemp(prefix="meridian-upgrade-e2e-", dir=os.environ.get("E2E_WORKDIR"))
    os.chmod(workdir, 0o777)
    kubeconfig = os.environ.get("KUBECONFIG") or os.path.expanduser("~/.kube/config")
    done = subprocess.run(["docker", "run", "--rm", "--network", "host", "-v", f"{kubeconfig}:/kube/config:ro",
                           "-e", "KUBECONFIG=/kube/config", "-v", f"{workdir}:/work", "-w", "/work", CLI_IMAGE,
                           "backup", "--release", RELEASE, "-n", NAMESPACE, "--to", "/work"],
                          capture_output=True, text=True, errors="replace")
    for line in (done.stdout + done.stderr).splitlines():
        print(f"    | {line[:300]}", flush=True)
    claim = f"{FULL}-storage-{STORE_INSTANCE}"
    sealed = [f for f in os.listdir(workdir) if f.endswith(".meridian-backup")]
    s.check(done.returncode == 0 and f"plugin storage: {claim}" in done.stdout and len(sealed) == 1,
            f"after: meridian backup, sealed, the edge plugin's storage in it: exit {done.returncode}, {sealed}")
    subprocess.run(["rm", "-rf", workdir], capture_output=True)


REGISTRY = f"{RELEASE}-meridian-runtime-registry"
# The image the registry's checks push, copied inside a pod: from Google's
# mirror of Docker Hub's library, which has no pull limit for a pod with no
# account. Docker Hub itself refused the copy, 429, on every try of the
# upload's Job (PR CI 49206071613, k3s v1.33.13).
PUSHED_FROM = "mirror.gcr.io/library/busybox:1.36"


def crane(name, *args):
    """crane run in the cluster against the registry, as the release's pod
    the registry admits (the R step's upload): whether it succeeded."""
    command = json.dumps(list(args))
    apply(f"""
apiVersion: batch/v1
kind: Job
metadata: {{name: {name}}}
spec:
  backoffLimit: 4
  template:
    metadata: {{labels: {{app.kubernetes.io/instance: {RELEASE}}}}}
    spec:
      restartPolicy: Never
      initContainers:
        - name: until-reachable
          image: curlimages/curl:8.10.1
          command: [sh, -c, "for i in $(seq 1 60); do curl -sf -o /dev/null http://{REGISTRY}:5000/v2/ && exit 0; sleep 1; done; exit 1"]
      containers:
        - name: crane
          image: gcr.io/go-containerregistry/crane:v0.22.1
          args: {command}
""")
    return job_read(name, wait_for(f"the Job {name}", lambda: job_end(name), seconds=300) == "ok")


def pulled(name, tag):
    """Whether the node pulled e2e/busybox:`tag` from the registry, through
    its node proxy, a tag no pod on it pulled before."""
    apply(f"""
apiVersion: v1
kind: Pod
metadata: {{name: {name}}}
spec:
  restartPolicy: Never
  containers:
    - name: pulled
      image: localhost:{REGISTRY_PORT}/e2e/busybox:{tag}
      imagePullPolicy: Always
      command: [echo, pulled]
""")
    try:
        wait_for(f"the pull of {tag}", lambda: kubectl("get", "pod", name, "-o", "jsonpath={.status.phase}")
                 in ("Succeeded", "Failed"), seconds=180)
    except SystemExit as never:
        # An image that is not there is a pull that failed, not the run's end.
        waiting = kubectl("get", "pod", name, "-o", "jsonpath={.status.containerStatuses[*].state.waiting.reason}")
        print(f"    | {never}: {waiting or 'no reason given'}", flush=True)
        return False
    return kubectl("get", "pod", name, "-o", "jsonpath={.status.phase}") == "Succeeded"


def registry_said():
    """The registry's user, and the first few files or directories under its
    store, below its volume's root, that 10001 does not own: the published
    chart's registry runs as 10001, as this checkout's does, and owns what it
    writes."""
    return (said_in(f"{REGISTRY}-0", "id -u", "-c", "registry"),
            said_in(f"{REGISTRY}-0", "find /var/lib/registry -mindepth 1 ! -user 10001 2>/dev/null | head -3",
                    "-c", "registry"))


def pushed_before(s):
    """The pushed image, before: e2e/busybox:1 put in the registry under
    the published chart, as the R step's upload puts it there."""
    print("U: an image pushed to the registry before the upgrade", flush=True)
    wait_for("the registry", lambda: "1/1" in kubectl("get", "statefulset", REGISTRY, "--no-headers"), seconds=300)
    user, _ = registry_said()
    pushed = crane("e2e-push-before", "copy", "--insecure", PUSHED_FROM, f"{REGISTRY}:5000/e2e/busybox:1")
    s.check(pushed and user == PUBLISHED_USERS["registry"],
            f"before: e2e/busybox:1 pushed to the registry, which runs as {PUBLISHED_USERS['registry']} ({user})")


def registry_after_the_upgrade(s):
    """The pushed image: the image pushed before the upgrade, which the published
    chart's registry wrote, read after it by the registry running as 10001,
    every file below its store's root 10001's; a new
    image pushed from it under the directories made before, and pulled by
    the node."""
    print("U: the registry after the upgrade", flush=True)
    wait_for("the registry", lambda: "1/1" in kubectl("get", "statefulset", REGISTRY, "--no-headers"), seconds=300)
    user, not_own = registry_said()
    s.check(user == "10001" and not not_own,
            f"after: the registry runs as 10001 ({user}), every file under its store 10001's "
            f"({not_own or 'none of another user'})")
    pushed = crane("e2e-push-after", "mutate", "--insecure", "--label", "e2e=after",
                   f"{REGISTRY}:5000/e2e/busybox:1", "-t", f"{REGISTRY}:5000/e2e/busybox:2")
    s.check(pushed, "after: e2e/busybox:1, pushed before the upgrade, read, and e2e/busybox:2 pushed from it")
    s.check(pulled("e2e-pulled-after", 2), f"after: the node pulled localhost:{REGISTRY_PORT}/e2e/busybox:2")


def not_walked_again(s):
    """Nothing walked again: a second start under this checkout's chart, as the
    next chart's upgrade makes, walks nothing on the database's volume: its
    root already holds the pod's group (fsGroupChangePolicy:
    OnRootMismatch), so every file Postgres did not write across the restart
    keeps its change time (a walk's chgrp and chmod move it, the content's
    time not), its PGDATA is still 0700, owned by 70, and the start is no
    longer than the first one after the upgrade, which the walk was part
    of, within one readiness probe's period. The key's and the registry's
    volumes are walked at every start by design (Always). Can't fail first
    against the chart before it: that one gave no volume a group."""
    if ROUTE != "brought":
        return
    print("U: started again under this chart: the database's volume not walked again", flush=True)
    database = f"{FULL}-database-0"
    # Every file's content time and change time, by path, on the volume.
    listing = ('cd "$(dirname "$PGDATA")" && find . -xdev -type f -exec stat -c "%Y %Z %n" {} + 2>/dev/null')

    def read():
        said = said_in(database, listing, "-c", "postgres")
        return {} if said.startswith("unread") else {
            line.split(" ", 2)[2]: tuple(line.split(" ", 2)[:2]) for line in said.splitlines() if line.count(" ") >= 2}
    before = read()
    kubectl("rollout", "restart", f"statefulset/{FULL}-database")
    time.sleep(5)
    rolled_out(s, "started again")
    after = read()
    unwritten = [path for path in before if path in after and after[path][0] == before[path][0]]
    moved = [path for path in unwritten if after[path][1] != before[path][1]]
    s.check(len(unwritten) >= 100 and not moved,
            f"started again: of the database volume's {len(before)} files, the {len(unwritten)} Postgres did not "
            f"write kept their change time" + (f"; moved: {moved[:5]}" if moved else ""))
    pgdata = said_in(database, 'stat -c "%a %u" "$PGDATA"', "-c", "postgres")
    s.check(pgdata == "700 70", f"started again: PGDATA is 0700, owned by 70 ({pgdata})")
    first, second = (STARTS or [None])[0], database_start()
    s.check(bool(first and second) and second["seconds"] <= first["seconds"] + second["period"] + 1,
            f"started again: the database's start, {second and second['seconds']}s, no longer than its first after "
            f"the upgrade, {first and first['seconds']}s, within one readiness period ({second and second['period']}s)")


def broker_logins_held(s):
    """The stores' broker logins, held over this run (broker_logins.py)."""
    def connections():
        local, forward = forwarded(f"{FULL}-broker-0", 8222)
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{local}{broker_logins.CONNECTIONS}", timeout=10) as said:
                return [json.loads(said.read())]
        finally:
            forward.kill()
    return broker_logins.Logins(
        s, kubectl, connections, lambda: json.loads(kubectl(
            "get", "pods", "-l", f"app.kubernetes.io/instance={RELEASE}", "-o", "json"))["items"], f"{FULL}-broker",
        run(HELM, "version", "--short"))


def rolled_back_to_published(s, settled, before, schemas, session, across=False, logins=None):
    """The way back, and up again. Rolled
    back over this checkout's chart to the published chart's revision, as
    `meridian rollback-deployment` runs it: its pods run as the published
    chart runs them (PUBLISHED_USERS), reading the key, the database and the
    registry the upgrade wrote, and the registry and a backup written
    again; then upgraded again, where each reads what was written while
    rolled back.

    Where the upgrade moved the dashboard's schema (`schemas`, each store's
    before it), the published release's dashboard refuses it and does not
    serve (rolled_back_as_ruled), and upgraded again the schema is as it
    was, its migration applied nothing, and `session`, made before the
    rollback, is still read.

    `across` the bus's grammar change (Q80; rollout.py, BROKER_REFUSED)
    each pod not ready is held to its reason by what it said and nothing is
    restarted (rolled_back_as_ruled); a conductor the upgraded broker
    refused is read as one that does not serve (conductor_down). Nothing
    here asks a store to serve while rolled back: the key, the rows, the
    registry and the backup are read and written in their pods. Upgraded
    again, everything is asserted whole."""
    print("U: rolled back to the published chart, written to, and upgraded again", flush=True)
    moved = moved_by_the_upgrade(s, schemas)
    if moved is None:
        return
    floor_held(s, "after the upgrade", written=True)
    images_on_every_node(s, "before the rollback")
    ahead = broker_logins.Ahead(s, kubectl, apply, psql, f"{FULL}-broker", f"{FULL}-bor")
    back = subprocess.run([HELM, "rollback", RELEASE, str(settled), "--namespace", NAMESPACE, "--timeout", "10m"],
                          capture_output=True, text=True, errors="replace")
    s.check(back.returncode == 0, f"rolled back to the published chart's revision {settled}"
            + ("" if back.returncode == 0 else f": {back.stderr.strip()[-300:]}"))
    if back.returncode != 0:
        return
    rolled_back_as_ruled(s, "rolled back to the published chart", moved, across=across)
    floor_held(s, "rolled back", rolled_back=True)
    logins.rolled_back()
    # Across a config migration the published release's conductor refuses it,
    # and with one copy none serves (as ruled): its user, its key and the
    # enrolment marker are read again after the second upgrade. The same
    # where, across the bus's grammar change, the upgraded broker refused it.
    down = conductor_down(moved, across)
    if down:
        s.note("rolled back across a config migration, or the conductor refused by the upgraded broker: no copy of "
               "the conductor serves, as ruled; its user, its key and the enrolment marker are read after the "
               "second upgrade")
        owned = volume_owners()
    else:
        owned = wait_for("the conductor as the published chart runs it",
                         lambda: (o := volume_owners())["conductor"] == PUBLISHED_USERS["conductor"] and o)
        s.check(bool(owned) and owned["key"] == before["key"],
                f"rolled back: the conductor runs as {PUBLISHED_USERS['conductor']} and reads the same key ({owned})")
    if ROUTE == "brought":
        s.check(owned.get("database") == PUBLISHED_USERS["database"] and owned.get("pgdata") == "700 70",
                f"rolled back: the database runs as {PUBLISHED_USERS['database']}, its PGDATA 0700 and owned by 70 "
                f"({owned})")
        s.check(bool(wait_for("the database's rows", lambda: psql("select count(*) from config_user_group"), 300)),
                "rolled back: the database's rows read")
    user, _ = registry_said()
    s.check(user == PUBLISHED_USERS["registry"], f"rolled back: the registry runs as {PUBLISHED_USERS['registry']} ({user})")
    pushed = crane("e2e-push-back", "mutate", "--insecure", "--label", "e2e=back",
                   f"{REGISTRY}:5000/e2e/busybox:2", "-t", f"{REGISTRY}:5000/e2e/busybox:back")
    s.check(pushed, "rolled back: e2e/busybox:2, pushed after the upgrade, read, and e2e/busybox:back pushed while "
            "rolled back")
    if UPGRADE_BACKUPS:
        ok, node = job_ran("e2e-backup-back", "job", "e2e-backup-back", f"--from=cronjob/{FULL}-backup")
        written_back = node_backups(node)
        s.check(ok and list(written_back.values()) == [PUBLISHED_USERS["backup"]],
                f"rolled back: a backup written by {PUBLISHED_USERS['backup']}, alone after its rotation ({written_back})")
    # The enrolment marker beside the key, written again as a new file
    # readable by its writer alone, as a conductor enrolling while rolled
    # back writes it.
    marker = "" if down else said_in(
        f"deploy/{FULL}-conductor", f'm="${{MERIDIAN_KEY_PATH%.pem}}.enrolled"; {MARKER_READ} '
        '&& cp "$m" "$m.new" && chmod 0600 "$m.new" && mv "$m.new" "$m" && stat -c "%u %a" "$m"')
    if not down:
        s.check(marker.split("\n")[-1:] == [f"{PUBLISHED_USERS['conductor']} 600"],
                f"rolled back: the enrolment marker written again by {PUBLISHED_USERS['conductor']}, 0600 ({marker})")

    ahead.shown()
    repository, _, tag = IMAGE.rpartition(":")
    images_on_every_node(s, "before the second upgrade")
    again = subprocess.run([HELM, "upgrade", RELEASE, CHART, "--namespace", NAMESPACE, "--reset-then-reuse-values",
                            "--timeout", "10m", *helm_conflicts(), "--set", f"image.repository={repository}",
                            "--set", f"image.tag={tag}"], capture_output=True, text=True, errors="replace")
    s.check(again.returncode == 0, "upgraded again over what was written while rolled back"
            + ("" if again.returncode == 0 else f": {again.stderr.strip()[-300:]}"))
    if again.returncode != 0:
        return
    rolled_out(s, "upgraded again")
    logins.upgraded_again()
    floor_held(s, "upgraded again, the floor adopted")
    if moved:
        migrated_nothing(s, "upgraded again", moved)
        s.check(ADMIN_HOME in get("/", session),
                "upgraded again: the session made before the rollback is still read, and its person still a "
                "deployment admin")
    owned = wait_for("the conductor as 10001", lambda: (o := volume_owners())["conductor"] == "10001" and o)
    s.check(owned["key"] == before["key"], f"upgraded again: the conductor runs as 10001 and reads the same key ({owned})")
    if ROUTE == "brought":
        s.check(owned.get("database") == "70" and owned.get("pgdata") == "700 70",
                f"upgraded again: the database runs as 70, its PGDATA 0700 and owned by 70 ({owned})")
    # The marker written while rolled back, read by the conductor's user: the key's volume
    # takes the conductor's group at every mount (fsGroupChangePolicy:
    # Always), and the conductor started on it, enrolled, without a restart.
    read = said_in(f"deploy/{FULL}-conductor", f'm="${{MERIDIAN_KEY_PATH%.pem}}.enrolled"; {MARKER_READ}')
    restarts = kubectl("get", "pods", "-l", f"app.kubernetes.io/instance={RELEASE},meridian.dev/component=conductor",
                       "-o", "jsonpath={.items[*].status.containerStatuses[*].restartCount}").split()
    s.check((down or read == marker.split("\n")[0]) and len(read) == 64 and set(restarts) <= {"0"},
            f"upgraded again: the conductor, as 10001, reads the marker"
            f"{' (none written while rolled back: no conductor served)' if down else ' written while rolled back, the same one,'}"
            f" and started once ({read[:12] or 'unread'}; restarts {restarts})")
    wait_for("the registry", lambda: "1/1" in kubectl("get", "statefulset", REGISTRY, "--no-headers"), seconds=300)
    user, not_own = registry_said()
    s.check(user == "10001" and not not_own,
            f"upgraded again: the registry runs as 10001 ({user}), what was written while rolled back 10001's "
            f"({not_own or 'none of another user'})")
    pushed = crane("e2e-push-again", "mutate", "--insecure", "--label", "e2e=again",
                   f"{REGISTRY}:5000/e2e/busybox:back", "-t", f"{REGISTRY}:5000/e2e/busybox:3")
    s.check(pushed, "upgraded again: e2e/busybox:back, pushed while rolled back, read, and e2e/busybox:3 pushed under "
            "what was made then")
    s.check(pulled("e2e-pulled-again", 3), f"upgraded again: the node pulled localhost:{REGISTRY_PORT}/e2e/busybox:3")
    if UPGRADE_BACKUPS:
        ok, node = job_ran("e2e-backup-again", "job", "e2e-backup-again", f"--from=cronjob/{FULL}-backup")
        again = node_backups(node)
        s.check(ok and list(again.values()) == ["10001"] and not set(again) & set(written_back),
                f"upgraded again: a backup written by 10001, its rotation removing the one written while rolled back "
                f"({written_back} then {again})")


def on_host_paths(s):
    """Host paths: storage where the kubelet gives a volume no group. A
    deployment of the published chart of its own, with a deployment of its
    own on the platform, taken through first run by the wizard as this
    run's own is, its conductor and its database run as root
    (kept_as_root), its key and its database's data on hostPath volumes (as
    local-path's `volumeType: hostPath` makes them), written by those root
    pods, its backups on backup.path, a directory on the node, with the WAL
    archive beside them, and an edge plugin whose image names no user
    (postgres:16-alpine's); upgraded to this checkout's chart without those
    settings, whose conductor (10001) can't read
    the key root wrote and stops naming it, so the upgrade's rollout never
    completes, while a backup is still written to backup.path by root
    beside a database now running as 70, and the plugin's container, held
    to runAsNonRoot, waits in CreateContainerConfigError naming its image;
    rolled back as an administrator does, by `meridian rollback-deployment`,
    its key and rows as they were; then upgraded with the conductor and the
    database kept as root (conductor.runAsUser and database.runAsUser 0) and
    podSecurityContext.runAsNonRoot false, which starts, reads both, and
    runs the plugin.

    First run is the wizard's, reached through the cluster's ingress
    controller at a name of this deployment's own over plain HTTP, its
    steps held to one limit, 600 s from the install, as the enforced
    install's are: before it the database has no member, the archive takes
    no base backup, a backup is not counted against backup.keep, and
    `meridian rollback-deployment` waits on components that can't start
    (PR CI 48178530238)."""
    namespace, release = f"{NAMESPACE}-hostpath", f"{RELEASE}-hostpath"
    full, klass = f"{release}-meridian-runtime", f"{NAMESPACE}-hostpath"
    wizard = f"http://{HOSTPATH_HOST}"
    print(f"H0: storage that takes no group: a deployment of its own in {namespace}, on hostPath volumes, "
          "through first run", flush=True)
    deployment_id = platform(
        "register_deployment", "--organisation", "E2E", "--deployment", f"{release}-{RUN}"
    ).splitlines()[-1]
    enrolment_code = platform("issue_enrolment_code", "--deployment", deployment_id).splitlines()[-1]

    def there(*args):
        return subprocess.run(["kubectl", "--namespace", namespace, *args], capture_output=True, text=True,
                              errors="replace")

    def inside(target, script, *container):
        done = there("exec", target, *container, "--", "sh", "-c", script)
        return done.stdout.strip() if done.returncode == 0 else f"unread: {done.stderr.strip()[-160:]}"

    def helm(*args):
        return subprocess.run([HELM, *args, "--namespace", namespace], capture_output=True, text=True,
                              errors="replace")

    def settled(seconds=420, conductor=True):
        for what in ([f"deployment/{full}-conductor"] if conductor else []) + [f"statefulset/{full}-database"]:
            there("rollout", "status", what, f"--timeout={seconds}s")

    def held():
        key = inside(f"deploy/{full}-conductor", 'id -u; sha256sum < "$MERIDIAN_KEY_PATH" | cut -c1-64')
        rows = inside(f"{full}-database-0", "psql -U postgres -tAc 'select v from e2e_hostpath'", "-c", "postgres")
        return key, rows

    def held_on_the_node():
        """held()'s reading with no conductor to read in (amendment 3 of
        2026-12-12): the key on the node's host path, its owner (root wrote
        it, as held()'s `id -u` of the root conductor says) and its digest,
        and the rows through the database's pod."""
        named = there("get", "deployment", f"{full}-conductor", "-o", "jsonpath={.spec.template.spec.containers"
                      "[?(@.name==\"conductor\")].env[?(@.name==\"MERIDIAN_KEY_PATH\")].value}").stdout.strip()
        done = subprocess.run(["docker", "exec", node, "sh", "-c",
                               f'k="{paths["key"]}/{os.path.basename(named)}"; stat -c %u "$k" && '
                               f'sha256sum < "$k" | cut -c1-64'], capture_output=True, text=True, errors="replace")
        key = done.stdout.strip() if done.returncode == 0 and named else \
            f"unread: {named or 'no MERIDIAN_KEY_PATH'}: {done.stderr.strip()[-160:]}"
        rows = inside(f"{full}-database-0", "psql -U postgres -tAc 'select v from e2e_hostpath'", "-c", "postgres")
        return key, rows

    def backup_ran(name):
        """A backup Job from the CronJob run to its end: whether it
        succeeded, and the sealed backups on backup.path, by name, with
        their owner."""
        there("delete", "job", name, "--ignore-not-found", "--wait")
        there("create", "job", name, f"--from=cronjob/{full}-backup")

        def ended():
            said = json.loads(there("get", "job", name, "-o", "json").stdout or "{}")
            done = {c["type"] for c in said.get("status", {}).get("conditions", []) if c.get("status") == "True"}
            return "ok" if "Complete" in done else ("failed" if "Failed" in done else "")
        ok = wait_for(f"the Job {name}", ended, seconds=600) == "ok"
        listed = subprocess.run(["docker", "exec", node, "sh", "-c",
                                 f"cd '{backups}' 2>/dev/null && stat -c '%n %u' *.meridian-backup 2>/dev/null"],
                                capture_output=True, text=True, errors="replace")
        return ok, dict(line.rsplit(" ", 1) for line in listed.stdout.split("\n") if line.strip())

    def archive_held(when):
        """The archive's stanza found, then its base backups by label."""
        s.check(bool(wait_for(f"the archive's stanza {when}", lambda: "the stanza holds this database" in there(
            "logs", f"{full}-database-0", "-c", "archive", "--tail=-1").stdout, seconds=300)),
            f"host paths: {when}, the archive found its stanza on backup.path")

    def archived(*args):
        script = ('if [ "$(id -u)" = 0 ]; then exec su-exec postgres pgbackrest --stanza=meridian "$@"; '
                  'else exec pgbackrest --stanza=meridian "$@"; fi')
        return there("exec", f"{full}-database-0", "-c", "archive", "--", "sh", "-c", script, "sh", *args)

    def base_backups():
        try:
            return [b["label"] for stanza in json.loads(archived("info", "--output=json").stdout or "[]")
                    for b in stanza.get("backup", [])]
        except (ValueError, KeyError, TypeError):
            return []

    def plugin():
        """The edge plugin's container: its state's reason and message
        where it waits, "running" where it runs, and its image."""
        said = json.loads(there("get", "pods", "-l", f"meridian.dev/instance={STORE_INSTANCE}", "-o", "json").stdout
                          or "{}")
        for pod in said.get("items", []):
            if pod["metadata"].get("deletionTimestamp"):
                continue
            for status in pod.get("status", {}).get("containerStatuses", []):
                if status["name"] == "plugin":
                    state = status.get("state", {})
                    if "running" in state:
                        return {"state": "running", "image": status.get("image", "")}
                    waiting = state.get("waiting", {})
                    return {"state": waiting.get("reason", ""), "message": waiting.get("message", ""),
                            "image": status.get("image", "")}
        return {}

    node = run("kubectl", "get", "nodes", "-o", "jsonpath={.items[0].metadata.name}")
    backups = f"/var/lib/meridian-e2e-hostpath/{namespace}/backups"
    rootless = "postgres:16-alpine"
    paths = {"key": f"/var/lib/meridian-e2e-hostpath/{namespace}/key",
             "data": f"/var/lib/meridian-e2e-hostpath/{namespace}/data"}
    claims = {"key": f"{full}-key", "data": f"data-{full}-database-0"}
    repository, _, tag = IMAGE.rpartition(":")
    ours = ["--set", f"image.repository={repository}", "--set", f"image.tag={tag}"]
    # What storage that takes no group needs of a chart whose pods run as
    # users of their own: the published one is installed so, the upgrade
    # leaves it out, and the last puts it back.
    kept_as_root = ["--set", "conductor.runAsUser=0", "--set", "database.runAsUser=0",
                    "--set", "podSecurityContext.runAsNonRoot=false"]
    try:
        run("kubectl", "create", "namespace", namespace)
        apply(f"""
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {{name: {klass}}}
provisioner: kubernetes.io/no-provisioner
volumeBindingMode: WaitForFirstConsumer
""")
        for what, path in paths.items():
            apply(json.dumps({
                "apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": f"{namespace}-{what}"},
                # No less than the largest claim made on them, the database's
                # (database.brought.size, 20Gi): a claim binds to no smaller a
                # volume. Nothing holds a hostPath volume to its capacity.
                "spec": {"capacity": {"storage": "20Gi"}, "accessModes": ["ReadWriteOnce"],
                         "persistentVolumeReclaimPolicy": "Retain", "storageClassName": klass,
                         "claimRef": {"namespace": namespace, "name": claims[what]},
                         "hostPath": {"path": path, "type": "DirectoryOrCreate"}}}))
        wait_for(f"the default service account in {namespace}",
                 lambda: there("get", "serviceaccount", "default").returncode == 0, seconds=120)
        values = ["--set", f"deployment.id={deployment_id}", "--set", f"deployment.enrolmentCode={enrolment_code}",
                  "--set", f"platform.address={PLATFORM_FROM_POD}",
                  # The wizard, through the cluster's ingress controller, as the enforced install's.
                  "--set", "ingress.enabled=true", "--set", f"ingress.host={HOSTPATH_HOST}",
                  "--set", f"ingress.className={INGRESS_CLASS}", "--set", "ingress.plainHttp=true",
                  "--set", "registry.enabled=false", "--set", f"key.storage.className={klass}",
                  "--set", f"database.brought.storageClassName={klass}",
                  # Backups on a directory on the node, the WAL archive beside them.
                  "--set", f"backup.recipient={UPGRADE_RECIPIENT}", "--set", f"backup.path={backups}",
                  "--set", "backup.keep=1", "--set", "backup.walArchive.enabled=true",
                  # An edge plugin on an image that names no user.
                  "--set", f"sidecars[0].instanceId={STORE_INSTANCE}", "--set", "sidecars[0].roles={custody}",
                  "--set", f"sidecars[0].plugin.image={rootless}", "--set", "sidecars[0].plugin.pullPolicy=IfNotPresent",
                  "--set", "sidecars[0].plugin.args={sh,-c,exec sleep infinity}"]
        installed = helm("install", release, *PUBLISHED, *values, *kept_as_root)
        s.check(installed.returncode == 0, "host paths: the published chart installed, its conductor and database as "
                "root, its key and data on hostPath"
                + ("" if installed.returncode == 0 else f": {installed.stderr.strip()[-300:]}"))
        if installed.returncode != 0:
            return
        until = time.time() + 600

        def left():
            return max(1, int(until - time.time()))
        wait_for("the host-paths dashboard, through the Ingress",
                 lambda: opened(f"{wizard}/healthz").status == 200, seconds=left())
        wait_for("enrolment on host paths",
                 lambda: "not registered" not in opened(f"{wizard}/first-run").read().decode(), seconds=left())
        first_run_code = platform(
            "issue_claim_code", "--deployment", deployment_id, "--purpose", "first-run"
        ).splitlines()[-1]
        cookies = {}
        status, _ = post("/first-run/claim", {"code": first_run_code}, cookies, at=wizard)
        s.check(status == 303, f"host paths: the first-run code is redeemed: {status}")
        answers = {**the_answers(), "dashboard_url": wizard}
        status, page = post("/first-run/check", answers, cookies, at=wizard)
        passes = "Everything answered so far passes" in page
        if not passes:
            import re

            s.note(f"findings: {re.findall(r'<li>([^<]*)</li>', page)} ({status})")
        s.check(passes, "host paths: the wizard's answers pass")
        status, page = post("/first-run/apply", answers, cookies, at=wizard)
        s.check("administers this deployment" in page,
                f"host paths: first run applied, and it names who administers it ({status})")
        wait_for("the database first run starts", lambda: inside(
            f"{full}-database-0", "pg_isready -h 127.0.0.1 -U postgres", "-c", "postgres"
        ).endswith("accepting connections"), seconds=left())
        inside(f"{full}-database-0", "psql -U postgres -c 'create table e2e_hostpath (v text)' "
               "-c \"insert into e2e_hostpath values ('written as root')\"", "-c", "postgres")
        # Rendered again once first run has given the database its member, as
        # a deployment's revisions after first run are: the revision a
        # rollback returns to.
        images_on_every_node(s, "host paths: before the published chart rendered again")
        again = helm("upgrade", release, *PUBLISHED, "--reset-then-reuse-values", "--timeout", "10m",
                     *helm_conflicts(release, namespace))
        s.check(again.returncode == 0, "host paths: the published chart rendered again with the database's member"
                + ("" if again.returncode == 0 else f": {again.stderr.strip()[-300:]}"))
        settled()
        before = wait_for("the conductor's key", lambda: (h := held())[0].startswith("0\n") and h, seconds=300)
        s.check(before[1] == "written as root", f"host paths: root wrote the key and the rows ({before})")
        ran = wait_for("the edge plugin", lambda: (p := plugin()).get("state") == "running" and p, seconds=300)
        s.check(ran.get("image", "").endswith(rootless),
                f"host paths: the published chart runs the edge plugin on {rootless}, an image naming no user ({ran})")
        archive_held("before the upgrade")
        ok, rooted = backup_ran("e2e-backup-before")
        sets = base_backups()
        s.check(ok and len(rooted) == 1 and set(rooted.values()) == {"0"} and bool(sets),
                f"host paths: a backup written to backup.path by root, a base backup into the archive beside it "
                f"({rooted}; {sets})")

        print("H1: upgraded to this chart: the conductor can't read the key root wrote, and says so", flush=True)

        def asked(sql):
            return there("exec", f"{full}-database-0", "-c", "postgres", "--", "psql", "-U", "postgres", "-d",
                         "meridian", "-Atc", sql).stdout.strip()
        schemas = schemas_now(asked)
        across = across_the_grammar(s, "host paths: ", namespace, release)
        floor_found(schemas, namespace, full, asked)
        images_on_every_node(s, "host paths: before the upgrade")
        # The values it was installed with, all but kept_as_root: reused, those
        # would come along, and runAsNonRoot true in their place would hold
        # backup.path's root pods to it.
        up = helm("upgrade", release, CHART, "--reset-values", "--timeout", "10m",
                  *helm_conflicts(release, namespace), *values, *ours)
        s.check(up.returncode == 0, "host paths: this chart applied without the settings that keep root"
                + ("" if up.returncode == 0 else f": {up.stderr.strip()[-300:]}"))

        def stopped():
            said = there("logs", "-l", f"app.kubernetes.io/instance={release},meridian.dev/component=conductor",
                         "--tail=-1", "--all-containers", "--prefix").stdout
            return next((line for line in said.splitlines() if "the key at" in line and "could not be read" in line), "")
        named = wait_for("the conductor's stop, naming the key", stopped, seconds=300)
        s.check("Permission denied" in named or "permission denied" in named,
                f"host paths: the conductor, as 10001, stops naming the key root wrote ({named[-200:]})")
        ready = there("rollout", "status", f"deployment/{full}-conductor", "--timeout=5s")
        s.check(ready.returncode != 0, "host paths: and the upgrade's rollout does not complete")
        refused = wait_for("the edge plugin refused", lambda: (p := plugin()).get("state") == "CreateContainerConfigError"
                           and p, seconds=300)
        s.check("runAsNonRoot" in refused.get("message", "") and refused.get("image", "").endswith(rootless),
                f"host paths: the edge plugin on {rootless}, held to runAsNonRoot, waits in CreateContainerConfigError "
                f"naming its image ({refused})")
        # backup.path keeps its root pods, beside a database now running as 70.
        there("rollout", "status", f"statefulset/{full}-database", "--timeout=420s")
        database = inside(f"{full}-database-0", "id -u", "-c", "postgres")
        s.check(database == "70", f"host paths: the database runs as 70 under this chart ({database})")
        archive_held("after the upgrade")
        ok, after = backup_ran("e2e-backup-after")
        now = base_backups()
        s.check(ok and len(after) == 1 and set(after.values()) == {"0"} and not set(after) & set(rooted),
                f"host paths: after the upgrade a backup written to backup.path by root, its rotation removing the "
                f"one before ({rooted} then {after})")
        s.check(rollout.expired_in_place(sets, now),
                f"host paths: the archive holds the base backup taken now in place of the one taken before, expired "
                f"at backup.keep 1 ({sets} then {now})")
        checked = archived("check")
        s.check(checked.returncode == 0, "host paths: a segment archived by the database as 70 and found there "
                "(pgBackRest's check)" + ("" if checked.returncode == 0 else f": {(checked.stdout + checked.stderr)[-300:]}"))
        # Only where this upgrade applied config's 0044: from a release that
        # has it, the record names the identity its conductor answered.
        unraised = {}
        if schemas.get("config", rollout.IDENTITY_NAMED) < rollout.IDENTITY_NAMED <= schemas_now(asked).get("config", 0):
            unraised = waiting_for_the_raise(s, "host paths", release, namespace)

        print("H2: rolled back by `meridian rollback-deployment`", flush=True)
        moved = moved_by_the_upgrade(s, schemas, asked, "host paths: ")
        if moved is None:
            return
        floor_held(s, "host paths: after the upgrade", True, namespace, full, release, asked)
        kubeconfig = os.environ.get("KUBECONFIG") or os.path.expanduser("~/.kube/config")
        images_on_every_node(s, "host paths: before the rollback")
        back = subprocess.run(["docker", "run", "--rm", "--network", "host", "-v", f"{kubeconfig}:/kube/config:ro",
                               "-e", "KUBECONFIG=/kube/config", CLI_IMAGE, "rollback-deployment",
                               "--release", release, "-n", namespace, "--timeout", "3m" if moved or across else "10m",
                               "--yes"],
                              capture_output=True, text=True, errors="replace")
        for line in (back.stdout + back.stderr).splitlines():
            print(f"    | {line[:300]}", flush=True)
        # Across the bus's grammar change (Q80) it may wait for any Deployment:
        # a pod of each may be one the upgraded broker refused, and each is
        # then held to why it is not ready. Nothing is restarted.
        every = there("get", "deployments", "-l", f"app.kubernetes.io/instance={release}", "-o",
                      "jsonpath={.items[*].metadata.name}").stdout.split() if across else []
        if moved:
            # The published release refuses the schema the upgrade left (the
            # dashboard's, and the conductor's, with the dashboard waiting on it,
            # once config is ruled), so the CLI waits its whole limit for those
            # and nothing else, and says the rollback is not done: 3m, the rest
            # ready in under one.
            waited = [f"{full}-{workload}" for workload in rollout.held_back(moved)]
            s.check(back.returncode == 1 and rollout.waited_only_for(back.stdout + back.stderr, every or waited),
                    f"host paths: meridian rollback-deployment waited its limit for the workload the published "
                    f"release refuses to start ({', '.join(waited)}) and no other"
                    f"{' but a Deployment whose pod the upgraded broker refused' if across else ''}, and did not "
                    f"call the rollback done: exit {back.returncode}")
            # Those shown to wait for the raise before the rollback: a copy the
            # rollback keeps of one still does, the conductor refused too.
            rolled_back_as_ruled(s, "host paths: rolled back", moved, release, namespace, seconds=0,
                                 unraised=[workload for workload, why in unraised.items() if not why], across=across)
        elif across:
            s.check(back.returncode == 0 or (back.returncode == 1
                                             and rollout.waited_only_for(back.stdout + back.stderr, every)),
                    f"host paths: meridian rollback-deployment returned it, or waited its limit for Deployments "
                    f"alone and did not call the rollback done: exit {back.returncode}")
            rolled_back_as_ruled(s, "host paths: rolled back", moved, release, namespace, seconds=0, across=True)
        else:
            s.check(back.returncode == 0,
                    f"host paths: meridian rollback-deployment returned it: exit {back.returncode}")
        down = conductor_down(moved, across, namespace, release)
        settled(conductor=not down)
        floor_held(s, "host paths: rolled back", False, namespace, full, release, asked, rolled_back=True)
        if down:
            # No conductor serves (as ruled, across a config migration): the
            # rollback changed nothing on disk, read on the node and through
            # the database's pod, with no wait.
            after = held_on_the_node()
            s.check(after == before, f"host paths: rolled back, no conductor serving, the node's host path holds the "
                    f"same key, root's, and the database the same rows ({after})")
        else:
            after = wait_for("the conductor as root", lambda: (h := held())[0].startswith("0\n") and h, seconds=300)
            s.check(after == before, f"host paths: rolled back, root reads the same key and rows ({after})")

        print("H3: upgraded with the conductor and the database kept as root, and no pod held to runAsNonRoot",
              flush=True)
        images_on_every_node(s, "host paths: before the second upgrade")
        wrote = tuple(int(part) for part in asked(rollout.STREET_HEAD_SQL).split("|") if part.isdigit())
        kept = helm("upgrade", release, CHART, "--reset-then-reuse-values", "--timeout", "10m",
                    *helm_conflicts(release, namespace), *ours, *kept_as_root)
        s.check(kept.returncode == 0, "host paths: this chart applied with conductor.runAsUser and database.runAsUser 0 "
                "and podSecurityContext.runAsNonRoot false"
                + ("" if kept.returncode == 0 else f": {kept.stderr.strip()[-300:]}"))
        settled()
        last = wait_for("the conductor on this chart's image",
                        lambda: IMAGE in there("get", "deployment", f"{full}-conductor", "-o",
                                               "jsonpath={.spec.template.spec.containers[*].image}").stdout
                        and (h := held())[0].startswith("0\n") and h, seconds=300)
        s.check(last == before, f"host paths: kept as root, this chart's conductor reads the same key and its "
                f"database the same rows ({last})")
        floor_held(s, "host paths: upgraded again, the floor adopted", False, namespace, full, release, asked)
        migrated_nothing(s, "host paths: upgraded again", moved, asked)
        took = unraised and street_taken_over(s, "host paths: upgraded again", release, namespace, asked, wrote)
        started = wait_for("the edge plugin started", lambda: (p := plugin()).get("state") == "running" and p,
                           seconds=300)
        s.check(started.get("image", "").endswith(rootless),
                f"host paths: with podSecurityContext.runAsNonRoot false the edge plugin on {rootless} runs ({started})")
        if took:
            epoch, last = took
            now = asked(rollout.street_below_sql(epoch))
            s.check(now == str(last), f"host paths: upgraded again: nothing committed to the street store by the published "
                    f"pod after it was taken over at epoch {epoch} (its last at sequence {last}; now {now or 'not read'})")
            # And from its last commit read before the upgrade: what it
            # committed between the take and the look is in `last`.
            stale, own = rollout.stale_commits(asked(rollout.street_since_sql(epoch, wrote[2])))
            s.check(not stale, f"host paths: upgraded again: none of the published pod's commits past sequence {wrote[2]}, "
                    f"its last before the upgrade, is stamped after the take at epoch {epoch} began ({stale or 'none'})")
            if own:
                s.note(f"host paths: upgraded again: not judged, whether each was committed before the take ended, stamped "
                       f"before it began: the published pod's commits at {own}")
    except SystemExit as stopped:
        s.check(False, f"host paths: {str(stopped)[-300:]}")
        # What the namespace held when it stopped, before it is deleted: the
        # run's own log is read after, and finds nothing there.
        for asked in (("get", "pods,pvc,jobs", "-o", "wide"), ("get", "events", "--sort-by=.lastTimestamp")):
            print("\n".join(f"    | {line[:300]}" for line in there(*asked).stdout.splitlines()[-40:]), flush=True)
    finally:
        helm("uninstall", release, "--wait", "--timeout", "5m")
        run("kubectl", "delete", "namespace", namespace, "--ignore-not-found", "--wait", "--timeout=300s")
        for what in paths:
            subprocess.run(["kubectl", "delete", "pv", f"{namespace}-{what}", "--ignore-not-found", "--wait"],
                           capture_output=True)
        subprocess.run(["kubectl", "delete", "storageclass", klass, "--ignore-not-found"], capture_output=True)
        # backup.path's volumes are kept on uninstall, as the chart keeps them.
        subprocess.run(["kubectl", "delete", "pv", "-l", f"app.kubernetes.io/instance={release}", "--ignore-not-found",
                        "--wait"], capture_output=True)
        subprocess.run(["docker", "exec", node, "rm", "-rf", f"/var/lib/meridian-e2e-hostpath/{namespace}"],
                       capture_output=True)


def rolled_back(s):
    """An upgrade stopped at its preflight, rolled back, and made again, over
    a launched plugin whose credential was made again since the revision the
    rollback returns to.

    The dev deployment's failure of 2026-11-20: `meridian rollback-deployment`
    runs `helm rollback`, which applies the stored manifest, and that
    manifest carried each launched plugin's credential as it was when the
    revision was rendered. One made again since is the broker's field with
    another value, so Helm 4's server-side apply refused the Secret, the
    rollback's revision was failed too, and `meridian upgrade-deployment`
    refuses a release at a failed revision. Here: the plugin stopped and
    launched again, so its credential is new; an upgrade whose preflight
    cannot run; `helm rollback` as the CLI runs it, which must succeed and
    leave the credential alone; and the upgrade again, the same.
    """
    print("U: a preflight stops an upgrade; rolled back and upgraded again, launched credentials kept",
          flush=True)

    def release():
        return json.loads(run(HELM, "history", RELEASE, "--namespace", NAMESPACE, "--max", "4", "-o", "json"))[-1]

    def images():
        return kubectl("get", "deployments", "-l", f"app.kubernetes.io/instance={RELEASE}", "-o",
                       "jsonpath={range .items[*]}{.metadata.name}={.spec.template.spec.containers[*].image} {end}")

    deployed = release()
    s.check(deployed["status"] == "deployed", f"the upgrade left revision {deployed['revision']} deployed")
    # Stopped and launched again: the broker takes the credential out, then
    # makes another.
    before = credential()
    stand_in(False)
    wait_for("the stopped plugin's credential taken out", lambda: not credential(), seconds=120)
    stand_in(True)
    now = wait_for("a credential for the plugin launched again", credential, seconds=120)
    s.check(bool(before) and now != before, "stopped and launched again, the plugin's credential was made again")

    # The preflight is the first thing an upgrade runs, from the new image:
    # one that is nowhere cannot run, and the hook fails with nothing changed.
    repository, _, tag = IMAGE.rpartition(":")
    conflicts = ["--force-conflicts"] if run(HELM, "version", "--short").startswith("v4") else []
    running = images()
    stopped = subprocess.run(
        [HELM, "upgrade", RELEASE, CHART, "--namespace", NAMESPACE, "--reset-then-reuse-values",
         "--timeout", "45s", *conflicts, "--set", "image.tag=e2e-no-such-image"],
        capture_output=True, text=True, errors="replace",
    )
    failed = release()
    s.check(
        stopped.returncode != 0 and "pre-upgrade" in stopped.stderr and failed["status"] == "failed"
        and failed["revision"] == deployed["revision"] + 1,
        f"an upgrade whose preflight cannot run is stopped at it, revision {failed['revision']} "
        f"{failed['status']}: {stopped.stderr.strip()[-200:]}",
    )
    s.check(images() == running and credential() == now, "and it changed nothing: every image and the credential as they were")

    # As `meridian rollback-deployment` runs it (meridian-cli, rollback.rs):
    # to the last revision deployed, no flag that lets Helm take a field.
    back = subprocess.run(
        [HELM, "rollback", RELEASE, str(deployed["revision"]), "--namespace", NAMESPACE, "--timeout", "10m"],
        capture_output=True, text=True, errors="replace",
    )
    for line in (back.stdout + back.stderr).splitlines():
        # Field names, as Helm says a conflict; never a value.
        print(f"    | {line[:300]}", flush=True)
    after = release()
    s.check(
        back.returncode == 0 and after["status"] == "deployed" and after["revision"] == failed["revision"] + 1,
        f"helm rollback to revision {deployed['revision']} succeeded: exit {back.returncode}, "
        f"revision {after['revision']} {after['status']}",
    )
    s.check(credential() == now, "and the launched plugin's credential is the one the broker made, not the revision's")

    again = subprocess.run(
        [HELM, "upgrade", RELEASE, CHART, "--namespace", NAMESPACE, "--reset-then-reuse-values",
         "--timeout", "10m", *conflicts, "--set", f"image.repository={repository}", "--set", f"image.tag={tag}"],
        capture_output=True, text=True, errors="replace",
    )
    for line in (again.stdout + again.stderr).splitlines():
        print(f"    | {line[:300]}", flush=True)
    last = release()
    s.check(
        again.returncode == 0 and last["status"] == "deployed",
        f"and the upgrade made again succeeded: exit {again.returncode}, revision {last['revision']} {last['status']}",
    )
    rolled_out(s, "upgraded again")
    s.check(credential() == now, "the credential still the broker's own")
    stand_in(False)
    stand_in(False, HELM_ALONE)


class AtOnce:
    """The most pods of a component whose containers may run at any one
    moment while watched, a pod being stopped counted until its phase is
    over (Succeeded or Failed) or it is gone: how a rollout replaced them.
    Recreate makes no new pod before then. Read from the watch's events,
    not by polling, so a moment with two is never missed between looks."""

    def __init__(self, component):
        self.most, self.held, self.seen = 0, set(), 0
        self.watch = subprocess.Popen(
            ["kubectl", "--namespace", NAMESPACE, "get", "pods", "--watch", "--output-watch-events", "-o", "json",
             "-l", f"app.kubernetes.io/instance={RELEASE},meridian.dev/component={component}"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
        self.reading = threading.Thread(target=self.read, daemon=True)
        self.reading.start()

    def read(self):
        decoder, text = json.JSONDecoder(), ""
        for line in self.watch.stdout:
            text += line
            while text.strip():
                try:
                    event, end = decoder.raw_decode(text.lstrip())
                except ValueError:
                    break
                text = text.lstrip()[end:]
                pod = event.get("object", {})
                over = event.get("type") == "DELETED" or pod.get("status", {}).get("phase") in ("Succeeded", "Failed")
                (self.held.discard if over else self.held.add)(pod.get("metadata", {}).get("name"))
                self.seen += 1
                self.most = max(self.most, len(self.held))

    def __enter__(self):
        return self

    def __exit__(self, *_):
        time.sleep(2)
        self.watch.terminate()
        self.reading.join(timeout=10)


def upgraded(s):
    """This checkout's chart and image over the published one, set up and serving.

    The upgrade an administrator makes: the new chart's defaults with the
    deployment's own values, `--reset-then-reuse-values`, which `--reuse-values`
    is not (it kept the old chart's image tag), and `--wait`, which failed on
    the chart's own RoleBinding. Then what the task's done-when asks of the
    namespace it leaves: every pod on the new image, none restarted, no more
    than three old ReplicaSets a Deployment and no finished Job from an
    earlier revision (task kernel/upgrading-a-deployment-in-place).
    """
    print("U: upgraded in place, to the chart and the image this checkout builds", flush=True)
    repository, _, tag = IMAGE.rpartition(":")
    # Under Helm 4, whose server-side apply refuses a field another manager
    # owns -- the database's member count, which first run's scale set --
    # the chart takes back its own, as `meridian upgrade-deployment` does.
    conflicts = ["--force-conflicts"] if run(HELM, "version", "--short").startswith("v4") else []
    images_on_every_node(s, "before the upgrade")
    started = time.time()
    # The conductor holds the generated key's volume, which takes the pod's
    # group only at a mount no other pod on its node holds: its new
    # pod is made once the old one is gone (Recreate), never beside it.
    with AtOnce("conductor") as conductors:
        done = subprocess.run(
            [HELM, "upgrade", RELEASE, CHART, "--namespace", NAMESPACE,
             "--reset-then-reuse-values", "--wait", "--timeout", "10m", *conflicts,
             "--set", f"image.repository={repository}", "--set", f"image.tag={tag}"],
            capture_output=True, text=True,
        errors="replace", )
    for line in (done.stdout + done.stderr).splitlines():
        print(f"    | {line}", flush=True)
    s.check(
        done.returncode == 0,
        f"helm upgrade --reset-then-reuse-values --wait succeeded: exit {done.returncode}, "
        f"{int(time.time() - started)}s",
    )
    revision = int(json.loads(run(HELM, "status", RELEASE, "--namespace", NAMESPACE, "-o", "json"))["version"])
    rolled_out(s, "upgraded in place")
    s.check(conductors.seen >= 3 and conductors.most == 1,
            f"the conductor's old pod had stopped before its new one was made, the key volume's one mount "
            f"(at most {conductors.most} at once, {conductors.seen} pod events watched)")

    def pods():
        return json.loads(kubectl("get", "pods", "-o", "json"))["items"]

    def ours(container):
        return "meridian-runtime" in container["image"]

    def containers(pod):
        return pod["spec"].get("initContainers", []) + pod["spec"]["containers"]

    def jobs():
        return json.loads(kubectl("get", "jobs", "-o", "json"))["items"]

    # The one thing the chart installed first leaves that no upgrade can
    # take away: its pre-install key Job, which that chart never deleted and
    # this one deletes on success. A pre-install hook does not run on an
    # upgrade, so it stays, finished, with its pod on the old image. That Job
    # and nothing else: any other Job or pod left on the old image fails.
    old_key_job = f"{RELEASE}-meridian-runtime-key"

    def left_by_the_old_chart(job):
        annotations = job["metadata"].get("annotations", {})
        return (
            job["metadata"]["name"] == old_key_job
            and "pre-install" in annotations.get("helm.sh/hook", "")
            and "hook-succeeded" not in annotations.get("helm.sh/hook-delete-policy", "")
            and bool(job["status"].get("succeeded"))
        )

    # A pod the upgrade replaced may still be stopping after --wait returns.
    def stale():
        kept = {job["metadata"]["uid"] for job in jobs() if left_by_the_old_chart(job)}
        left, exempt = [], []
        for pod in pods():
            if not any(ours(c) and c["image"] != IMAGE for c in containers(pod)):
                continue
            owners = {
                owner["uid"]
                for owner in pod["metadata"].get("ownerReferences", [])
                if owner.get("kind") == "Job"
            }
            (exempt if owners & kept else left).append(pod["metadata"]["name"])
        return sorted(left), sorted(exempt)
    for _ in range(180):
        if not stale()[0]:
            break
        time.sleep(1)
    left, exempt = stale()
    if exempt:
        s.note(f"on the old image, the pod of {old_key_job}, which the chart installed first kept: {exempt}")
    s.check(not left, f"every pod runs {IMAGE}" + (f"; not: {left}" if left else ""))

    again = rollout.restarted([pod for pod in pods() if any(ours(container) for container in containers(pod))])
    restarted = [f"{pod}/{container} ({restarts})" for pod, container, restarts in again]
    # What each said before it restarted, now: the rollback replaces the pod.
    for line in rollout.last_words(NAMESPACE, again):
        print(f"    | {line[:500]}", flush=True)
    s.check(
        not restarted,
        "no container restarted: each waited for its migration and the broker instead"
        + (f"; restarted: {restarted}" if restarted else ""),
    )

    migrated = f"{RELEASE}-meridian-runtime-migrate-{revision}"
    wait_for(
        f"{migrated} to finish",
        lambda: kubectl("get", "job", migrated, "-o", "jsonpath={.status.succeeded}") == "1",
        seconds=300,
    )
    s.check(True, f"{migrated} migrated the schema")

    deployments = json.loads(kubectl("get", "deployments", "-o", "json"))["items"]
    limits = {d["metadata"]["name"]: d["spec"].get("revisionHistoryLimit") for d in deployments}
    s.check(
        all(limit == 3 for limit in limits.values()),
        f"every Deployment keeps three old ReplicaSets: {limits}",
    )

    # Old ReplicaSets are trimmed by the Deployment controller after the
    # rollout, so asked until they are, for a while.
    def old_replica_sets():
        counted = {name: 0 for name in limits}
        for replica_set in json.loads(kubectl("get", "replicasets", "-o", "json"))["items"]:
            owner = (replica_set["metadata"].get("ownerReferences") or [{}])[0].get("name")
            if owner in counted and not replica_set["spec"].get("replicas"):
                counted[owner] += 1
        return counted
    for _ in range(60):
        if all(count <= 3 for count in old_replica_sets().values()):
            break
        time.sleep(1)
    counted = old_replica_sets()
    s.check(
        all(count <= 3 for count in counted.values()),
        f"at most three old ReplicaSets a Deployment: {counted}",
    )

    # Named by revision and removed by Helm with the next one. A hook Job
    # carries no revision: it goes when it succeeds. The old chart's key Job,
    # above, is the one it kept, and the only one excused.
    def earlier_jobs():
        earlier, kept = [], []
        for job in jobs():
            name = job["metadata"]["name"]
            annotations = job["metadata"].get("annotations", {})
            finished = job["status"].get("succeeded") or job["status"].get("failed")
            suffix = name.rsplit("-", 1)[-1]
            if left_by_the_old_chart(job):
                kept.append(name)
            elif "helm.sh/hook" in annotations:
                if finished:
                    earlier.append(name)
            elif not (suffix.isdigit() and int(suffix) == revision):
                earlier.append(name)
        return earlier, kept
    swept = harness_jobs_swept()
    if swept:
        s.note(f"the harness's own Jobs, deleted before the release's are counted: {swept}")
    for _ in range(120):
        if not earlier_jobs()[0]:
            break
        time.sleep(1)
    earlier, kept = earlier_jobs()
    if kept:
        s.note(f"left by the chart installed first, which kept its hook Job once done: {kept}")
    s.check(
        not earlier,
        f"no finished Job from before revision {revision}" + (f"; left: {earlier}" if earlier else ""),
    )


sys.exit(main())
