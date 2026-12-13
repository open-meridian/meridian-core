"""`make e2e-plugin-area`: core's plugin area is at parity on the MCP, end to
end on the plugin harness (contract v17; plans/cores-plugin-area-is-at-parity-
on-the-mcp, "What the tests prove", the e2e; W6.20).

Core's stand-in as one plugin at the edge holding custody and operations
(e2e/plugin-page/archiving.py's area_registration): two kinds of raw record,
the window settings serving custody, a secret serving custody, a table
setting serving custody whose columns are a plan code, an external account
and an instrument, and a number serving both roles. Two people beside the
harness's admin, who holds the deployment admin's capabilities and All
plugins (admin): Cat, admin on custody alone, and Ben, write on custody and
read on operations. Each acts through an agent's client on a delegation
narrowed as the plan's tests ask, through `/mcp` alone:

1. A custody admin's agent (Cat's, covering admin on custody) is listed the
   plugin area's reads and the settings tool and none of the deployment
   admin's; reads the Summary, the moves and the settings, each setting
   saying whether she may set it and, for the one serving both roles, why
   not; sets a window against the version read, with a note, and replaces
   the table's rows; a change against the version it read before is refused
   naming against_updated_at_ns, and so is one naming none (contract v18),
   and from contract v24 (O3) its stamp, above 2^53, is a decimal string, a
   JSON integer above 2^53 refused naming the field;
   a cell naming no instrument is refused at
   table.plan_code_links[0].instrument, the setting serving operations too
   at value.poll_minutes; and the admin portal's Settings form says she last
   changed them.
2. The same agent is refused the secret's value by name, either way, and a
   change without a note; and clears the secret, as the form's Clear.
3. Ben's agent, write and read, is listed none of the area's tools but the
   plugins, and a call to the settings by name is refused.
4. A deployment admin's agent (the admin's, covering the deployment admin's
   capabilities alone) is listed the seven and reads the Overview's parts,
   nothing of Settings; allows the archive with a bound, told the instance
   restarts, and Cat's agent reads it on the Summary; withdraws it; sets a
   hold, which the settings tool then refuses a window below, as the page
   does; and reads the holds.
5. The same reads the catalogue, and a stop and a launch go to the conductor
   and come back refused as the terminal's would: the harness has no
   launcher, so no instance here was launched from the catalogue (core's
   unit tests launch and stop through a stand-in launcher, each record
   naming the delegation and client).
6. The registries, against a stand-in platform (contract v25; spec/plugins-
   are-shared-through-registries, "What the tests prove"): its catalogue
   and resolutions from e2e/plugin-area/registry, which its make.py signed
   with a key thrown away, the public half the conductor's platform key,
   and its OCI registry over TLS. The person pulls the catalogue on the
   Registries tab; the admin's agent lists both listings and reads the
   pulled version's reason by its kind, and is listed no install; each
   install sheet is the form at once with its one line linking the Terms
   (ruling 274), and one posted from no dialog is refused; the person installs
   1.4.0 by digest, verified, its note kept with it: an install is a job
   (v32 item 20), answered once started and followed by the listing read's
   install_jobs to its end, never past the product's time limit
   (INSTALL_MOST_SECONDS). The pulled version is refused before anything
   starts; a version whose layer the registry serves altered (the digest)
   and a version built after its signer's key was revoked end failed, each
   naming the check, and the listing's page says so; the catalogue reads
   1.4.0 from the community registry by its digest, and the Installed list
   shows it.
7. Its documentation, from the image's verified metadata: the admin's agent
   reads 1.4.0's sections, the troubleshooting's jailbreak withheld as
   prompt talk, and its Reference; the version's page draws it, no notice
   beside it (ruling 274); 1.5.0, installed, shows its changed overview while
   1.4.0 keeps its own. 1.5.0's install, its image served late, is started
   again while under way, by the person and by an agent once agents may make
   an install: each is answered the job as it stands (the agent's
   already_recorded), and the platform is asked one resolution; an agent's
   start of 1.4.0, installed, is answered installed, already_recorded.
   1.4.0's attestations are bare DSSE envelopes the
   referrers API lists; 1.5.0's are Sigstore bundles listed only under the
   referrers tag schema, the API answering 404, as the platform's builder
   attaches them on ghcr.io (v26's core). The harness's instance was not launched from the
   catalogue, so a custody admin's documentation read by instance says so.
8. A launch of 1.4.0, verified again from the deployment's own registry,
   reaches the launcher the harness does not have, at the clear a launch
   asks before it makes anything; with its provenance
   taken out of that registry (registry/tamper.py) the next is refused by
   the verification at launch, naming the provenance.
8b. A starter pack (W8.18, W8.19; v28): Browse's "Starter packs" view
   and the agent's reads list it, its install a person's while agents are
   at may not; the deployment admin installs it through its sheet's review
   with every member ticked -- a name not a member refused first -- and the
   job, followed by the pack's read to its end, installs stand-in-rates, its install record naming the pack, fails
   the revoked signer's member past it, and leaves the stand-in installed
   already alone; the pack page is the checklist, with Retry for the failed;
   Update all tries the stand-in's newest, its tampered layer failing on the
   record; Remove pack removes the record and nothing else.
9. No tool list read in the run holds an access change, and no answer
   carries the secret's value; `store moves` prints each change its own
   record, naming the person, the delegation, the client and the note.

Throughout (contract v17's fixes): each agent connects through the consent
page, which must list exactly the tools tools/list then lists for what was
allowed -- a custody admin's, a writer and reader's, a deployment admin's
(`mcp connect --check-consent`); and each change's note reads back through
the read tools beside who made it and through which client: a setting's last
change, the secret's clear, the archive allowed and withdrawn, and the hold.
A launch's note is held by core's unit tests, the harness having no
launcher.

Run from the repository's root by the Makefile, which builds the images and
copies the harness out first; standard library only.
"""
import html
import json
import os
import re
import subprocess
import sys
import time

PROJECT = "meridian-core-plugin-area"
PEOPLE = "cat=Cat Ruiz,ben=Ben Ito"
LOG = ".e2e-plugin-area.log"
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", ".harness/compose.yaml",
           "-f", ".harness/plugins.yaml", "-f", "e2e/plugin-area/stand-in.yaml",
           "-f", "e2e/postgres-for-tests.yaml"]
ENV = dict(os.environ, MERIDIAN_HARNESS_PEOPLE=PEOPLE,
           MERIDIAN_HARNESS_STAND_IN=os.path.abspath("e2e/plugin-page"),
           MERIDIAN_HARNESS_REGISTRY=os.path.abspath("e2e/plugin-area/registry"))
with open("e2e/plugin-area/registry/cases.json", encoding="utf-8") as held:
    CASES = json.load(held)
STAND_IN = "open-meridian/stand-in"
# The page a form is read from for its token: a path, no query, which
# core-form would read as a field.
PLUGINS = "/admin/plugins/versions"
INSTALL = "/admin/plugins/registry/install"
# v28 (W8.18, W8.19): the stand-in's starter pack and its clean member.
PACK = "open-meridian/stand-in-desk"
RATES = "open-meridian/stand-in-rates"
PACK_PAGE = f"/admin/plugins/packs/{PACK}"
PACK_READS = ["dashboard__list_registry_packs", "dashboard__read_registry_pack",
              "dashboard__read_pack"]
REGISTRY_READS = ["dashboard__search_registry_plugins", "dashboard__read_registry_plugin",
                  "dashboard__read_registries"]
INSTANCE = "area"
# Typed at the Settings form by the admin, as only a person does: never in
# an answer through /mcp.
SECRET = "sk-test-plugin-area-not-a-real-key"
GIB_50 = 53_687_091_200
AREA_READS = ["dashboard__list_plugins", "dashboard__read_plugin_summary",
              "dashboard__read_moves", "dashboard__read_plugin_settings",
              "dashboard__read_plugin_access"]
DEPLOYMENT_ADMINS = ["dashboard__allow_archive", "dashboard__withdraw_archive",
                     "dashboard__read_holds", "dashboard__set_hold",
                     "dashboard__read_plugin_catalogue", "dashboard__launch_plugin",
                     "dashboard__stop_plugin"]
ACCESS_CHANGES = ("grant", "permission", "access_group", "user_group", "define")
# The product's own time limit on an install (v32 item 20), read where the
# config service holds it: a job followed past it fails the run.
with open("crates/config/src/registries.rs", encoding="utf-8") as held:
    INSTALL_MOST_SECONDS = int(re.search(r"pub const INSTALL_MOST_SECONDS: u64 = (\d+);",
                                         held.read()).group(1))


class Failed(Exception):
    pass


def log(text):
    with open(LOG, "a", encoding="utf-8") as kept:
        kept.write(text + "\n")


def compose(*args, check=True):
    done = subprocess.run(COMPOSE + list(args), env=ENV, capture_output=True, text=True,
                          errors="replace", timeout=600)
    log(f"$ compose {' '.join(args)[:300]}\n{done.stdout}{done.stderr}")
    if check and done.returncode != 0:
        raise Failed(f"compose {' '.join(args)[:200]}: {(done.stdout + done.stderr).strip()[-600:]}")
    return done


def runner(*args, person=None, check=True):
    extra = ["--as", person] if person else []
    done = compose("run", "--rm", "-T", "runner", *args, *extra, check=check)
    return done if not check else done.stdout


def must(condition, why):
    if not condition:
        raise Failed(why)


# Every answer and every tool list read, for step 9.
ANSWERS = []
LISTS = []


def connect(person, client, *covers):
    """Connected through the consent page, which must list exactly the tools
    tools/list then lists (--check-consent)."""
    said = runner("mcp", "connect", *[a for c in covers for a in ("--covers", c)],
                  "--client", client, "--check-consent", person=person)
    must("the consent page listed the" in said, f"{client}: the consent page was not checked: {said}")
    delegation = said.split("through delegation ", 1)[1].split(",", 1)[0].strip()
    must(delegation, f"{client} connected through no delegation: {said}")
    return delegation


def tools(person, client):
    names = runner("mcp", "list", "--client", client, person=person).split()
    LISTS.append(names)
    return names


def call(person, client, tool, arguments, outcome):
    """One tool call through `client`'s delegation, its typed answer, which
    must be `outcome`."""
    done = runner("mcp", "call", tool, json.dumps(arguments), "--client", client,
                  person=person, check=False)
    try:
        answer = json.loads(done.stdout)
    except ValueError:
        raise Failed(f"{tool} through {client}: no answer: {(done.stdout + done.stderr)[-400:]}")
    ANSWERS.append(done.stdout)
    must(answer.get("outcome") == outcome,
         f"{tool} through {client} answered {answer.get('outcome')}, not {outcome}: {done.stdout[-700:]}")
    return answer


def refused_at(answer, path):
    return any(field.get("path") == path for field in answer.get("fields", []))


def version_read(person, client):
    """updated_at_ns as the settings tool reads it now: what every change
    names as against_updated_at_ns (contract v18, W6.11)."""
    return call(person, client, "dashboard__read_plugin_settings",
                {"plugin_instance_id": INSTANCE}, "unchanged")["data"]["updated_at_ns"]


def through_the_sheet(listing_name, version):
    """Ruling 274: the install sheet is the form at once, with its one line
    linking the Terms; its act requires having come from the dialog
    (`notice=read`)."""
    sheet = f"/admin/plugins/registry/{listing_name}/install?version={version}&registry=community"
    page = runner("core-page", sheet, "--expect", "Community plugins aren't reviewed.",
                  "--expect", 'name="notice" value="read"',
                  "--expect", f"Install {listing_name} {version}")
    must("not an endorsement" not in page and "nsupervised" not in page,
         f"no notice on the sheet: {page[-600:]}")


def being_installed(said, listing_name, version, why):
    """An install is a job (v32 item 20; PO wording, Q72): answered once
    started, before anything is copied."""
    must(f"{listing_name} {version} is being installed: copied, then verified." in said,
         f"{why}, answered as a job once started: {said}")


def install_jobs(client, listing_name, version):
    """The listing's installs of `version` as the listing read shows them:
    one under way, or the last failed until it installs."""
    read = call(*client, "dashboard__read_registry_plugin", {"listing": listing_name},
                "unchanged")["data"]
    return [job for job in read["listing"].get("install_jobs", []) if job["version"] == version]


def followed(client, listing_name, version, why):
    """The job followed by its listing until it is no longer under way, by
    the product's own time limit: None once installed (the listing then
    shows it no job), else the failed job."""
    deadline = time.monotonic() + INSTALL_MOST_SECONDS
    while True:
        jobs = install_jobs(client, listing_name, version)
        if not any(job["state"] == "installing" for job in jobs):
            failed = [job for job in jobs if job["state"] == "failed"]
            return failed[0] if failed else None
        must(time.monotonic() < deadline,
             f"{why}: still being installed past the time limit of {INSTALL_MOST_SECONDS} s: {jobs}")
        time.sleep(1)


def platform_heard():
    """What the stand-in platform heard: the registry's resolutions among it."""
    script = ("import urllib.request;"
              "print(urllib.request.urlopen('http://127.0.0.1:8000/e2e/heard').read().decode())")
    done = compose("exec", "-T", "platform", "python", "-c", script)
    return json.loads(done.stdout)["heard"]


def setting(data, name):
    found = [d for d in data["declared_settings"] if d["name"] == name]
    must(found, f"no setting {name} in {json.dumps(data)[:400]}")
    return found[0]


def run():
    started = time.time()
    compose("--profile", "runner", "down", "-v", "--remove-orphans", check=False)
    compose("up", "-d")
    runner("ready")
    # The accounts its connection reaches, said again now the dashboard
    # listens (a report made before it subscribed is not heard), until the
    # table's account column offers them.
    runner("form", "--level", "admin", "--page", "/", "--post", "/report")
    runner("view", "--tab", "setting-plan_code_links", "--until", "ext-e2e", "--seconds", "60")
    # The secret, at the form, as a person types it; and the grants.
    runner("settings", f"api_key={SECRET}")
    for person, role, level in [("cat", "custody", "admin"), ("ben", "custody", "write"),
                                ("ben", "operations", "read")]:
        runner("grant", "--to", person, "--role", role, "--level", level)

    cat = connect("cat", "Cat's agent", f"{INSTANCE}:custody:admin")
    ben = connect("ben", "Ben's agent", f"{INSTANCE}:custody:write", f"{INSTANCE}:operations:read")
    admin = connect(None, "Admin's agent", "deployment_admin")
    as_cat = ("cat", "Cat's agent")
    as_admin = (None, "Admin's agent")

    # 1. A custody admin reads and sets, refused by path.
    listed = tools(*as_cat)
    for name in AREA_READS + ["dashboard__set_plugin_settings"]:
        must(name in listed, f"step 1, {name} is listed to a custody admin: {listed}")
    for name in DEPLOYMENT_ADMINS:
        must(name not in listed, f"step 1, {name} is a deployment admin's: {listed}")
    summary = call(*as_cat, "dashboard__read_plugin_summary", {"plugin_instance_id": INSTANCE},
                   "unchanged")["data"]
    must(any(s["record_kind"] == "activity" for s in summary.get("stored", [])),
         f"step 1, the Summary says what storage holds: {json.dumps(summary)[:500]}")
    # Contract v25: the declaration and the tools moved to the Documentation
    # tab; the Summary answers neither.
    must("declared_tools" not in summary and not summary.get("declaration"),
         f"step 1, the Summary has no declaration or tools part: {json.dumps(summary)[:500]}")
    call(*as_cat, "dashboard__read_moves", {"plugin_instance_id": INSTANCE}, "unchanged")
    read = call(*as_cat, "dashboard__read_plugin_settings", {"plugin_instance_id": INSTANCE},
                "unchanged")["data"]
    must(setting(read, "activity_window_days")["may_set"] is True, "step 1, a custody setting is hers")
    both = setting(read, "poll_minutes")
    must(both["may_set"] is False and "operations" in both.get("detail", ""),
         f"step 1, the setting serving both says why not: {both}")
    must("api_key" in read["secrets_set"], "step 1, the secret is said to be set")
    keyed = [c for c in read["changes"] if c["name"] == "api_key"]
    must(keyed and keyed[0]["changed_by"] == "local|harness" and keyed[0]["client_name"] == "",
         f"step 1, the secret's last change, by whom and when, set in a browser: {keyed}")
    version = read["updated_at_ns"]
    # The string fix (found 2026-10-14, O3): an optimistic lock's real
    # nanosecond stamp, above 2^53, travels as a decimal string; sent as a
    # JSON integer it has lost its last digits in most clients, and is
    # refused naming the field.
    must(isinstance(version, str) and int(version) > 2 ** 53,
         f"step 1, updated_at_ns is a decimal string of a real stamp: {version!r}")
    lossy = call(*as_cat, "dashboard__set_plugin_settings",
                 {"plugin_instance_id": INSTANCE, "value": {"activity_window_days": 2600},
                  "against_updated_at_ns": int(version), "note": "As a number."}, "refused")
    must(refused_at(lossy, "against_updated_at_ns"),
         f"step 1, a stamp above 2^53 as a JSON integer is refused naming the field: {lossy}")
    call(*as_cat, "dashboard__set_plugin_settings",
         {"plugin_instance_id": INSTANCE, "value": {"activity_window_days": 2600},
          "against_updated_at_ns": version, "note": "Keep activity a little past seven years."},
         "made")
    stale = call(*as_cat, "dashboard__set_plugin_settings",
                 {"plugin_instance_id": INSTANCE, "value": {"activity_window_days": 2700},
                  "against_updated_at_ns": version, "note": "From an old read."}, "refused")
    must(refused_at(stale, "against_updated_at_ns"),
         f"step 1, a change against an older version is refused naming the field: {stale}")
    call(*as_cat, "dashboard__set_plugin_settings",
         {"plugin_instance_id": INSTANCE,
          "table": {"plan_code_links": [{"plan_code": "OQKR", "account": "ext-e2e"}]},
          "against_updated_at_ns": version_read(*as_cat),
          "note": "The 401(k)'s money market fund code."}, "made")
    # Every change names the version it read (contract v18; v17's security
    # review, I1): left out, it is refused by name.
    unguarded = call(*as_cat, "dashboard__set_plugin_settings",
                     {"plugin_instance_id": INSTANCE, "value": {"activity_window_days": 2600},
                      "note": "No version named."}, "refused")
    must(refused_at(unguarded, "against_updated_at_ns"),
         f"step 1, a change naming no version is refused by name: {unguarded}")
    bad = call(*as_cat, "dashboard__set_plugin_settings",
               {"plugin_instance_id": INSTANCE,
                "table": {"plan_code_links": [{"plan_code": "OQKR", "account": "ext-e2e",
                                               "instrument": "LCL-none"}]},
                "against_updated_at_ns": version_read(*as_cat), "note": "n"}, "refused")
    must(refused_at(bad, "table.plan_code_links[0].instrument"),
         f"step 1, a cell naming no record is refused at its path: {bad}")
    served = call(*as_cat, "dashboard__set_plugin_settings",
                  {"plugin_instance_id": INSTANCE, "value": {"poll_minutes": 5},
                   "against_updated_at_ns": version_read(*as_cat), "note": "n"},
                  "refused")
    must(refused_at(served, "value.poll_minutes") and "operations" in served.get("detail", ""),
         f"step 1, a setting serving operations too is refused naming it: {served}")
    tabled = call(*as_cat, "dashboard__read_plugin_settings", {"plugin_instance_id": INSTANCE},
                  "unchanged")["data"]
    rows = [v["value"] for v in tabled["values"] if v["name"] == "plan_code_links"]
    must(rows and rows[0][0]["plan_code"] == "OQKR" and rows[0][0]["changed_by"] == "local|cat",
         f"step 1, the table's rows, stamped with who: {rows}")
    # Each setting's last change reads back with who, through what, and why.
    last = {c["name"]: c for c in tabled["changes"]}
    for name, note in [("activity_window_days", "Keep activity a little past seven years."),
                       ("plan_code_links", "The 401(k)'s money market fund code.")]:
        must(last.get(name, {}).get("note") == note and last[name]["changed_by"] == "local|cat"
             and last[name]["client_name"] == "Cat's agent"
             and last[name]["acting_through_delegation"] == cat,
             f"step 1, {name}'s last change names Cat, her client and the note: {last.get(name)}")
    runner("view", "--tab", "settings", "--until", "Last changed by Cat Ruiz")

    # 2. A secret: never its value, either way; cleared as the form's Clear.
    for arguments, path in [
        ({"value": {"api_key": "sk-typed-by-an-agent"}, "note": "n"}, "value.api_key"),
        ({"secret": {"api_key": "sk-typed-by-an-agent"}, "note": "n"}, "secret.api_key"),
        ({"value": {"activity_window_days": 2650}}, "note"),
    ]:
        refused = call(*as_cat, "dashboard__set_plugin_settings",
                       {"plugin_instance_id": INSTANCE,
                        "against_updated_at_ns": version_read(*as_cat), **arguments}, "refused")
        must(refused_at(refused, path), f"step 2, refused at {path}: {refused}")
    call(*as_cat, "dashboard__set_plugin_settings",
         {"plugin_instance_id": INSTANCE, "clear": {"api_key": True},
          "against_updated_at_ns": version_read(*as_cat),
          "note": "The key was shown in a screenshot; cleared it."}, "made")
    cleared = call(*as_cat, "dashboard__read_plugin_settings", {"plugin_instance_id": INSTANCE},
                   "unchanged")["data"]
    must("api_key" not in cleared["secrets_set"], "step 2, the secret is cleared")
    keyed = [c for c in cleared["changes"] if c["name"] == "api_key"]
    must(keyed and keyed[0]["changed_by"] == "local|cat"
         and keyed[0]["acting_through_delegation"] == cat
         and keyed[0]["client_name"] == "Cat's agent"
         and keyed[0]["note"] == "The key was shown in a screenshot; cleared it.",
         f"step 2, its last change names Cat, her delegation, her client and why: {keyed}")

    # 3. Write and read: none of the area's tools but the plugins.
    listed = tools("ben", "Ben's agent")
    area = [n for n in listed if n in AREA_READS + DEPLOYMENT_ADMINS + ["dashboard__set_plugin_settings"]]
    must(area == ["dashboard__list_plugins"], f"step 3, write and read list the plugins alone: {listed}")
    entries = call("ben", "Ben's agent", "dashboard__list_plugins", {}, "unchanged")["data"]["plugins"]
    held = {(e["role"], e["level"]) for p in entries if p["plugin_instance_id"] == INSTANCE
            for e in p["entries"]}
    must(held == {("custody", "ACCESS_LEVEL_WRITE"), ("operations", "ACCESS_LEVEL_READ")},
         f"step 3, what Ben holds on each role through the delegation: {held}")
    refused = call("ben", "Ben's agent", "dashboard__read_plugin_settings",
                   {"plugin_instance_id": INSTANCE}, "refused")
    must(refused.get("reason") == "not_listed", f"step 3, refused by name: {refused}")

    # 4. A deployment admin: the seven, and the Overview's parts.
    listed = tools(*as_admin)
    for name in DEPLOYMENT_ADMINS + ["dashboard__read_plugin_summary", "dashboard__read_plugin_access"]:
        must(name in listed, f"step 4, {name} is the deployment admin's: {listed}")
    for name in ["dashboard__read_plugin_settings", "dashboard__set_plugin_settings",
                 "dashboard__read_moves"]:
        must(name not in listed, f"step 4, {name} is an admin's of its roles: {listed}")
    overview = call(*as_admin, "dashboard__read_plugin_summary", {"plugin_instance_id": INSTANCE},
                    "unchanged")["data"]
    must(overview["registered"] and "figures" not in overview and "declared_tools" not in overview,
         f"step 4, the Overview's parts alone: {json.dumps(overview)[:500]}")
    access = call(*as_admin, "dashboard__read_plugin_access", {"plugin_instance_id": INSTANCE},
                  "unchanged")["data"]
    must(access["permissions"], f"step 4, who holds access, read: {access}")
    allowed = call(*as_admin, "dashboard__allow_archive",
                   {"instance_id": INSTANCE, "most_bytes": GIB_50,
                    "note": "Seven years of activity, in the archive past its window."}, "made")
    must("restarts" in allowed.get("detail", ""), f"step 4, it says the instance restarts: {allowed}")
    archived = call(*as_cat, "dashboard__read_plugin_summary", {"plugin_instance_id": INSTANCE},
                    "unchanged")["data"].get("archive") or {}
    must(archived.get("allowed") is True and archived.get("most_bytes") == GIB_50
         and archived.get("client_name") == "Admin's agent"
         and archived.get("updated_by") == "local|harness"
         and archived.get("note") == "Seven years of activity, in the archive past its window.",
         f"step 4, the Summary's raw records show the archive allowed, by whom and why: {archived}")
    call(*as_admin, "dashboard__withdraw_archive",
         {"instance_id": INSTANCE, "note": "Not until the bucket is in place."}, "made")
    call(*as_admin, "dashboard__set_hold",
         {"role": "custody", "days": 2190, "note": "The records rule: six years."}, "made")
    below = call(*as_cat, "dashboard__set_plugin_settings",
                 {"plugin_instance_id": INSTANCE, "value": {"activity_window_days": 30},
                  "against_updated_at_ns": version_read(*as_cat), "note": "Shorter."}, "refused")
    must(refused_at(below, "value.activity_window_days") and "below the hold" in below.get("detail", ""),
         f"step 4, a window below the hold is refused on the tool as on the page: {below}")
    holds = call(*as_admin, "dashboard__read_holds", {}, "unchanged")["data"]["holds"]
    must(holds and holds[0]["days"] == 2190 and holds[0]["client_name"] == "Admin's agent"
         and holds[0]["acting_through_delegation"] == admin
         and holds[0]["updated_by"] == "local|harness"
         and holds[0]["note"] == "The records rule: six years.",
         f"step 4, the hold, set through the admin's client, and why: {holds}")
    after = call(*as_cat, "dashboard__read_moves", {"plugin_instance_id": INSTANCE},
                 "unchanged")["data"].get("archive") or {}
    must(after.get("allowed") is False and after.get("note") == "Not until the bucket is in place.",
         f"step 4, the archive's withdrawal reads back with why: {after}")

    # 5. The catalogue, a stop and a launch, as the terminal's.
    catalogue = call(*as_admin, "dashboard__read_plugin_catalogue", {}, "unchanged")["data"]
    must(catalogue["launches"] == [], f"step 5, nothing here was launched from it: {catalogue}")
    stopped = call(*as_admin, "dashboard__stop_plugin",
                   {"instance_id": INSTANCE, "note": "Stopping it for the upgrade."}, "refused")
    must(f"no launch of {INSTANCE} is live" in stopped.get("detail", ""),
         f"step 5, the conductor's answer to a stop: {stopped}")
    launched = call(*as_admin, "dashboard__launch_plugin",
                    {"name": "stand-in", "version": "1.0.0", "instance_id": "area-2",
                     "approved_roles": ["custody"], "note": "A second one."}, "refused")
    must("not in the catalogue" in launched.get("detail", ""),
         f"step 5, the conductor's answer to a launch: {launched}")

    # 6. The registries, against the stand-in platform.
    listed = tools(*as_admin)
    for name in REGISTRY_READS + ["dashboard__read_plugin_documentation"]:
        must(name in listed, f"step 6, {name} is listed to a deployment admin: {listed}")
    must("dashboard__install_plugin" not in listed,
         f"step 6, an install is a person's until the agents' levels loosen it: {listed}")
    said = runner("core-form", PLUGINS, "/admin/plugins/registry/pull")
    must("pulled" in said, f"step 6, the catalogue pulled on the Registries tab: {said}")
    found = call(*as_admin, "dashboard__search_registry_plugins", {}, "unchanged")["data"]
    names = sorted(line["listing"] for line in found["listings"])
    must(names == sorted([STAND_IN, RATES, "other-org/revoked"]),
         f"step 6, Browse lists the three listings: {names}")
    must("notice" not in found and found.get("terms_url", "").endswith("#plugins-and-registries"),
         f"step 6, the Terms' address beside them, no notice: {list(found)}")
    listing = call(*as_admin, "dashboard__read_registry_plugin", {"listing": STAND_IN},
                   "unchanged")["data"]
    pulled = [v for v in listing["versions"] if v["version"] == "1.3.0"]
    must(pulled and (pulled[0]["pull"] or {}).get("kind") == "PULL_REASON_KIND_TERMS_BREACH",
         f"step 6, the pulled version says why, by its kind: {pulled}")
    through_the_sheet(STAND_IN, "1.4.0")
    skipped = runner("core-form", PLUGINS, INSTALL, f"listing={STAND_IN}", "version=1.4.0",
                     "registry=community", "note=From no dialog.",
                     "--expect-refused", "open the install or update dialog again")
    must("refused" in skipped, f"step 6, an install posted from no dialog is refused: {skipped}")
    said = runner("core-form", PLUGINS, INSTALL, f"listing={STAND_IN}", "version=1.4.0",
                  "registry=community", "notice=read",
                  "note=The stand-in, from the community registry.")
    being_installed(said, STAND_IN, "1.4.0", "step 6, 1.4.0's install")
    must(followed(as_admin, STAND_IN, "1.4.0", "step 6, 1.4.0's install") is None,
         "step 6, 1.4.0 installed by digest, verified, its job ended")
    # The pulled version is refused before anything starts; a version whose
    # layer the registry serves altered, and one whose signer's key was
    # revoked, start and end failed, each naming the check.
    through_the_sheet(STAND_IN, "1.3.0")
    runner("core-form", PLUGINS, INSTALL, f"listing={STAND_IN}", "version=1.3.0",
           "registry=community", "notice=read", "note=Refused, it is to be.",
           "--expect-refused", "pulled")
    for listing_name, version, refusal in [(STAND_IN, "1.6.0", "the digest"),
                                           ("other-org/revoked", "1.0.0", "revoked")]:
        through_the_sheet(listing_name, version)
        said = runner("core-form", PLUGINS, INSTALL, f"listing={listing_name}",
                      f"version={version}", "registry=community", "notice=read",
                      "note=Failed, it is to be.")
        being_installed(said, listing_name, version, f"step 6, {listing_name} {version}'s install")
        failed = followed(as_admin, listing_name, version, f"step 6, {listing_name} {version}'s install")
        must(failed and refusal in failed["reason"],
             f"step 6, {listing_name} {version}'s job ended failed naming {refusal}: {failed}")
    runner("core-page", f"/admin/plugins/registry/{STAND_IN}",
           "--expect", "The install of 1.6.0 failed")
    catalogue = call(*as_admin, "dashboard__read_plugin_catalogue", {}, "unchanged")["data"]
    installed = [v for v in catalogue["versions"] if v.get("listing") == STAND_IN]
    must(len(installed) == 1 and installed[0]["metadata"]["version"] == "1.4.0"
         and installed[0]["source_registry"] == "community"
         and installed[0]["image_digest"] == CASES["1.4.0"]
         and installed[0]["uploaded_by"] == "local|harness"
         and installed[0]["uploaded_note"] == "The stand-in, from the community registry.",
         f"step 6, the catalogue holds 1.4.0 from the community registry by its digest: {installed}")
    must(not [v for v in catalogue["versions"] if v.get("listing") == "other-org/revoked"],
         "step 6, nothing refused is recorded")
    runner("core-page", "/admin/plugins/versions?tab=installed", "--expect", STAND_IN)

    # 7. Its documentation, from the image's verified metadata.
    def documentation(version):
        read = call(*as_admin, "dashboard__read_plugin_documentation",
                    {"name": STAND_IN, "version": version}, "unchanged")["data"]
        return read, {section["section"]: section for section in read["sections"]}

    read, sections = documentation("1.4.0")
    must("Reads the holdings of the stand-in's accounts." in
         sections.get("overview", {}).get("vendor_markdown", ""),
         f"step 7, 1.4.0's overview, the vendor's words: {sections}")
    must("prompt talk" in sections.get("troubleshooting", {}).get("withheld", ""),
         f"step 7, the troubleshooting's jailbreak withheld as prompt talk: {sections}")
    must([s["name"] for s in (read.get("reference") or {}).get("settings", [])] == ["region"],
         f"step 7, the Reference from the declaration: {read.get('reference')}")
    runner("core-page", f"/admin/plugins/versions/{STAND_IN}/1.4.0/documentation",
           "--expect", "Reads the holdings of the stand-in")
    # 1.5.0's install, its image served late (stand-in.yaml), started again
    # while its job is under way: by the person, then by an agent once
    # agents may make an install, each answered the job as it stands, and
    # nothing copied again: the platform asked one resolution.
    runner("agents", "dashboard__install_plugin", "--level", "may_make",
           "--note", "Agents may install a listed version.")
    installer = (None, "Admin's installing agent")
    connect(None, installer[1], "deployment_admin")
    must("dashboard__install_plugin" in tools(*installer),
         "step 7, an install listed to a client consented once agents may make it")
    through_the_sheet(STAND_IN, "1.5.0")
    for _ in range(2):
        said = runner("core-form", PLUGINS, INSTALL, f"listing={STAND_IN}", "version=1.5.0",
                      "registry=community", "notice=read", "note=The newer stand-in.")
        being_installed(said, STAND_IN, "1.5.0", "step 7, 1.5.0's install and its repeat")
    jobs = install_jobs(as_admin, STAND_IN, "1.5.0")
    must(len(jobs) == 1 and jobs[0]["state"] == "installing",
         f"step 7, one job under way for 1.5.0, a repeat start making none: {jobs}")
    again = call(*installer, "dashboard__install_plugin",
                 {"listing": STAND_IN, "version": "1.5.0", "registry": "community",
                  "note": "The newer stand-in, again."}, "unchanged")
    must(again.get("already_recorded") is True and again["data"]["state"] == "installing"
         and again["data"]["started_at_ns"] == jobs[0]["started_at_ns"],
         f"step 7, an agent's repeat start answered the job under way, already_recorded: {again}")
    must(followed(as_admin, STAND_IN, "1.5.0", "step 7, 1.5.0's install") is None,
         "step 7, 1.5.0 installed, its job ended")
    resolved = [h for h in platform_heard()
                if h["method"] == "POST" and h["path"].endswith(f"/{STAND_IN}/versions/1.5.0/resolve")]
    must(len(resolved) == 1, f"step 7, three starts of 1.5.0 asked one resolution: {resolved}")
    held = call(*installer, "dashboard__install_plugin",
                {"listing": STAND_IN, "version": "1.4.0", "registry": "community",
                 "note": "The stand-in, again."}, "unchanged")
    must(held.get("already_recorded") is True and held["data"]["state"] == "installed",
         f"step 7, a version installed already answered as installed, already_recorded: {held}")
    _, newer = documentation("1.5.0")
    must("the activity" in newer.get("overview", {}).get("vendor_markdown", ""),
         f"step 7, 1.5.0's changed overview: {newer}")
    _, kept = documentation("1.4.0")
    must(kept.get("overview") == sections.get("overview"),
         f"step 7, 1.4.0 keeps its own text: {kept}")
    by_instance = call(*as_cat, "dashboard__read_plugin_documentation",
                       {"plugin_instance_id": INSTANCE}, "refused")
    must("not launched from the catalogue" in by_instance.get("detail", ""),
         f"step 7, the harness's instance has no catalogue version to read: {by_instance}")

    # 8. A launch verified again from the deployment's own registry.
    # Contract v30 (W8.3): first its shards, past the version's most_shards
    # (1.4.0 declares none: one pod), refused by the conductor naming
    # shards before anything is verified or launched.
    sharded = call(*as_admin, "dashboard__launch_plugin",
                   {"name": STAND_IN, "version": "1.4.0", "instance_id": "stand-in-1",
                    "approved_roles": ["custody"], "shards": 2, "standby": True,
                    "note": "Two pods of the listed stand-in."}, "refused")
    must(refused_at(sharded, "shards") and "most_shards" in sharded.get("detail", ""),
         f"step 8, two shards of a version allowing one pod refused naming shards: {sharded}")
    reached = call(*as_admin, "dashboard__launch_plugin",
                   {"name": STAND_IN, "version": "1.4.0", "instance_id": "stand-in-1",
                    "approved_roles": ["custody"], "note": "The listed stand-in."}, "refused")
    # The launcher is asked to clear the instance before it is asked to
    # make it, so the clear is where a launch first reaches it; not
    # answered, nothing is made (crates/config/src/plugins/unanswered.rs).
    must("the launcher did not clear stand-in-1 before making it" in reached.get("detail", "")
         and "remove-plugin" in reached.get("detail", "")
         and "verification" not in reached.get("detail", ""),
         f"step 8, verified again, the launch reaches the launcher, which the harness lacks: {reached}")
    tampered = compose("--profile", "runner", "run", "--rm", "-T", "registry-tamper").stdout
    must("the provenance is gone" in tampered, f"step 8, the provenance taken out: {tampered}")
    refused = call(*as_admin, "dashboard__launch_plugin",
                   {"name": STAND_IN, "version": "1.4.0", "instance_id": "stand-in-2",
                    "approved_roles": ["custody"], "note": "The listed stand-in again."}, "refused")
    must("the verification at launch" in refused.get("detail", "")
         and "provenance" in refused.get("detail", ""),
         f"step 8, the launch refused by its verification again, naming the provenance: {refused}")

    # 8b. A starter pack, installed member by member as a job (v28).
    listed = tools(*as_admin)
    for name in PACK_READS:
        must(name in listed, f"step 8b, {name} is listed to a deployment admin: {listed}")
    for name in ["dashboard__install_pack", "dashboard__update_pack", "dashboard__remove_pack"]:
        must(name not in listed, f"step 8b, {name} is a person's until the levels loosen it: {listed}")
    runner("core-page", f"{PLUGINS}?tab=browse&view=packs", "--expect", "Stand-in desk",
           "--expect", "Not installed")
    packs = call(*as_admin, "dashboard__list_registry_packs", {}, "unchanged")["data"]["packs"]
    must([p["pack"] for p in packs] == [PACK] and packs[0]["state"] == "not_installed"
         and packs[0]["said"] == "Not installed",
         f"step 8b, the agent lists the one pack, not installed: {packs}")
    sheet = call(*as_admin, "dashboard__read_registry_pack", {"pack": PACK}, "unchanged")["data"]
    by_member = {m["listing"]: m for m in sheet["members"]}
    must(by_member[RATES]["selection"] == "preselected" and by_member[RATES]["version"] == "0.1.0"
         and by_member[STAND_IN]["selection"] == "choose"
         and by_member[STAND_IN]["state"] == "installed",
         f"step 8b, the sheet's members: rates preselected at 0.1.0, the stand-in to choose and "
         f"installed already: {sheet}")
    review = f"{PACK_PAGE}/install?step=2"
    runner("core-page", review, "--expect", "accepted on Data sources",
           "--expect", 'name="notice" value="read"')
    runner("core-form", PACK_PAGE + "/install", "/admin/plugins/packs/install", f"pack={PACK}", "revision=1",
           f"member={RATES}", "member=open-meridian/elsewhere", "notice=read",
           "note=Not a member.", "--expect-refused", "not a member")
    said = runner("core-form", PACK_PAGE + "/install", "/admin/plugins/packs/install", f"pack={PACK}", "revision=1",
                  f"member={RATES}", "member=other-org/revoked", f"member={STAND_IN}",
                  "notice=read", "note=The stand-in desk.")
    must("Installing 2 members" in said, f"step 8b, the job installs the two not installed: {said}")
    # The pack's job followed by its page's read until no member is under
    # way: at most sixty reads, and never past the time limit of an install.
    status = {}
    deadline = time.monotonic() + INSTALL_MOST_SECONDS
    for _ in range(60):
        status = call(*as_admin, "dashboard__read_pack", {"pack": PACK}, "unchanged")["data"]
        if not any(m["state"] == "installing" for m in status["members"]):
            break
        must(time.monotonic() < deadline,
             f"step 8b, the pack still installing past the time limit of {INSTALL_MOST_SECONDS} s: {status}")
        time.sleep(1)
    must(not any(m["state"] == "installing" for m in status["members"]),
         f"step 8b, the pack's job ended: {status}")
    members = {m["listing"]: m for m in status["members"]}
    must(status["installed_revision"] == 1 and status["state"] == "installed"
         and status["said"].startswith("Installed: ") and members[RATES]["state"] == "installed"
         and members[RATES]["installed_version"] == "0.1.0"
         and members[RATES]["setup"] == "Launch to connect",
         f"step 8b, stand-in-rates installed, to launch from the checklist: {status}")
    must(members["other-org/revoked"]["state"] == "failed"
         and members["other-org/revoked"]["reason"].startswith("verification failed: the signing key"),
         f"step 8b, the revoked signer's member failed, the job going on past it: {status}")
    must(members[STAND_IN]["state"] == "installed" and members[STAND_IN]["installed_version"] == "1.5.0"
         and members[STAND_IN]["reason"] == "Installed 1.5.0; 1.6.0 offered",
         f"step 8b, the stand-in installed already left alone: {status}")
    runner("core-page", f"{PACK_PAGE}?tab=data", "--expect", "Retry", "--expect", "Launch")
    catalogue = call(*as_admin, "dashboard__read_plugin_catalogue", {}, "unchanged")["data"]
    must(not [launch for launch in catalogue["launches"] if launch.get("name") == RATES],
         f"step 8b, install launched nothing: {catalogue['launches']}")
    said = runner("core-form", PACK_PAGE + "/update", "/admin/plugins/packs/update", f"pack={PACK}",
                  "note=Every member to its own latest.")
    must("Updated" in said, f"step 8b, Update all: {said}")
    said = runner("core-form", PACK_PAGE + "/remove", "/admin/plugins/packs/remove", f"pack={PACK}",
                  "note=The desk moves to a custom set.")
    must("every member stays installed" in said, f"step 8b, Remove pack: {said}")
    after = call(*as_admin, "dashboard__read_pack", {"pack": PACK}, "unchanged")["data"]
    must(after["installed_revision"] == 0
         and {m["listing"]: m["state"] for m in after["members"]}[RATES] == "installed",
         f"step 8b, the record removed, every member left installed: {after}")

    # 9. No access change listed, no secret answered, each change its record.
    for names in LISTS:
        for name in names:
            must(not (name.startswith("dashboard__") and any(w in name for w in ACCESS_CHANGES)),
                 f"step 9, {name} changes access")
    must(not any(SECRET in answer for answer in ANSWERS), "step 9, an answer carried the secret")
    store = compose("run", "--rm", "-T", "store", "moves").stdout.split("\n")
    settings = [line for line in store if line.startswith(f"setting|{INSTANCE}|")]

    def recorded(prefix, suffix):
        return any(line.startswith(prefix) and line.endswith(suffix) for line in settings)

    must(recorded(f"setting|{INSTANCE}|activity_window_days|set|false|local|cat|{cat}|Cat's agent|",
                  "Keep activity a little past seven years."),
         f"step 9, the window's change names Cat, her delegation, client and note: {settings}")
    must(recorded(f"setting|{INSTANCE}|plan_code_links|set|false|local|cat|{cat}|Cat's agent|",
                  "The 401(k)'s money market fund code."), f"step 9, the table's change: {settings}")
    must(recorded(f"setting|{INSTANCE}|api_key|set|true|local|harness|||", ""),
         f"step 9, the secret set in a browser, only as set: {settings}")
    must(recorded(f"setting|{INSTANCE}|api_key|cleared|false|local|cat|{cat}|Cat's agent|",
                  "cleared it."), f"step 9, the secret cleared through Cat's agent: {settings}")
    must(not any(SECRET in line for line in store), "step 9, the store printed the secret")
    must(f"hold|custody|2190|false|local|harness|{admin}|Admin's agent|The records rule: six years."
         in store, f"step 9, the hold names the admin, the delegation, the client and why: {store}")
    archives = [line for line in store if line.startswith(f"archive|{INSTANCE}|")]
    must(archives == sorted([
        f"archive|{INSTANCE}|true|{GIB_50}|local|harness|{admin}|Admin's agent|"
        "Seven years of activity, in the archive past its window.",
        f"archive|{INSTANCE}|false|{GIB_50}|local|harness|{admin}|Admin's agent|"
        "Not until the bucket is in place."]),
         f"step 9, each archive change its own record: {archives}")
    must(ben, "Ben's delegation")
    # v28 (W8.18, W8.19): the member's install names its pack; the pack's
    # three records, each naming the person and why.
    must(f"install|{RATES}|0.1.0|{PACK}|local|harness|||The stand-in desk." in store,
         f"step 9, the member's install record names the pack: {store}")
    must(f"install|{STAND_IN}|1.4.0||local|harness|||The stand-in, from the community registry."
         in store, f"step 9, an install of one listing names no pack: {store}")
    packs_kept = [line for line in store if line.startswith(f"pack|{PACK}|")]
    must(packs_kept == sorted([
        f"pack|{PACK}|pack_installed|1|local|harness|||The stand-in desk.",
        f"pack|{PACK}|pack_updated|1|local|harness|||Every member to its own latest.",
        f"pack|{PACK}|pack_removed|1|local|harness|||The desk moves to a custom set."]),
         f"step 9, each change to the pack's record its own record: {packs_kept}")

    took = int(time.time() - started)
    print(f"e2e-plugin-area OK in {took}s: on the plugin harness, an edge plugin holding custody "
          "and operations, worked through /mcp alone: a custody admin's agent reads its Summary, "
          "moves and settings, each saying whether she may set it, sets a window against the "
          "version read and replaces a table's rows, is refused an older version, a cell naming no "
          "record and a setting serving operations too, each by its path, and the form says she "
          "changed them; the secret's value is refused by name either way and a change without a "
          "note, and the secret is cleared; write and read list only the plugins; a deployment "
          "admin's agent lists the seven and reads the Overview's parts, allows the archive and "
          "withdraws it, sets a hold the settings tool then holds a window to, and reads the "
          "catalogue, a stop and a launch answered by the conductor; no tool list held an access "
          "change, no answer the secret, and each change is its own record naming the person, the "
          "delegation, the client and the note; each consent page listed exactly what tools/list "
          "then listed, and each change's note read back beside who made it; against a stand-in "
          "platform, the catalogue pulled, a version installed by digest and verified as a job "
          "followed to its end, a pulled version refused, a tampered layer and a revoked signer "
          "ending failed, a repeat start while under way answered the job as it stands, by the "
          "person and, already_recorded, by an agent, nothing copied again, the documentation read from the "
          "verified image with a shape withheld and each version keeping its own, and a launch "
          "verified again and refused once its provenance left the deployment's registry; and a "
          "starter pack read by Browse and the agent, installed through its sheet member by member "
          "as a job past a failed member, the one installed already left alone, its checklist, "
          "Update all and Remove pack, each its own record, the member's install naming the pack")


def main():
    open(LOG, "w").close()
    try:
        run()
    except (Failed, subprocess.TimeoutExpired, KeyError, ValueError, IndexError, TypeError) as failed:
        compose("logs", "--no-color", check=False)
        compose("--profile", "runner", "down", "-v", "--remove-orphans", check=False)
        print(f"e2e-plugin-area FAILED: {failed}; the run is in {LOG}", file=sys.stderr)
        return 1
    compose("logs", "--no-color", check=False)
    compose("--profile", "runner", "down", "-v", "--remove-orphans", check=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
