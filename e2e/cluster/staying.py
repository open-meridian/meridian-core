"""Staying signed in through the firm's provider, on the cluster
(decisions/015, amended 2026-12-09).

"Stay signed in" sends a window of its own to the provider with
`prompt=none`, and the provider answers from the session it holds in that
browser. The run's provider (e2e/dashboard/fake_idp.py) keeps one, as a
cookie naming who signed in there, so the same person's silent answer
extends the dashboard's session and a browser holding no session at the
provider is answered `login_required`, which changes nothing.

The session is moved to within its warning window by rewriting when it was
signed in, in the deployment's own database. The press reads the session as
the visible page's request does, from the copy a dashboard holds, which it
reads from the table again once its recheck has passed: the run waits until
that request says the session is within its warning, and until every
dashboard's copy is due to be read again.
"""
import json
import re
import time

# 11 hours 55 minutes: five minutes from the 12 hours.
MOVED_BACK_NS = (11 * 60 + 55) * 60 * 1_000_000_000
RECHECK_S = 30


def stays_signed_in(s, fetch, psql, wizard):
    print("H2: and stay signed in, asked of the provider without asking them", flush=True)
    session, provider = {}, {}
    status, away, _ = fetch("GET", f"{wizard}/sign-in", session)
    status, back, _ = fetch("GET", away or "", provider)
    status, _, _ = fetch("GET", back or "", session)
    s.check(status == 303 and provider.get("fake_idp_session"),
            f"signed in, with a session at the provider kept in the browser: {status}")

    def facts():
        status, _, body = fetch("GET", f"{wizard}/session", session)
        return json.loads(body) if status == 200 else {}

    def touched():
        # What the press reads: the visible page's request, answered from
        # the copy the dashboard holds.
        status, _, body = fetch("POST", f"{wizard}/.meridian/touch", session, {},
                                {"Sec-Fetch-Site": "same-origin"})
        return json.loads(body) if status == 200 else {}

    def left_ms(said):
        return said.get("absolute_ends_at_ms", 0) - said.get("now_ms", 0)

    psql("UPDATE dashboard_browser_session SET signed_in_at_ns = signed_in_at_ns - "
         f"{MOVED_BACK_NS} WHERE signed_in_at_ns = "
         "(SELECT max(signed_in_at_ns) FROM dashboard_browser_session)")
    moved = time.time()
    deadline = moved + 3 * RECHECK_S
    # Every replica's copy is read again on its next use once its recheck
    # has passed since the move; the one this run reaches says so.
    while time.time() < deadline and not (
            time.time() - moved > RECHECK_S and 0 < left_ms(touched()) < 10 * 60_000):
        time.sleep(5)
    before = facts()
    s.check(0 < left_ms(before) < 10 * 60_000,
            f"the session is within 10 minutes of its 12 hours: {left_ms(before)} ms")

    def pressed(at_provider_with):
        status, _, page = fetch("GET", f"{wizard}/session/warning", session)
        token = re.search(r'name="form_token" value="([^"]+)"', page)
        status, away, _ = fetch("POST", f"{wizard}/stay-signed-in", session,
                                {"form_token": token.group(1) if token else ""})
        if status != 303 or "/authorize" not in (away or ""):
            return away, None, f"pressed: {status}"
        status, back, _ = fetch("GET", away, at_provider_with)
        if status not in (302, 303) or not back:
            return away, back, f"at the provider: {status}"
        status, _, page = fetch("GET", back, session)
        said = re.search(r'data-session-stayed="([a-z_]+)"', page)
        return away, back, said.group(1) if said else f"back: {status}"

    away, back, said = pressed({})
    s.check("prompt=none" in (away or "") and "max_age=604800" in (away or ""),
            f"the provider is asked silently, max_age the 7-day cap: {away}")
    s.check("error=login_required" in (back or "") and said == "not_confirmed",
            f"no session at the provider: login_required, and the window says so: {said}")
    s.check(facts().get("absolute_ends_at_ms") == before.get("absolute_ends_at_ms"),
            "and the session's end did not move, nor did it end")

    _, _, said = pressed(provider)
    s.check(said == "extended", f"the same person's silent answer extends it: {said}")
    s.check(left_ms(facts()) > 11 * 3600 * 1000,
            f"to 12 hours from now: {left_ms(facts())} ms")
    recorded = psql("SELECT string_agg(outcome, ',' ORDER BY at_ns) FROM dashboard_session_record "
                    "WHERE kind = 'extended'")
    s.check(recorded == "not_confirmed,extended",
            f"each press its own record, in the deployment's database: {recorded!r}")
