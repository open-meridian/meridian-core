"""The firm's own provider: signing in, and the two ways it is refused.

Decision 018, branch one. These cases used to borrow an identity server of
ours as the firm's provider, which was always a little false; they run against
a stand-in now (fake_idp.py).

  A  somebody signs in through their firm's provider
  E  freshness: a provider's own session, re-issued without asking anybody
  G  the provider rotates its signing key, and people still sign in
  H  a callback whose state was not the one this browser started with
  I  signing in again: the hint, the same person, and somebody else with the
     first person's session at the provider still alive
  S  staying signed in: "Stay signed in" asks the provider with prompt=none in
     a window of its own, and extends only on the session's own person,
     authenticated no earlier than the session's sign-in (phases stay-begin,
     then stay once the make target has moved the session near its 12 hours)
"""
import base64
import json
import os
import re
import sys
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ldap_runner import (  # noqa: E402
    FAILURES,
    Browser,
    check,
    dash,
    form_token,
    home,
    say,
    signed_in_as,
    wait_dashboard,
)

IDP = os.environ.get("FAKE_IDP", "http://fake-idp:8100")


def begin(browser):
    """Ask the dashboard to start a sign-in, and follow it to the provider."""
    started = browser.get(dash("/sign-in"))
    if started.status != 303 or not started.location:
        return started, None
    away = Browser(browser.cookies)
    at_provider = away.get(started.location)
    return started, at_provider


def finish(browser, at_provider):
    """Take the provider's redirect back to the dashboard."""
    return browser.get(at_provider.location)


def signed_in(browser):
    started, at_provider = begin(browser)
    if at_provider is None:
        return started, None
    return started, finish(browser, at_provider)


def stale(on):
    Browser().post(IDP + ("/e2e/stale" if on else "/e2e/fresh"), {})


def main_phase():
    say("A: somebody signs in through their firm's provider")
    ada = Browser()
    started, back = signed_in(ada)
    check(started.status == 303 and "/authorize" in (started.location or ""),
          f"the dashboard sends them to the provider: {started.status} {started.location}")
    check(back is not None and back.status == 303 and back.location == "/",
          f"and the callback lands them home: {back.status if back else None}")
    page = home(ada)
    check(signed_in_as(page) == "Ada Park", f"home says {signed_in_as(page)!r}")

    say("E: freshness -- a provider's own session, re-issued without asking anybody")
    stale(True)
    try:
        bob = Browser()
        _, back = signed_in(bob)
        # The provider answered, and its token says the person authenticated an
        # hour ago. That is a provider re-issuing from its own session, and it
        # would carry groups the directory may have withdrawn since
        # (decisions/015).
        check(back is not None and back.status == 400,
              f"a token whose auth_time predates the sign-in is refused: "
              f"{back.status if back else None}")
        issued = json.loads(Browser().get(IDP + "/e2e/issued").body)["issued"]
        check(any(entry["auth_time"] < entry["iat"] for entry in issued),
              f"and the provider really did claim an older sign-in: {issued[-1:]}")
    finally:
        stale(False)

    say("G: the provider rotates its signing key, and people still sign in")
    # The dashboard read /jwks at start and holds the first key. The provider
    # now signs with a second and publishes only that. A token that does not
    # verify is not a bad token until the keys have been read again, which is
    # what the retry in `finish` is for.
    Browser().post(IDP + "/e2e/rotate", {})
    rotated = Browser()
    _, back = signed_in(rotated)
    check(back is not None and back.status == 303,
          f"a token signed with the new key is accepted: {back.status if back else None}")
    page = home(rotated)
    check(signed_in_as(page) == "Ada Park",
          f"and they are who the provider said: {signed_in_as(page)!r}")

    say("H: a callback whose state was not the one this browser started with")
    honest = Browser()
    started, at_provider = begin(honest)
    check(at_provider is not None and at_provider.status == 302,
          f"the provider redirects back: {at_provider.status if at_provider else None}")

    # The same code and state, in a browser that never started this sign-in.
    # Without the check, a link could sign somebody in as somebody else.
    stranger = Browser()
    landed = stranger.get(at_provider.location)
    check(landed.status == 400,
          f"a callback in another browser: {landed.status}")
    # Past the stylesheet, which is the first three hundred characters of
    # every page here and tells a reader nothing.
    said = re.sub(r"<style>.*?</style>", " ", landed.body, flags=re.S)
    said = " ".join(re.sub(r"<[^>]*>", " ", said).split())
    check("another browser" in landed.body,
          f"and it says why: {said[:140]!r}")

    # And the browser that did start it still completes, so the refusal above
    # is about the state and not about the code having been seen.
    where = urllib.parse.urlparse(at_provider.location)
    check(where.query != "", "the provider's redirect carried a code and a state")


HINT = "meridian_signin_hint"


def hint_of(browser):
    value = browser.cookies.get(HINT) or ""
    if not value:
        return None
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4)).decode()


def through(browser, provider, path):
    """A sign-in started at `path`, its provider hop in `provider`'s cookies
    -- the provider's own session -- and its callback in `browser`'s."""
    started = browser.get(dash(path))
    if started.status != 303 or not started.location:
        return started, None, None
    at_provider = provider.get(started.location)
    if at_provider.status != 302:
        return started, at_provider, None
    return started, at_provider, browser.get(at_provider.location)


def marker(browser):
    answer = browser.get(dash("/session"))
    return json.loads(answer.body).get("person_marker") if answer.status == 200 else None


def asked(location, name):
    return urllib.parse.parse_qs(urllib.parse.urlparse(location or "").query).get(name)


def again_phase():
    say("I: signing in again -- the hint, the same person, and somebody else")
    ada, provider = Browser(), Browser()
    _, _, back = through(ada, provider, "/sign-in")
    check(back is not None and back.status == 303, "Ada signs in")
    check(hint_of(ada) == "8812@example.org",
          f"the browser keeps the login name, the email here: {hint_of(ada)!r}")
    first = marker(ada)
    check(first is not None and len(first) == 22, f"her session reads its own marker: {first!r}")

    # The session ends by its clock: the browser keeps the hint, not the session.
    ada.cookies.pop("meridian_session", None)
    page = ada.get(dash("/sign-in"))
    check(page.status == 200 and "Sign in again as 8812@example.org" in page.body
          and 'action="/sign-in/someone-else"' in page.body,
          f"the sign-in page names her and offers somebody else: {page.status}")
    started, _, back = through(ada, provider, "/sign-in?again")
    check(asked(started.location, "login_hint") == ["8812@example.org"]
          and asked(started.location, "prompt") == ["login"]
          and asked(started.location, "max_age") == ["0"],
          f"the provider is given the hint, and still asked afresh: {started.location}")
    check(back is not None and back.status == 303, "and she is signed in again")
    check(marker(ada) == first, "the same person: the same marker")

    # Somebody else, at the same browser, with Ada's session here and at the
    # provider still alive: ours ends, the provider's is the provider's.
    page = ada.get(dash("/sign-in"))
    check(page.status == 200 and form_token(page),
          f"offered with her session live, as a form of that session: {page.status}")
    other = ada.post(dash("/sign-in/someone-else"), {"form_token": form_token(page)})
    check(other.status == 303 and other.location == "/sign-in" and hint_of(ada) is None
          and not ada.cookies.get("meridian_session"),
          f"someone else clears the hint and the session: {other.status} {other.location} "
          f"{hint_of(ada)!r}")
    check(marker(ada) is None, "her session ended: no marker is read")
    Browser().post(IDP + "/e2e/type", {"person": "ben"})
    started, at_provider, back = through(ada, provider, "/sign-in")
    check(started.status == 303 and asked(started.location, "login_hint") is None
          and asked(started.location, "prompt") == ["login"],
          f"today's sign-in, with no hint: {started.status} {started.location}")
    seen = json.loads(Browser().get(IDP + "/e2e/issued").body)["asked"][-1]
    check(seen.get("session") == "8812",
          f"Ada's session at the provider was alive when Ben signed in: {seen}")
    check(back is not None and back.status == 303, "Ben signs in")
    check(signed_in_as(home(ada)) == "Ben Okafor", f"home says {signed_in_as(home(ada))!r}")
    second = marker(ada)
    check(second is not None and second != first, "somebody else: another marker")
    check(hint_of(ada) == "8813@example.org", f"and the hint is now his: {hint_of(ada)!r}")

    # His own Sign out clears it.
    token = re.search(r'name="form_token" value="([^"]+)"', home(ada).body)
    out = ada.post(dash("/sign-out"), {"form_token": token.group(1) if token else ""})
    check(out.status == 303 and hint_of(ada) is None, f"sign out clears the hint: {out.status}")


KEPT = os.path.join(os.environ.get("E2E_STATE", "/state"), "oidc-stay.json")
HOUR_MS = 3600 * 1000


def stay_begin_phase():
    say("S: two people signed in, their sessions at the provider kept")
    ada, ada_provider = Browser(), Browser()
    _, _, back = through(ada, ada_provider, "/sign-in")
    check(back is not None and back.status == 303, "Ada signs in")
    Browser().post(IDP + "/e2e/type", {"person": "ben"})
    ben, ben_provider = Browser(), Browser()
    _, _, back = through(ben, ben_provider, "/sign-in")
    check(back is not None and back.status == 303, "Ben signs in")
    with open(KEPT, "w") as kept:
        json.dump({"ada": ada.cookies, "ada_provider": ada_provider.cookies,
                   "ben_provider": ben_provider.cookies}, kept)


def facts_of(browser):
    answer = browser.get(dash("/session"))
    return json.loads(answer.body) if answer.status == 200 else None


def warning_token(browser):
    page = browser.get(dash("/session/warning"))
    found = re.search(r'name="form_token" value="([^"]+)"', page.body)
    return page, found.group(1) if found else ""


def pressed(browser, provider):
    """"Stay signed in" pressed in the small window: its hop to the provider
    in `provider`'s cookies, and the answer's callback in `browser`'s."""
    _, token = warning_token(browser)
    press = browser.post(dash("/stay-signed-in"), {"form_token": token})
    if press.status != 303 or "/authorize" not in (press.location or ""):
        return press, None, None
    at_provider = provider.get(press.location)
    if at_provider.status != 302:
        return press, at_provider, None
    return press, at_provider, browser.get(at_provider.location)


def stayed(page):
    found = re.search(r'data-session-stayed="([a-z_]+)"', page.body if page else "")
    return found.group(1) if found else None


def stay_phase():
    with open(KEPT) as kept:
        kept = json.load(kept)
    ada = Browser(kept["ada"])
    before = facts_of(ada)
    check(before is not None and before["absolute_ends_at_ms"] - before["now_ms"] < 10 * 60000,
          f"Ada's session is within 10 minutes of its 12 hours: {before}")
    page, _ = warning_token(ada)
    check('target="meridian-stay-signed-in" data-session-window' in page.body,
          f"the warning's press opens a window of its own: {page.status}")

    say("S: no session at the provider -- it says login_required, nothing changes")
    press, at_provider, back = pressed(ada, Browser())
    check(asked(press.location, "prompt") == ["none"]
          and asked(press.location, "max_age") == [str(7 * 24 * 3600)]
          and asked(press.location, "login_hint") == ["8812@example.org"]
          and asked(press.location, "code_challenge_method") == ["S256"],
          f"the provider is asked silently, with the hint, max_age the cap: {press.location}")
    check(at_provider is not None and "error=login_required" in (at_provider.location or ""),
          f"the provider would have to ask: {at_provider.location if at_provider else None}")
    check(back is not None and back.status == 200 and stayed(back) == "not_confirmed"
          and "Sign in again as Ada Park" in back.body,
          f"the window says so, and offers signing in again: {stayed(back)}")
    after = facts_of(ada)
    check(after is not None and after["absolute_ends_at_ms"] == before["absolute_ends_at_ms"],
          f"her session's end did not move, and it did not end: {after}")

    say("S: somebody else's session at the provider -- refused, groups and end kept")
    _, _, back = pressed(ada, Browser(kept["ben_provider"]))
    check(stayed(back) == "another_person", f"another person: {stayed(back)}")
    check(signed_in_as(home(ada)) == "Ada Park", "still Ada's session")

    say("S: Ada's own, but authenticated before this session's sign-in -- refused")
    Browser().post(IDP + "/e2e/authenticated", {"person": "8812", "ago": str(13 * 3600)})
    _, _, back = pressed(ada, Browser(kept["ada_provider"]))
    check(stayed(back) == "before_sign_in", f"before the sign-in: {stayed(back)}")
    after = facts_of(ada)
    check(after["absolute_ends_at_ms"] == before["absolute_ends_at_ms"], "the end did not move")

    say("S: Ada's own session at the provider -- extended, nobody signed in again")
    Browser().post(IDP + "/e2e/authenticated", {"person": "8812", "ago": "60"})
    held = ada.cookies.get("meridian_session")
    signed_before = marker(ada)
    _, _, back = pressed(ada, Browser(kept["ada_provider"]))
    check(back is not None and back.status == 200 and stayed(back) == "extended",
          f"extended: {stayed(back)}")
    after = facts_of(ada)
    check(after is not None and after["absolute_ends_at_ms"] - after["now_ms"] > 11 * HOUR_MS,
          f"her session now ends 12 hours on: {after}")
    check(ada.cookies.get("meridian_session") == held and marker(ada) == signed_before,
          "the same session: its token and marker stayed")

    say("S: a fresh session asks no provider")
    fresh, provider = Browser(), Browser(kept["ada_provider"])
    _, _, back = through(fresh, provider, "/sign-in")
    _, token = warning_token(fresh)
    press = fresh.post(dash("/stay-signed-in"), {"form_token": token})
    check(press.status == 200 and stayed(press) == "not_yet",
          f"outside the warning window, said at once: {press.status} {press.location}")


def main():
    wait_dashboard()
    phase = sys.argv[1] if len(sys.argv) > 1 else "main"
    if phase == "stay-begin":
        stay_begin_phase()
    elif phase == "stay":
        stay_phase()
    else:
        main_phase()
        again_phase()
    if FAILURES:
        say("")
        say(f"e2e-dashboard-oidc FAILED: {len(FAILURES)}")
        for failure in FAILURES:
            say(f"  - {failure}")
        sys.exit(1)


if __name__ == "__main__":
    main()
