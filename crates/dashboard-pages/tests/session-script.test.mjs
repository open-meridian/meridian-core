// The dashboard's own page script for the session (src/web/session.js), run
// against a stand-in page: its document, its clock and timers, and the answers
// its requests get. `make session-script` runs it (node --test).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const SOURCE = readFileSync(new URL("../src/web/session.js", import.meta.url), "utf8");
const MINUTE = 60000;
const START = 1_790_380_800_000;

/// An answer as fetch resolves it.
function answer(status, body, headers = {}) {
  const named = Object.fromEntries(Object.entries(headers).map(([k, v]) => [k.toLowerCase(), v]));
  return {
    status,
    ok: status >= 200 && status < 300,
    headers: { get: (name) => named[name.toLowerCase()] ?? null },
    json: () => Promise.resolve(body),
  };
}

/// The session's facts as the touch route answers them, ending `idleIn` and
/// `absoluteIn` from `now`.
function facts(now, idleIn, absoluteIn) {
  return {
    again_in_ms: 5 * MINUTE,
    idle_ends_at_ms: now + idleIn,
    absolute_ends_at_ms: now + absoluteIn,
    now_ms: now,
    extends: true,
    name: "Ada Park",
    outcome: null,
  };
}

/// A page with the script loaded: `respond(path, method, now)` answers each
/// request (a value, or a thrown error for a network failure). `stayedPage`
/// is the outcome the window a provider was asked in shows, if it is that
/// window's page.
function page({ warningPage = false, stayedPage = null, at = "/", respond }) {
  let now = START;
  let nextId = 1;
  const timers = new Map();
  const sent = [];
  const went = [];
  const listeners = {};
  const opened = [];
  const submitted = [];
  const posted = [];
  const channels = [];
  let closed = false;
  const element = (tag) => {
    const el = {
      tag,
      hidden: false,
      className: "",
      children: [],
      _text: "",
      innerHTML: "",
      setAttribute() {},
      appendChild(child) { this.children.push(child); },
      removeChild(child) { this.children = this.children.filter((c) => c !== child); },
      submit() {
        submitted.push({ method: this.method, action: this.action, target: this.target,
          fields: Object.fromEntries(this.children.map((c) => [c.name, c.value])) });
      },
      // The overlay's button, once it is drawn.
      querySelector(sel) {
        if (sel === "[data-stay]" && this.innerHTML.includes("data-stay")) return (this.button ||= {});
        return null;
      },
    };
    Object.defineProperty(el, "textContent", {
      get() { return el._text; },
      set(text) {
        el._text = String(text);
        el.innerHTML = el._text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
      },
    });
    return el;
  };
  const minutes = element("span");
  const warning = { querySelector: (sel) => (sel === "[data-session-minutes]" ? minutes : null) };
  const document = {
    visibilityState: "visible",
    head: element("head"),
    body: element("body"),
    createElement: element,
    querySelector(sel) {
      if (sel.includes('input[name="form_token"]')) return { value: "FORM" };
      if (sel === "[data-session-warning]") return warningPage ? warning : null;
      if (sel === "[data-session-stayed]") return stayedPage ? { getAttribute: () => stayedPage } : null;
      return null;
    },
    addEventListener(type, fn) { (listeners[type] ||= []).push(fn); },
  };
  // As a browser runs them: a delay past 2^31-1 ms runs at once.
  const later = (fn, ms, every) => {
    const id = nextId++;
    const delay = ms > 2147483647 ? 0 : Math.max(0, ms || 0);
    timers.set(id, { at: now + delay, fn, every: every > 2147483647 ? 1 : every });
    return id;
  };
  const context = {
    document,
    Date: { now: () => now },
    Math,
    Number,
    String,
    Object,
    JSON,
    URLSearchParams,
    Promise,
    setTimeout: (fn, ms) => later(fn, ms, 0),
    setInterval: (fn, ms) => later(fn, ms, ms),
    clearTimeout: (id) => timers.delete(id),
    clearInterval: (id) => timers.delete(id),
    location: {
      pathname: at.split(/[?#]/)[0],
      search: at.includes("?") ? "?" + at.split("?")[1].split("#")[0] : "",
      hash: at.includes("#") ? "#" + at.split("#")[1] : "",
      assign: (to) => went.push(to),
      replace: (to) => went.push(to),
    },
    BroadcastChannel: class {
      constructor() { channels.push(this); }
      postMessage(message) { posted.push(message); }
    },
    encodeURIComponent,
    open(url, name, features) { opened.push({ url, name, features }); return {}; },
    close() { closed = true; },
    fetch(path, init = {}) {
      const method = init.method || "GET";
      sent.push({ path, method, at: now });
      try {
        return Promise.resolve(respond(path, method, now));
      } catch (failed) {
        return Promise.reject(failed);
      }
    },
  };
  context.window = context;
  const settle = async () => {
    for (let i = 0; i < 10; i++) await new Promise((resolve) => setImmediate(resolve));
  };
  vm.runInNewContext(SOURCE, context);
  return {
    sent,
    went,
    opened,
    submitted,
    posted,
    closed: () => closed,
    settle,
    /// The overlay, as the person sees it.
    overlay: () => document.body.children.find((el) => el.className === "session-warning"),
    /// A message from another of the origin's pages.
    async hear(message) {
      channels.forEach((channel) => channel.onmessage && channel.onmessage({ data: message }));
      await settle();
    },
    now: () => now,
    touches: () => sent.filter((r) => r.path === "/.meridian/touch").length,
    /// The clock moved on by `ms`, every timer due on the way run in turn.
    async advance(ms) {
      const until = now + ms;
      await settle();
      for (;;) {
        let due = null;
        for (const [id, timer] of timers) {
          if (timer.at <= until && (!due || timer.at < due[1].at)) due = [id, timer];
        }
        if (!due) break;
        const [id, timer] = due;
        now = Math.max(now, timer.at);
        if (timer.every) timer.at = now + timer.every;
        else timers.delete(id);
        timer.fn();
        await settle();
      }
      now = until;
      await settle();
    },
    hide() {
      document.visibilityState = "hidden";
      (listeners.visibilitychange || []).forEach((fn) => fn());
    },
    show() {
      document.visibilityState = "visible";
      (listeners.visibilitychange || []).forEach((fn) => fn());
    },
  };
}

test("the_warning_page_sends_no_touch_until_the_press", async () => {
  const shown = page({
    warningPage: true,
    respond: (path, method, now) => answer(200, facts(now, 2 * MINUTE, 6 * 60 * MINUTE)),
  });
  await shown.settle();
  shown.hide();
  shown.show();
  await shown.advance(10 * MINUTE);
  assert.equal(shown.touches(), 0, "the warning page touched the session on its own");
});

test("a_page_past_its_cached_end_asks_the_server_before_going_to_sign_in", async () => {
  let first = true;
  const shown = page({
    respond: (path, method, now) => {
      if (path === "/.meridian/touch") {
        const body = first ? facts(now, 3 * MINUTE, 6 * 60 * MINUTE) : facts(now, 30 * MINUTE, 6 * 60 * MINUTE);
        first = false;
        return answer(200, body);
      }
      // Used meanwhile in another origin's page: the server says it is live.
      return answer(200, { idle_ends_at_ms: now + 25 * MINUTE, absolute_ends_at_ms: now + 6 * 60 * MINUTE, now_ms: now });
    },
  });
  await shown.settle();
  shown.hide();
  await shown.advance(10 * MINUTE);
  assert.deepEqual(shown.went, [], "sent to sign-in while the session was live");
});

test("a_page_whose_session_the_server_says_has_ended_goes_to_sign_in", async () => {
  let first = true;
  const shown = page({
    respond: (path, method, now) => {
      if (path === "/.meridian/touch" && first) {
        first = false;
        return answer(200, facts(now, 3 * MINUTE, 6 * 60 * MINUTE));
      }
      return answer(401, { error: "not signed in" }, { "Meridian-Session-Ended": "true" });
    },
  });
  await shown.settle();
  shown.hide();
  await shown.advance(10 * MINUTE);
  assert.ok(shown.went.length > 0, "never sent to sign-in");
  assert.ok(shown.went.every((to) => to === "/sign-in"), String(shown.went));
});

// The access spec, "Where a sign-in lands": the sign-in returns to the page
// it was on, so the page says which it was.
test("a_page_sent_to_sign_in_says_which_page_it_was", async () => {
  let first = true;
  const shown = page({
    at: "/admin?tab=plugins#access",
    respond: (path, method, now) => {
      if (path === "/.meridian/touch" && first) {
        first = false;
        return answer(200, facts(now, 3 * MINUTE, 6 * 60 * MINUTE));
      }
      return answer(401, { error: "not signed in" }, { "Meridian-Session-Ended": "true" });
    },
  });
  await shown.settle();
  shown.hide();
  await shown.advance(10 * MINUTE);
  assert.ok(shown.went.length > 0, "never sent to sign-in");
  assert.ok(
    shown.went.every((to) => to === "/sign-in?return_to=%2Fadmin%3Ftab%3Dplugins%23access"),
    String(shown.went),
  );
});

for (const [name, what, fail] of [
  ["a_touch_refused_with_a_retry_after_is_sent_again", "a 503 with Retry-After", () => answer(503, {}, { "Retry-After": "5" })],
  ["a_touch_refused_without_a_retry_after_is_sent_again", "a 503 without Retry-After", () => answer(503, {})],
  ["a_touch_an_older_release_does_not_know_is_sent_again", "a 404", () => answer(404, {})],
  ["a_touch_lost_to_the_network_is_sent_again", "a network error", () => { throw new TypeError("network"); }],
]) {
  test(name, async () => {
    let failing = 2;
    const shown = page({
      respond: (path, method, now) => {
        if (path === "/.meridian/touch" && failing > 0) {
          failing -= 1;
          return fail();
        }
        return answer(200, facts(now, 30 * MINUTE, 6 * 60 * MINUTE));
      },
    });
    await shown.settle();
    assert.equal(shown.touches(), 1);
    await shown.advance(6 * MINUTE);
    assert.ok(shown.touches() >= 2, `no touch after ${what}`);
    await shown.advance(6 * MINUTE);
    assert.ok(shown.touches() >= 3, `the touches stopped after ${what}`);
    await shown.advance(6 * MINUTE);
    const after = shown.touches();
    await shown.advance(6 * MINUTE);
    assert.ok(shown.touches() > after, "the touches stopped once answered");
  });
}

// ── Through a provider: the press asks it in a window of its own ───────────

/// Facts five minutes from the 12 hours, on a deployment that asks a
/// provider.
function throughProvider(now) {
  return { ...facts(now, 30 * MINUTE, 5 * MINUTE), extends_in_window: true };
}

test("on_a_provider_stay_signed_in_opens_a_small_window_and_posts_the_press_into_it", async () => {
  const shown = page({ respond: (path, method, now) => answer(200, throughProvider(now)) });
  await shown.settle();
  const box = shown.overlay();
  assert.ok(box && !box.hidden, "no warning drawn");
  assert.ok(box.innerHTML.includes("Stay signed in"), box.innerHTML);
  box.button.onclick();
  await shown.settle();
  assert.deepEqual(shown.opened.map((w) => w.name), ["meridian-stay-signed-in"]);
  assert.ok(shown.opened[0].features.includes("popup"), shown.opened[0].features);
  assert.deepEqual(shown.submitted, [{ method: "post", action: "/stay-signed-in",
    target: "meridian-stay-signed-in", fields: { form_token: "FORM" } }]);
  assert.ok(!shown.sent.some((r) => r.path === "/stay-signed-in"), "a script pressed for the window");
});

test("the_providers_window_tells_the_origins_pages_what_came_of_it_and_closes", async () => {
  const shown = page({
    stayedPage: "extended",
    respond: (path, method, now) => answer(200, facts(now, 30 * MINUTE, 12 * 60 * MINUTE)),
  });
  await shown.settle();
  assert.deepEqual(shown.sent.map((r) => [r.method, r.path]), [["GET", "/session"]], "it touched");
  assert.equal(shown.posted.length, 1);
  assert.equal(shown.posted[0].stayed, "extended");
  assert.equal(shown.posted[0].facts.absolute_ends_at_ms, START + 12 * 60 * MINUTE);
  assert.ok(shown.closed(), "the window stayed open");
});

test("a_refusal_from_the_providers_window_offers_signing_in_again", async () => {
  const shown = page({ respond: (path, method, now) => answer(200, throughProvider(now)) });
  await shown.settle();
  await shown.hear({ facts: throughProvider(shown.now()), stayed: "not_confirmed" });
  const box = shown.overlay();
  assert.ok(box.innerHTML.includes("The directory did not confirm you."), box.innerHTML);
  assert.ok(box.innerHTML.includes("Sign in again as Ada Park"), box.innerHTML);
  assert.ok(!box.innerHTML.includes("data-stay"), box.innerHTML);
  assert.deepEqual(shown.went, [], "a refusal ended nothing");
});

test("a_refusal_is_said_for_the_end_it_was_refused_at_not_for_the_next_session", async () => {
  // Five minutes from the 12 hours, until another tab signs in again.
  let end = START + 5 * MINUTE;
  const shown = page({
    respond: (path, method, now) =>
      answer(200, { ...facts(now, 30 * MINUTE, end - now), extends_in_window: true }),
  });
  await shown.settle();
  await shown.hear({ facts: throughProvider(shown.now()), stayed: "not_confirmed" });
  assert.ok(!shown.overlay().innerHTML.includes("data-stay"), shown.overlay().innerHTML);
  // Signed in again in another tab: the same cookie, a new session's end.
  end = shown.now() + 12 * 60 * MINUTE;
  await shown.advance(12 * 60 * MINUTE - 10 * MINUTE);
  const box = shown.overlay();
  assert.ok(box && !box.hidden, "no warning drawn before the new end");
  assert.ok(box.innerHTML.includes("data-stay"), box.innerHTML);
  assert.ok(!box.innerHTML.includes("did not confirm"), box.innerHTML);
});

test("a_warning_page_says_what_the_providers_window_came_to", async () => {
  const shown = page({
    warningPage: true,
    respond: (path, method, now) => answer(200, throughProvider(now)),
  });
  await shown.settle();
  await shown.hear({ stayed: "another_person" });
  assert.deepEqual(shown.went, ["/session/warning?said=another_person"]);
});

// ── Sessions until sign-out, in a development deployment ─────────────────────
// Decisions/015, amended 2026-12-10: both ends 400 days away, far past what a
// browser's timer holds.

test("an_end_400_days_away_draws_no_warning_and_sends_nobody_to_sign_in", async () => {
  const DAY = 24 * 60 * MINUTE;
  for (const warningPage of [false, true]) {
    const shown = page({
      warningPage,
      respond: (path, method, now) => answer(200, facts(now, 400 * DAY, 400 * DAY)),
    });
    await shown.settle();
    await shown.advance(6 * 60 * MINUTE);
    assert.deepEqual(shown.went, [], "sent to sign-in with 400 days to go");
    const overlay = shown.overlay();
    assert.ok(!overlay || overlay.hidden, "a warning drawn with 400 days to go");
    if (!warningPage) assert.ok(shown.touches() >= 72, `the touches stopped: ${shown.touches()}`);
  }
});

