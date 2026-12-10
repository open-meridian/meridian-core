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
/// request (a value, or a thrown error for a network failure).
function page({ warningPage = false, respond }) {
  let now = START;
  let nextId = 1;
  const timers = new Map();
  const sent = [];
  const went = [];
  const listeners = {};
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
      querySelector() { return null; },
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
      return null;
    },
    addEventListener(type, fn) { (listeners[type] ||= []).push(fn); },
  };
  const later = (fn, ms, every) => {
    const id = nextId++;
    timers.set(id, { at: now + Math.max(0, ms || 0), fn, every });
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
    location: { assign: (to) => went.push(to), replace: (to) => went.push(to) },
    BroadcastChannel: class { postMessage() {} },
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
    settle,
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
