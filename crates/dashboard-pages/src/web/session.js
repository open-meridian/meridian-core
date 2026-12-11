
/* The session, for a dashboard page with a signed-in viewer: a visible page
   says so, the person is warned before the nearer end and offered "Stay
   signed in", and an ended session goes to sign-in. One warning per tab, the
   tabs kept in step by a BroadcastChannel; none in a tab while the warning
   page is open on this origin. The warning page itself never says the person
   is there: only its press does, so it reads the session's facts instead. A
   page goes to sign-in only on the server's word, never on its own clock; a
   touch that fails is sent again, at the server's Retry-After or the last
   interval. Through a provider, "Stay signed in" asks it in a small window
   of its own, never a hidden frame; that window's page tells this origin's
   pages what came of it, and closes. */
(function () {
  "use strict";
  var WINDOW = "meridian-stay-signed-in", WINDOW_FEATURES = "popup,width=520,height=640";
  var SAID = {
    past_cap: "A session can be extended for up to 7 days after you sign in. Sign in again to continue.",
    sign_in_again: "Sign in again to continue.",
    unreachable: "The directory could not be checked just now.",
    not_confirmed: "The directory did not confirm you. Sign in again to continue.",
    another_person: "The directory did not confirm you. Sign in again to continue.",
    before_sign_in: "The directory did not confirm you. Sign in again to continue."
  };
  var stayed = document.querySelector("[data-session-stayed]");
  if (stayed) { tell(stayed.getAttribute("data-session-stayed")); return; }
  // The window the provider was asked in: tell the origin's pages what came
  // of it, with the session's facts now, and close. A window this script
  // did not open stays, and says it.
  function tell(outcome) {
    var channel = window.BroadcastChannel ? new BroadcastChannel("meridian-session") : null;
    function told(facts) {
      if (channel) channel.postMessage(facts ? { facts: facts, stayed: outcome } : { stayed: outcome });
      window.close();
    }
    if (!window.fetch) { told(null); return; }
    fetch("/session", { credentials: "same-origin", cache: "no-store" })
      .then(function (response) { return response.ok ? response.json() : null; })
      .then(told, function () { told(null); });
  }
  // Open the small window the provider is asked in, from the person's own
  // press: a blocked one leaves the form's target to open a tab instead.
  function openWindow() { return window.open("", WINDOW, WINDOW_FEATURES); }
  var windowed = document.querySelector("form[data-session-window]");
  if (windowed) windowed.addEventListener("submit", openWindow);
  var token = document.querySelector(
    'form[action="/sign-out"] input[name="form_token"], [data-session-warning] input[name="form_token"]');
  if (!token || !window.fetch) return;
  var TOUCH = "/.meridian/touch", STAY = "/stay-signed-in", FACTS = "/session";
  var ABSOLUTE_AHEAD = 10 * 60000, IDLE_AHEAD = 2 * 60000, PAGE_HEARD_FOR = 15000;
  var ASK_AGAIN = 5000, PAGE_READS_EVERY = 60000;
  var page = document.querySelector("[data-session-warning]");
  var channel = window.BroadcastChannel ? new BroadcastChannel("meridian-session") : null;
  var facts = null, skew = 0, again = null, pageHeard = 0, said = "", refused = false;
  var interval = 300000, asking = false, askedAt = 0;

  function serverNow() { return Date.now() + skew; }
  // To sign in, saying which page this was, so the sign-in returns to it
  // (the dashboard checks that it is one of its own).
  function ended() {
    var here = window.location.pathname + window.location.search + window.location.hash;
    window.location.assign(here && here !== "/" ? "/sign-in?return_to=" + encodeURIComponent(here) : "/sign-in");
  }
  function endedSaid(response) {
    return response.status === 401 && response.headers.get("Meridian-Session-Ended");
  }
  function heard(next, share) {
    if (!next || typeof next.absolute_ends_at_ms !== "number") return;
    // The facts route says only the ends and the time: what else is known
    // stays.
    if (facts) for (var name in facts) if (!(name in next)) next[name] = facts[name];
    // A refusal, and what was said of it, belong to the end it was pressed
    // at: an end that moved is an extension or another session.
    if (facts && next.absolute_ends_at_ms !== facts.absolute_ends_at_ms) { refused = false; said = ""; }
    facts = next;
    skew = next.now_ms - Date.now();
    if (share && channel) channel.postMessage({ facts: next });
    draw();
  }
  function answered(response) {
    if (endedSaid(response)) { ended(); return null; }
    if (!response.ok) return null;
    return response.json();
  }
  function later(ms) { clearTimeout(again); again = setTimeout(touch, ms); }
  // The server's Retry-After, within the last interval; else the interval.
  function retryIn(response) {
    var after = Number(response.headers.get("Retry-After"));
    return after > 0 ? Math.min(after * 1000, interval) : interval;
  }
  function touch() {
    if (page) { ask(); return; }
    if (document.visibilityState !== "visible") return;
    fetch(TOUCH, { method: "POST", credentials: "same-origin", cache: "no-store" })
      .then(function (response) {
        if (endedSaid(response)) { ended(); return; }
        if (!response.ok) { later(retryIn(response)); return; }
        return response.json().then(function (body) {
          heard(body, true);
          interval = Math.min(body.again_in_ms || 300000, 300000);
          later(interval);
        });
      })
      .catch(function () { later(interval); });
  }
  // Read the session's facts without touching it: whether it has ended is
  // the server's to say.
  function ask() {
    if (asking || Date.now() - askedAt < ASK_AGAIN) return;
    asking = true;
    askedAt = Date.now();
    fetch(FACTS, { credentials: "same-origin", cache: "no-store" })
      .then(function (response) {
        asking = false;
        if (endedSaid(response)) { ended(); return; }
        if (!response.ok) return;
        return response.json().then(function (body) { heard(body, true); });
      })
      .catch(function () { asking = false; });
  }
  // Which end is near, if one is: the absolute end 10 minutes ahead, the
  // idle end 2 minutes ahead.
  function near() {
    if (!facts) return null;
    var now = serverNow();
    if (now >= facts.absolute_ends_at_ms - ABSOLUTE_AHEAD && facts.absolute_ends_at_ms <= facts.idle_ends_at_ms)
      return { absolute: true, at: facts.absolute_ends_at_ms };
    if (now >= facts.idle_ends_at_ms - IDLE_AHEAD) return { absolute: false, at: facts.idle_ends_at_ms };
    if (now >= facts.absolute_ends_at_ms - ABSOLUTE_AHEAD) return { absolute: true, at: facts.absolute_ends_at_ms };
    return null;
  }
  function minutes(at) { return Math.max(1, Math.ceil((at - serverNow()) / 60000)); }

  var box = null;
  function overlay() {
    if (box) return box;
    var style = document.createElement("style");
    style.textContent =
      ".session-warning{position:fixed;z-index:60;right:1rem;bottom:1rem;left:auto;max-width:min(26rem,calc(100vw - 2rem));" +
      "display:flex;flex-wrap:wrap;align-items:center;gap:.5rem .75rem;padding:.75rem 1rem;border-radius:var(--radius-lg,10px);" +
      "background:var(--card,#fff);color:var(--ink,#111);border:1px solid var(--warn-ink,#8a5a00);" +
      "box-shadow:0 6px 24px rgba(0,0,0,.18);font-size:.93rem}" +
      ".session-warning p{margin:0;flex:1 1 12rem}.session-warning button,.session-warning a{margin:0;white-space:nowrap}" +
      "@media (max-width:30rem){.session-warning{left:1rem;right:1rem;max-width:none}}";
    document.head.appendChild(style);
    box = document.createElement("div");
    box.className = "session-warning";
    box.setAttribute("role", "status");
    box.setAttribute("aria-live", "polite");
    box.hidden = true;
    document.body.appendChild(box);
    return box;
  }
  function draw() {
    if (page) {
      var span = page.querySelector("[data-session-minutes]");
      var end = facts && Math.min(facts.absolute_ends_at_ms, facts.idle_ends_at_ms);
      if (span && end) span.textContent = String(minutes(end));
      if (!facts || serverNow() > end || Date.now() - askedAt >= PAGE_READS_EVERY) ask();
      return;
    }
    var end = near();
    if (!end || Date.now() - pageHeard < PAGE_HEARD_FOR) { if (box) box.hidden = true; return; }
    if (serverNow() > end.at) { ask(); return; }
    var el = overlay();
    var offer = !end.absolute || (facts.extends && !refused)
      ? '<button type="button" class="primary" data-stay>Stay signed in</button>'
      : '<a class="button primary" href="/sign-in">Sign in again as ' + escapeText(facts.name || "you") + "</a>";
    var text = "Your session ends in " + minutes(end.at) + " minute" + (minutes(end.at) === 1 ? "" : "s") + ".";
    var html = "<p>" + text + (said ? " " + escapeText(said) : "") + "</p>" + offer;
    if (el.innerHTML !== html) el.innerHTML = html;
    el.hidden = false;
    var button = el.querySelector("[data-stay]");
    if (button) button.onclick = function () { stay(end.absolute); };
  }
  function escapeText(text) {
    var span = document.createElement("span");
    span.textContent = text;
    return span.innerHTML;
  }
  function stay(absolute) {
    if (!absolute) { touch(); return; }
    if (facts.extends_in_window) { askInWindow(); return; }
    var body = new URLSearchParams();
    body.set("form_token", token.value);
    fetch(STAY, { method: "POST", credentials: "same-origin", cache: "no-store", body: body })
      .then(answered)
      .then(function (answer) {
        if (!answer) return;
        said = SAID[answer.outcome] || "";
        heard(answer, true);
      })
      .catch(function () {});
  }
  // The press posted into the small window, where the provider is asked.
  function askInWindow() {
    var form = document.createElement("form");
    form.method = "post";
    form.action = STAY;
    form.target = openWindow() ? WINDOW : "_blank";
    form.hidden = true;
    var input = document.createElement("input");
    input.type = "hidden";
    input.name = "form_token";
    input.value = token.value;
    form.appendChild(input);
    document.body.appendChild(form);
    form.submit();
    document.body.removeChild(form);
  }

  if (channel) {
    channel.onmessage = function (event) {
      var message = event.data || {};
      if (message.facts) { said = ""; heard(message.facts, false); }
      if (message.stayed) {
        // What the provider's window came to. The warning page says it as
        // its own press would have.
        if (page) { window.location.replace("/session/warning?said=" + encodeURIComponent(message.stayed)); return; }
        refused = message.stayed !== "extended" && message.stayed !== "not_yet";
        said = SAID[message.stayed] || "";
        draw();
      }
      if (message.warningPage) { pageHeard = Date.now(); draw(); }
    };
  }
  document.addEventListener("visibilitychange", function () {
    if (document.visibilityState === "visible") touch();
  });
  setInterval(function () {
    if (page && channel) channel.postMessage({ warningPage: true });
    draw();
  }, 5000);
  if (page && channel) channel.postMessage({ warningPage: true });
  touch();
})();
