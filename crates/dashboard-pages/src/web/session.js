
/* The session, for a dashboard page with a signed-in viewer: a visible page
   says so, the person is warned before the nearer end and offered "Stay
   signed in", and an ended session goes to sign-in. One warning per tab, the
   tabs kept in step by a BroadcastChannel; none in a tab while the warning
   page is open on this origin. */
(function () {
  "use strict";
  var token = document.querySelector(
    'form[action="/sign-out"] input[name="form_token"], [data-session-warning] input[name="form_token"]');
  if (!token || !window.fetch) return;
  var TOUCH = "/.meridian/touch", STAY = "/stay-signed-in", WARNING = "/session/warning";
  var ABSOLUTE_AHEAD = 10 * 60000, IDLE_AHEAD = 2 * 60000, PAGE_HEARD_FOR = 15000;
  var page = document.querySelector("[data-session-warning]");
  var channel = window.BroadcastChannel ? new BroadcastChannel("meridian-session") : null;
  var facts = null, skew = 0, again = null, pageHeard = 0, said = "";

  function serverNow() { return Date.now() + skew; }
  function ended() { window.location.assign("/sign-in"); }
  function heard(next, share) {
    if (!next || typeof next.absolute_ends_at_ms !== "number") return;
    facts = next;
    skew = next.now_ms - Date.now();
    if (share && channel) channel.postMessage({ facts: next });
    draw();
  }
  function answered(response) {
    if (response.status === 401 && response.headers.get("Meridian-Session-Ended")) { ended(); return null; }
    if (!response.ok) return null;
    return response.json();
  }
  function touch() {
    if (document.visibilityState !== "visible") return;
    fetch(TOUCH, { method: "POST", credentials: "same-origin", cache: "no-store" })
      .then(answered)
      .then(function (body) {
        if (!body) return;
        heard(body, true);
        clearTimeout(again);
        again = setTimeout(touch, Math.min(body.again_in_ms || 300000, 300000));
      })
      .catch(function () {});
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
      return;
    }
    var end = near();
    if (!end || Date.now() - pageHeard < PAGE_HEARD_FOR) { if (box) box.hidden = true; return; }
    if (serverNow() > end.at) { ended(); return; }
    var el = overlay();
    var offer = !end.absolute || facts.extends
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
    var body = new URLSearchParams();
    body.set("form_token", token.value);
    fetch(STAY, { method: "POST", credentials: "same-origin", cache: "no-store", body: body })
      .then(answered)
      .then(function (answer) {
        if (!answer) return;
        said = {
          past_cap: "Sign in again to continue.",
          sign_in_again: "Sign in again to continue.",
          unreachable: "The directory could not be checked just now."
        }[answer.outcome] || "";
        heard(answer, true);
      })
      .catch(function () {});
  }

  if (channel) {
    channel.onmessage = function (event) {
      var message = event.data || {};
      if (message.facts) { said = ""; heard(message.facts, false); }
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
