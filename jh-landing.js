/* jh-reskin-skip
 * The landing page (Khalid, 2026-11-29): "replace justhodl.ai landing page with a black blank page that says justhodl.ai
 * in shiny gold. and a facebook, google, login ... i dont wanna get locked out of it".
 *
 * Loaded in the <head> of index.html. When a sign-in is held in this browser it does nothing and the command desk is the
 * page it always was. When none is held it puts the class jh-landing-on on <html> (jh-landing.css then shows a black page
 * and hides the rest) and offers the ways in:
 *   Google, Facebook, an e-mail with its password, a sign-in link sent by e-mail, and a link to set a new password.
 * Every one of them works through the site's own sign-in code when it has loaded, and straight against the sign-in
 * service when it has not, so a blocked script cannot lock anyone out.  No address, name or password is written here:
 * who somebody is, is told by the account they sign in to.
 */
(function (root, factory) {
  var api = factory(root);
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.JHLanding = api;
})(typeof window !== "undefined" ? window : globalThis, function (win) {
  "use strict";
  var KEY = /^sb-[a-z0-9]+-auth-token$/;
  var RECOVER = "jh-landing-new-password";

  // ---------------------------------------------------------------- pure
  function heldSession(storage) {
    try {
      for (var i = 0; i < storage.length; i++) {
        var k = storage.key(i);
        if (!KEY.test(k)) continue;
        var v = JSON.parse(storage.getItem(k) || "null");
        var s = v && (v.currentSession || v);
        if (s && s.access_token && s.refresh_token) return s;
      }
    } catch (e) { /* storage refused: nobody is held */ }
    return null;
  }

  function fromHash(hash, now) {
    var p = new URLSearchParams(String(hash || "").replace(/^#/, ""));
    if (p.get("error_description")) return { error: p.get("error_description") };
    if (!p.get("access_token") || !p.get("refresh_token")) return null;
    var life = +p.get("expires_in") || 3600;
    return {
      access_token: p.get("access_token"), refresh_token: p.get("refresh_token"), token_type: p.get("token_type") || "bearer",
      expires_in: life, expires_at: +p.get("expires_at") || Math.floor((now || Date.now()) / 1000) + life, type: p.get("type") || null
    };
  }

  function returning(loc) {
    var h = String((loc && loc.hash) || ""), q = String((loc && loc.search) || "");
    if (/(^|[#&])type=recovery(&|$)/.test(h)) return "recovery";
    if (/(^|[#&])(access_token|error_description)=/.test(h) || /[?&]code=/.test(q)) return "return";
    return null;
  }

  function storageKey(url) {
    var m = /^https:\/\/([a-z0-9]+)\./.exec(String(url || ""));
    return m ? "sb-" + m[1] + "-auth-token" : null;
  }

  function config(w) {
    var c = (w && w.JUSTHODL_AUTH_CONFIG) || {};
    return { url: String(c.supabaseUrl || "").replace(/\/+$/, ""), key: String(c.supabaseAnonKey || "") };
  }

  function plain(message) {
    var m = String(message || "").trim();
    if (/invalid login credentials/i.test(m)) return "That e-mail and password do not match an account.";
    if (/email not confirmed/i.test(m)) return "That e-mail has not been confirmed yet: open the link that was sent to it.";
    if (/rate limit|too many/i.test(m)) return "Too many tries just now. Wait a minute, or use another way in.";
    if (/provider is not enabled|unsupported provider/i.test(m)) return "That way in is not switched on yet. Use another one.";
    if (/failed to fetch|networkerror|load failed/i.test(m)) return "The sign-in service did not answer. Try again, or use another way in.";
    return m || "That did not work. Try again, or use another way in.";
  }

  var api = { heldSession: heldSession, fromHash: fromHash, returning: returning, storageKey: storageKey, config: config, plain: plain };
  if (!win || !win.document) return api;

  // ---------------------------------------------------------------- the page
  var doc = win.document, html = doc.documentElement, hashAtStart = String(win.location.hash || "");
  var arrived = returning(win.location), title = null, built = false, busy = false;
  try { if (arrived === "recovery") win.sessionStorage.setItem(RECOVER, "1"); } catch (e) { /* no session storage */ }

  function wantsNewPassword() { try { return win.sessionStorage.getItem(RECOVER) === "1"; } catch (e) { return false; } }
  function el(id) { return doc.getElementById(id); }
  var pending = null;
  function say(text, bad) {
    var s = el("jl-say");
    if (!s) { pending = [text, bad]; return; }                           // said before the page was drawn: shown when it is
    s.textContent = text || ""; s.className = "jl-say" + (bad ? " bad" : "");
  }
  function site() { return win.JustHodlAuth && win.supabase && win.supabase.createClient ? win.JustHodlAuth : null; }
  function home() { return win.location.origin + "/"; }
  // the sign-in service sends people back to justhodl.ai only; on the second address (00s.co) a page there hands them on
  function backTo() { return win.__jhSecond ? win.__jhSecond.back(home()) : home(); }

  function store(session) {
    var k = storageKey(config(win).url);
    if (!k || !session || !session.access_token) return false;
    try { win.localStorage.setItem(k, JSON.stringify(session)); return true; } catch (e) { return false; }
  }

  function ask(path, body, token) {
    var c = config(win);
    if (!c.url || !c.key) return Promise.resolve({ ok: false, body: { message: "The sign-in settings have not loaded yet. Try again in a moment." } });
    var headers = { apikey: c.key, "Content-Type": "application/json" };
    if (token) headers.Authorization = "Bearer " + token;
    return win.fetch(c.url + path, { method: body && body.__put ? "PUT" : (body ? "POST" : "GET"), headers: headers, body: body ? JSON.stringify(body.__put || body) : undefined })
      .then(function (r) { return r.json().catch(function () { return {}; }).then(function (j) { return { ok: r.ok, body: j }; }); })
      .catch(function (e) { return { ok: false, body: { message: String(e && e.message || e) } }; });
  }

  function failed(r) { var b = (r && r.body) || {}; return plain(b.error_description || b.msg || b.message || b.error); }
  function open() { say("Signed in."); win.location.replace(home()); }

  function on() {
    if (!html.classList.contains("jh-landing-on")) { html.classList.add("jh-landing-on"); title = doc.title; doc.title = "justhodl.ai"; }
    build();
  }
  function off() { html.classList.remove("jh-landing-on"); if (title) doc.title = title; }

  function working(yes) {
    busy = yes;
    Array.prototype.forEach.call(doc.querySelectorAll("#jh-landing button"), function (b) { b.disabled = yes; });
  }

  // A way in that is switched off at the sign-in service says so here, rather than sending the visitor to a page of code.
  function ways() {
    ask("/auth/v1/settings").then(function (r) {
      var ext = r.ok && r.body && r.body.external;
      if (!ext) return;
      [["google", "jl-google"], ["facebook", "jl-facebook"]].forEach(function (w) {
        var b = el(w[1]);
        if (b && ext[w[0]] === false && !b.getAttribute("data-off")) { b.setAttribute("data-off", "1"); b.textContent += " · not switched on"; }
      });
    });
  }

  function provider(name) {
    if (busy) return;
    var btn = el(name === "google" ? "jl-google" : "jl-facebook");
    if (btn && btn.getAttribute("data-off")) return say("That way in is not switched on yet. Use another one.", true);
    working(true); say("Opening " + (name === "google" ? "Google" : "Facebook") + "…");
    var s = site(), c = config(win);
    var direct = function () { win.location.assign(c.url + "/auth/v1/authorize?provider=" + name + "&redirect_to=" + encodeURIComponent(backTo())); };
    if (!s) return c.url ? direct() : (working(false), say(plain(""), true));
    (name === "google" ? s.signInWithGoogle() : s.signInWithFacebook()).then(function (r) {
      if (r && r.error) { if (r.error === "auth disabled" && c.url) return direct(); working(false); say(plain(r.error), true); }
    }, function () { direct(); });
  }

  function password(email, pw) {
    if (busy) return;
    if (!email || !pw) return say("Type the e-mail and its password.", true);
    working(true); say("Signing in…");
    var s = site();
    var direct = function () {
      return ask("/auth/v1/token?grant_type=password", { email: email, password: pw }).then(function (r) {
        if (r.ok && store(r.body)) return open();
        working(false); say(failed(r), true);
      });
    };
    if (!s) return direct();
    s.signInWithPassword(email, pw).then(function (r) {
      if (!r || !r.error) return open();
      if (r.error === "auth disabled") return direct();
      working(false); say(plain(r.error), true);
    }, direct);
  }

  function link(email) {
    if (busy) return;
    if (!email) return say("Type the e-mail first; the link is sent to it.", true);
    working(true); say("Sending…");
    ask("/auth/v1/otp?redirect_to=" + encodeURIComponent(backTo()), { email: email, create_user: false }).then(function (r) {
      working(false);
      var sent = r.ok || /signups not allowed/i.test(JSON.stringify(r.body || {}));      // the same words whether or not the address has an account
      say(sent ? "If that e-mail has an account, a sign-in link is on its way. Open it on this device." : failed(r), !sent);
    });
  }

  function reset(email) {
    if (busy) return;
    if (!email) return say("Type the e-mail first; the link to set a password is sent to it.", true);
    working(true); say("Sending…");
    ask("/auth/v1/recover?redirect_to=" + encodeURIComponent(backTo()), { email: email }).then(function (r) {
      working(false);
      say(r.ok ? "If that e-mail has an account, a link to set its password is on its way. Open it on this device." : failed(r), !r.ok);
    });
  }

  function newPassword(pw, again) {
    if (busy) return;
    if (!pw || pw.length < 8) return say("Choose a password of eight characters or more.", true);
    if (pw !== again) return say("The two do not match.", true);
    var held = heldSession(win.localStorage);
    if (!held) return say("The link has run out. Ask for a new one.", true);
    working(true); say("Saving…");
    ask("/auth/v1/user", { __put: { password: pw } }, held.access_token).then(function (r) {
      if (!r.ok) { working(false); return say(failed(r), true); }
      try { win.sessionStorage.removeItem(RECOVER); } catch (e) { /* nothing to clear */ }
      open();
    });
  }

  function build() {
    if (built || !doc.body) return;
    built = true;
    var box = doc.createElement("div");
    box.id = "jh-landing";
    box.setAttribute("role", "main");
    box.innerHTML =
      '<h1 class="jl-name">justhodl.ai</h1>' +
      // 2026-12-02, the owner's words: "This isnt a public website. This a personal website for personal use. Put that on the landing page"
      '<p class="jl-personal" id="jl-personal">This is a personal website for personal use. It is not a public website.</p>' +
      '<div class="jl-ways" id="jl-ways">' +
        '<button class="jl-btn" type="button" id="jl-google">Continue with Google</button>' +
        '<button class="jl-btn" type="button" id="jl-facebook">Continue with Facebook</button>' +
        '<div class="jl-or" aria-hidden="true">or</div>' +
        '<form id="jl-form" novalidate>' +
          '<label class="jl-sr" for="jl-email">E-mail</label>' +
          '<input class="jl-in" id="jl-email" name="email" type="email" autocomplete="username" inputmode="email" placeholder="E-mail" spellcheck="false">' +
          '<label class="jl-sr" for="jl-password">Password</label>' +
          '<input class="jl-in" id="jl-password" name="password" type="password" autocomplete="current-password" placeholder="Password">' +
          '<button class="jl-btn jl-go" type="submit" id="jl-signin">Sign in</button>' +
        '</form>' +
        '<div class="jl-links">' +
          '<button class="jl-link" type="button" id="jl-link">E-mail me a sign-in link</button>' +
          '<button class="jl-link" type="button" id="jl-reset">Set or reset password</button>' +
        '</div>' +
      '</div>' +
      '<form class="jl-ways" id="jl-new" novalidate hidden>' +
        '<label class="jl-sr" for="jl-pw1">New password</label>' +
        '<input class="jl-in" id="jl-pw1" type="password" autocomplete="new-password" placeholder="New password">' +
        '<label class="jl-sr" for="jl-pw2">New password again</label>' +
        '<input class="jl-in" id="jl-pw2" type="password" autocomplete="new-password" placeholder="New password again">' +
        '<button class="jl-btn jl-go" type="submit">Save password and sign in</button>' +
      '</form>' +
      '<p class="jl-say" id="jl-say" role="status" aria-live="polite"></p>';
    doc.body.appendChild(box);
    var mail = function () { return String(el("jl-email").value || "").trim(); };
    el("jl-google").addEventListener("click", function () { provider("google"); });
    el("jl-facebook").addEventListener("click", function () { provider("facebook"); });
    el("jl-form").addEventListener("submit", function (e) { e.preventDefault(); password(mail(), el("jl-password").value); });
    el("jl-link").addEventListener("click", function () { link(mail()); });
    el("jl-reset").addEventListener("click", function () { reset(mail()); });
    el("jl-new").addEventListener("submit", function (e) { e.preventDefault(); newPassword(el("jl-pw1").value, el("jl-pw2").value); });
    if (pending) say(pending[0], pending[1]);
    if (wantsNewPassword() && heldSession(win.localStorage)) choose();
  }

  function choose() {
    on();
    if (!el("jl-ways")) return;
    el("jl-ways").hidden = true; el("jl-new").hidden = false;
    say("Choose the password for this account.");
    try { el("jl-pw1").focus(); } catch (e) { /* not focusable yet */ }
  }

  // Coming back from Google, Facebook or a link in an e-mail: the site's own code takes the sign-in from the address.
  // When that code has not loaded, it is taken here.
  function arrive() {
    var given = fromHash(hashAtStart);
    if (given && given.error) { say(plain(given.error), true); return; }
    say("Signing you in…");
    var tries = 0, timer = win.setInterval(function () {
      tries += 1;
      if (heldSession(win.localStorage)) { win.clearInterval(timer); return wantsNewPassword() ? choose() : open(); }
      var late = tries >= 12, alone = tries >= 4 && !site();
      if (!(late || alone)) return;
      win.clearInterval(timer);
      if (!given) return say("That sign-in did not finish. Try again, or use another way in.", true);
      ask("/auth/v1/user", null, given.access_token).then(function (r) {
        if (!r.ok) return say(failed(r), true);
        given.user = r.body;
        if (!store(given)) return say("This browser would not keep the sign-in. Allow storage for this site and try again.", true);
        return wantsNewPassword() ? choose() : open();
      });
    }, 500);
  }

  function inApp() { try { var d = win.jhDesktop || (win.top !== win && win.top.jhDesktop); return !!(d && typeof d.link === "function"); } catch (e) { return false; } }
  function start() {
    if (inApp()) return;   // the Windows app has no sign-in (2026-12-25): the owner allows a computer once on his phone
    var held = heldSession(win.localStorage);
    // Already let in at the site's door (justhodl-door Worker, 2026-12-23): the desk, whichever way in was used.
    if (win.__jhDoor && !wantsNewPassword() && !arrived) return;
    if (held && !wantsNewPassword() && !arrived) return;                 // signed in: the desk, as always
    on();
    if (arrived) arrive();
    else if (held && wantsNewPassword()) choose();
  }

  // Signing out on the desk brings the landing page back.
  function watch() {
    var s = win.JustHodlAuth;
    if (win.__jhDoor || inApp() || !s || typeof s.onChange !== "function") return;   // the door shows its own page after a sign-out
    s.onChange(function () {
      win.setTimeout(function () {
        var held = heldSession(win.localStorage);
        if (!held && !html.classList.contains("jh-landing-on")) on();
      }, 300);
    });
  }

  try {
    start();
    var ready = function () { if (html.classList.contains("jh-landing-on")) build(); watch(); };
    if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", ready); else ready();
    win.addEventListener("load", function () { if (html.classList.contains("jh-landing-on")) ways(); });      // the settings load at the foot of the page
  } catch (e) {
    off();                                                                // a fault here must never hide the site
  }
  api.on = on; api.off = off;
  return api;
});
