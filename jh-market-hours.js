/* jh-market-hours.js 1.0.0 - Market hours page (market-hours.html): a world clock of 26 exchanges with open or closed now and the
   time to the next open or close, the sessions ahead on one strip (24 hours, longer over a holiday or a weekend), coming holidays and early closes, and each exchange's
   holiday list. Reads /data/market-hours.json (built twice a month from the open-source exchange_calendars rules).
   Bloomberg EXCH / CDR / TZ for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function dur(msLeft) {
    var m = Math.max(0, Math.round(msLeft / 60000)), d = Math.floor(m / 1440), h = Math.floor((m % 1440) / 60), mm = m % 60;
    return (d ? d + "d " : "") + (d || h ? h + "h " : "") + mm + "m";
  }
  function clock(tz, now) {
    try { return new Intl.DateTimeFormat("en-GB", { timeZone: tz, hour: "2-digit", minute: "2-digit", weekday: "short" }).format(now); } catch (e) { return "–"; }
  }
  function dayIn(tz, ms) {
    try { return new Intl.DateTimeFormat("en-CA", { timeZone: tz, year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date(ms)); } catch (e) { return ""; }
  }

  /* where an exchange stands at `now` (ms): open, at lunch, closed; with the next change */
  function status(ex, now) {
    var ss = ex.sessions || [];
    for (var i = 0; i < ss.length; i++) {
      var s = ss[i], o = s[1], c = s[2], bs = s[3], be = s[4];
      if (now < o) return { state: "closed", next: "opens", at: o, early: !!s[5], day: s[0] };
      if (now >= o && now < c) {
        if (bs && be && now >= bs && now < be) return { state: "lunch", next: "reopens", at: be, day: s[0] };
        if (bs && be && now < bs) return { state: "open", next: "lunch", at: bs, close: c, early: !!s[5], day: s[0] };
        return { state: "open", next: "closes", at: c, early: !!s[5], day: s[0] };
      }
    }
    return { state: "closed", next: null, at: null, unknown: true };
  }

  function clockHtml(doc, now) {
    var rows = doc.exchanges || [];
    var h = "<table class='mh-t' data-mh-clock='1'><thead><tr><th class='l'>Exchange</th><th class='l'>City</th><th>Local time</th><th>Now</th><th>Next</th><th>In</th><th>Regular hours (local)</th></tr></thead><tbody>";
    rows.forEach(function (ex) {
      var st = status(ex, now), cls = st.state === "open" ? "up" : (st.state === "lunch" ? "amb" : "mut");
      var nextTxt = st.next ? st.next + (st.early && st.next === "closes" ? " early" : "") : (st.unknown ? "not yet known: its " + (Number(String(ex.known_to || "").slice(0, 4)) + 1) + " calendar isn't in the rules yet" : "–");
      h += "<tr data-mh-ex='" + esc(ex.code) + "' data-mh-state='" + st.state + "'><th class='l'>" + esc(ex.name) + "</th><td class='l'>" + esc(ex.city) + "</td><td>" + esc(clock(ex.tz, new Date(now))) +
        "</td><td><b class='" + cls + "'>" + (st.state === "lunch" ? "lunch break" : st.state) + "</b></td><td>" + esc(nextTxt) + "</td><td>" + (st.at ? dur(st.at - now) : "–") + "</td><td>" + esc(ex.open || "–") + " to " + esc(ex.close || "–") +
        (ex.break ? " <span class='mut'>(break " + esc(ex.break[0]) + " to " + esc(ex.break[1]) + ")</span>" : "") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* how far ahead the strip looks: a day, or as many days as it takes until half of the exchanges trade again (New Year, a weekend) */
  function ahead(doc, now) {
    var rows = doc.exchanges || [], d;
    for (d = 1; d < 5; d++) if (rows.filter(function (ex) { return (ex.sessions || []).some(function (x) { return x[2] > now && x[1] < now + d * 864e5; }); }).length * 2 >= rows.length) break;
    return d;
  }
  /* the next hours from now, one line per exchange, sessions as bars */
  function stripSvg(doc, now, w) {
    w = w || 1000;
    var rows = doc.exchanges || [], L = 170, R = 12, T = 22, RH = 16, H = T + rows.length * RH + 10, days = ahead(doc, now), span = days * 864e5, X = function (t) { return L + (w - L - R) * (t - now) / span; };
    var s = "<svg class='mh-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='sessions over the next " + days * 24 + " hours'>";
    for (var hh = 0; hh <= days * 24; hh += days * 3) {
      var x = X(now + hh * 3600000);
      s += "<line x1='" + x.toFixed(1) + "' x2='" + x.toFixed(1) + "' y1='" + (T - 4) + "' y2='" + (H - 6) + "' stroke='#1f232c'/><text x='" + x.toFixed(1) + "' y='" + (T - 8) + "' text-anchor='middle' class='ax'>" + (hh ? "+" + hh + "h" : "now") + "</text>";
    }
    rows.forEach(function (ex, i) {
      var y = T + i * RH;
      s += "<text x='" + (L - 8) + "' y='" + (y + 11) + "' text-anchor='end' class='ax'>" + esc(ex.city) + "</text>";
      (ex.sessions || []).forEach(function (ss) {
        var segs = ss[3] && ss[4] ? [[ss[1], ss[3]], [ss[4], ss[2]]] : [[ss[1], ss[2]]];
        segs.forEach(function (g) {
          var a = Math.max(g[0], now), b = Math.min(g[1], now + span);
          if (b <= a) return;
          s += "<rect x='" + X(a).toFixed(1) + "' y='" + (y + 2) + "' width='" + Math.max(1, X(b) - X(a)).toFixed(1) + "' height='" + (RH - 5) + "' rx='2' fill='" + (ss[5] ? "#d28e05" : "#2fbf71") + "' opacity='0.85' data-mh-bar='" + esc(ex.code) +
            "' data-tip='" + esc(ex.name + ": " + clock(ex.tz, new Date(g[0])) + " to " + clock(ex.tz, new Date(g[1])) + " local" + (ss[5] ? " (early close)" : "")) + "'/>";
        });
      });
    });
    return s + "</svg>";
  }

  /* closures and early closes in the next `days` days, across every exchange */
  function comingHtml(doc, now, days) {
    days = days || 30;
    var end = now + days * 86400000, today = new Date(now).toISOString().slice(0, 10), last = new Date(end).toISOString().slice(0, 10), out = [];
    (doc.exchanges || []).forEach(function (ex) {
      (ex.holidays || []).forEach(function (h) { if (h[0] >= today && h[0] <= last) out.push([h[0], ex, "Closed", h[1]]); });
      (ex.early || []).forEach(function (e) { if (e[0] >= today && e[0] <= last) out.push([e[0], ex, "Closes early", "at " + e[1] + " local"]); });
    });
    out.sort(function (a, b) { return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0; });
    if (!out.length) return "<p class='mut'>No closures or early closes in the next " + days + " days.</p>";
    return "<table class='mh-t' data-mh-coming='1'><thead><tr><th class='l'>Day</th><th class='l'>Exchange</th><th class='l'>What</th><th class='l'>Why</th></tr></thead><tbody>" +
      out.map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><th class='l'>" + esc(r[1].name) + "</th><td class='l'><span class='" + (r[2] === "Closed" ? "dn" : "amb") + "'>" + r[2] + "</span></td><td class='l'>" + esc(r[3]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function yearHtml(ex) {
    if (!ex) return "";
    var h = "<table class='mh-t' data-mh-year='1'><thead><tr><th class='l'>Closed</th><th class='l'>Holiday</th></tr></thead><tbody>" +
      (ex.holidays || []).map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td class='l'>" + esc(r[1]) + "</td></tr>"; }).join("") + "</tbody></table>";
    var td = ex.trading_days || {};
    var note = Object.keys(td).map(function (y) { return y + ": " + td[y] + " trading days"; }).join(" · ");
    return "<p class='mh-note'>" + esc(note) + (ex.known_to && ex.known_to < (doc_year_end(ex)) ? " · holidays known to " + esc(ex.known_to) : "") + "</p>" + h;
  }
  function doc_year_end(ex) { var y = Object.keys(ex.trading_days || {}).sort().pop(); return (Number(y || 0) + 1) + "-12-31"; }

  function readLine(doc, now) {
    var open = 0, names = [], next = null;
    (doc.exchanges || []).forEach(function (ex) {
      var st = status(ex, now);
      if (st.state === "open" || st.state === "lunch") { open++; names.push(ex.city); }
      else if (st.at && (!next || st.at < next.at)) next = { at: st.at, ex: ex };
    });
    var nys = status((doc.exchanges || [])[0] || {}, now);
    var s = "New York is " + (nys.state === "open" ? "open, closing in " + dur(nys.at - now) + (nys.early ? " (early close)" : "") : "closed" + (nys.at ? ", opening in " + dur(nys.at - now) : "")) + ". ";
    s += open ? open + " of " + (doc.exchanges || []).length + " exchanges are trading now (" + names.slice(0, 6).join(", ") + (names.length > 6 ? " and more" : "") + ")." : "No exchange is trading right now" + (next ? "; " + next.ex.city + " opens first, in " + dur(next.at - now) + "." : ".");
    return s;
  }

  function mount(win) {
    win = win || root;
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null;
    function draw() {
      var now = Date.now();
      $("mh-read").textContent = readLine(doc, now);
      $("mh-clock").innerHTML = clockHtml(doc, now);
      if ($("mh-ahead")) $("mh-ahead").textContent = "The next " + (ahead(doc, now) > 1 ? ahead(doc, now) + " days" : "24 hours");
      $("mh-strip").innerHTML = stripSvg(doc, now, Math.max(520, Math.min(1200, $("mh-strip").clientWidth || 1000)));
    }
    win.fetch("/data/market-hours.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("market hours " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("mh-status").textContent = "Built " + String(j.generated_at || "").slice(0, 10) + " from the open exchange rules · sessions to " + ((j.covers || {}).sessions_to || "?") + " · your clock: " + new Intl.DateTimeFormat("en-GB", { hour: "2-digit", minute: "2-digit", timeZoneName: "short" }).format(new Date());
      draw();
      $("mh-coming").innerHTML = comingHtml(j, Date.now(), 30);
      var sel = $("mh-pick");
      sel.innerHTML = (j.exchanges || []).map(function (ex) { return "<option value='" + esc(ex.code) + "'>" + esc(ex.name) + "</option>"; }).join("");
      var show = function () { var ex = (j.exchanges || []).filter(function (e) { return e.code === sel.value; })[0]; $("mh-year").innerHTML = yearHtml(ex); };
      sel.addEventListener("change", show);
      show();
      win.setInterval(draw, 30000);
      d.body.setAttribute("data-mh-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-mh-ready", "error"); $("mh-status").textContent = "Could not read the market hours (" + (e && e.message || e) + ")."; });
    var tip = $("mh-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 280) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
  }

  var api = { mount: mount, status: status, clockHtml: clockHtml, stripSvg: stripSvg, ahead: ahead, comingHtml: comingHtml, yearHtml: yearHtml, readLine: readLine, dur: dur, dayIn: dayIn };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHMarketHours = api;
})(typeof window !== "undefined" ? window : globalThis);
