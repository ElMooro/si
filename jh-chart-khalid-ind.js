/* jh-chart-khalid-ind.js 1.4.0 (2026-12-28) - indicators written from Khalid's own brain notes, for the Khalid menu on chart.html.
   Khalid, Dec 28 2026 15:38 UTC: "ai should try to develop new indicators based solely on my brain notes and put them under
   khalid on chart".

   Every night scripts/khalid_ind (GitHub's free machine) turns ideas from his notes into gauges from 0 to 100, tests each one on
   1996-2010 and then on 2011 to today against luck, and lets the AI breed and test new ones. This file reads the result,
   /data/khalid-indicators.json (names, words made from the formulas, today's readings, records; never a word of a note), puts one
   entry per indicator in the chart's own indicator list, draws its window from /data/khalid-indicators/<id>.json, and gives the
   Khalid menu its group. A day's reading is used from the end of that day, so an intraday bar never sees it early.
   Khalid, Dec 28 2026 20:40 UTC: "Also if the indicators from my notes new a little bit of tweaking to make them.better do so": one tweak
   each, picked on the years before 2011 and judged once on the years since; where it helped, the first version is one press away.
   jh-reskin-skip: its colours carry meaning (red danger, green chance) and follow the page's own variables otherwise. */
(function () {
  "use strict";
  var VERSION = "1.4.0", URL = "/data/khalid-indicators.json", ON = "jh-khalid-ind-on", OLD = "jh-khalid-first";
  var RED = "#ef5350", GREEN = "#26a69a", AMBER = "#f0b429", QUIET = "#5b8def", GUIDE = "rgba(150,150,150,.5)";
  var W = typeof window !== "undefined" ? window : null, D = W ? W.document : null;
  var DOC = null, P = null, FILES = {}, WAIT = {}, FAIL = {};
  var SAY = {
    edge: ["Tested edge", "It beat luck in both periods, even after counting every idea tried."],
    held: ["Held up in both periods", "It did better than luck in 1996 to 2010 and again since 2011. With this many ideas tried, one like it can still turn up by chance."],
    hint: ["Promising, not proven", "It pointed the right way in both periods, but luck could still explain it."],
    short: ["Too little history", "There aren't enough years of data to judge it."],
    none: ["No edge found", "It describes what your notes describe, but it did not foresee what came next in both periods."]
  };
  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function iso(n) { return new Date(n * 86400000).toISOString().slice(0, 10); }
  function when(n) { return new Date(n * 86400000).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" }); }
  function tone(kind, v) { return !num(v) ? GUIDE : v >= 80 ? (kind === "danger" ? RED : GREEN) : v >= 60 ? AMBER : QUIET; }
  /* an indicator that was tweaked can be shown as it was first written; his choice stays on this device, and its name and color tag never change */
  var first = {}; try { first = JSON.parse(W.localStorage.getItem(OLD) || "{}") || {}; } catch (e) { first = {}; }
  function shown(i) { return i && i.first && first[i.id] ? Object.assign({}, i, i.first, { isFirst: true }) : i; }
  function items() { return DOC ? (DOC.items || []).map(shown) : []; }
  function item(id) { return items().filter(function (i) { return i.id === id; })[0] || null; }
  function asked(id) { var i = item(id); return i && i.isFirst ? id + "-first" : id; }        // which file it draws from
  function choose(id, old) {
    if (old) first[id] = 1; else delete first[id];
    try { W.localStorage.setItem(OLD, JSON.stringify(first)); } catch (e) {}
    if (!W) return;
    repaint("kh-" + id); if (W.jhKhalid && W.jhKhalid.paint) W.jhKhalid.paint();
    if (W.JHKhalidTools && W.JHKhalidTools.again) W.JHKhalidTools.again(id);
  }

  /* ---------------------------------------------------------------- words */
  function pct(ask) { return /falls/.test(ask); }
  function afterHigh(r, z) {
    if (!z || !num(z.high)) return "";
    if (pct(r.ask)) return z.high + "% of the time, usual " + z.usual + "%";
    return (z.high > 0 ? "+" : "") + z.high + "%, usual " + (z.usual > 0 ? "+" : "") + z.usual + "%";
  }
  function short(i) {
    var r = i.records[0], z = r.late || r.early;
    return z && num(z.high) ? "after high readings " + (pct(r.ask) ? r.ask.replace("the S&P 500 falls", "a fall of").replace(" within", " came within") + " " : r.ask + " ") + afterHigh(r, z) : "";
  }
  function level(i) { var v = i.today.v; return v >= 80 ? "high" : v >= 60 ? "building" : v >= 40 ? "middling" : "low"; }
  function tip(i) {
    var r = i.records[0], a = [i.name + " " + Math.round(i.today.v) + " of 100", i.idea, SAY[i.verdict][0] + ". " + SAY[i.verdict][1]];
    if (r.early) a.push("1996-2010: " + r.ask + ", after high readings " + afterHigh(r, r.early));
    if (r.late) a.push("Since 2011: after high readings " + afterHigh(r, r.late));
    if (i.turned) a.push("In the record the opposite was true: high readings were followed by fewer falls.");
    if (i.tweak) a.push(i.isFirst ? "This is its first version, before the tweak." : "Tweaked: " + i.tweak.what + ".");
    a.push("Click the i for what is inside it.");
    return a.join("\n");
  }

  /* ---------------------------------------------------------------- data */
  function get(url) { return fetch(url, { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
  function load() {
    if (DOC) return Promise.resolve(DOC);
    if (!P) P = get(URL).then(function (d) { take(d); return d; }, function (e) { P = null; throw e; });
    return P;
  }
  function take(d) { DOC = d; register(); }
  function unpack(f) { var t = [], x = f.d0, k; for (k = 0; k < f.v.length; k++) { x += f.gap[k]; t.push(x * 86400); } return { t: t, v: f.v, spells: f.spells || [], as_of: f.as_of }; }
  function file(name) {
    var id = asked(name);
    if (FILES[id]) return Promise.resolve(FILES[id]);
    if (!WAIT[id]) WAIT[id] = get("/data/khalid-indicators/" + encodeURIComponent(id) + ".json").then(function (f) { delete WAIT[id]; FILES[id] = unpack(f); return FILES[id]; }, function (e) { delete WAIT[id]; FAIL[id] = Date.now(); throw e; });
    return WAIT[id];
  }

  /* ---------------------------------------------------------------- the chart's own list */
  function register() {
    var O = W && W.OSC;
    if (!Array.isArray(O) || !DOC) return false;
    (DOC.items || []).forEach(function (i) {
      if (O.some(function (o) { return o.id === "kh-" + i.id; })) return;
      O.push({ id: "kh-" + i.id, n: i.name, on: 0, cat: "Khalid", k: "khal", c: tone(i.kind, 100) });
    });
    var was = []; try { was = JSON.parse(W.localStorage.getItem(ON) || "[]") || []; } catch (e) {}
    if (!register.done) {
      register.done = true;
      was.slice(0, 6).forEach(function (id) {
        var o = O.filter(function (z) { return z.id === id; })[0];
        if (o && !o.on) { o.on = 1; if (W.jhToggleIndicator) W.jhToggleIndicator(id, true); }      // already on, so the page doesn't scroll to it
      });
      W.addEventListener("pagehide", remember);
      D.addEventListener("visibilitychange", remember);
    }
    return true;
  }
  function remember() {
    if (!W || !Array.isArray(W.OSC) || !register.done) return;
    try { W.localStorage.setItem(ON, JSON.stringify(W.OSC.filter(function (o) { return o.k === "khal" && o.on; }).map(function (o) { return o.id; }))); } catch (e) {}
  }
  function repaint(id) { if (W && W.jhIndicatorOn && W.jhIndicatorOn(id) && W.jhToggleIndicator) W.jhToggleIndicator(id, true); }

  /* ---------------------------------------------------------------- the window under the chart */
  function mapBars(d, t) {                          // the last day that had ENDED before the next bar starts
    var j = -1, out = [], i;
    for (i = 0; i < d.length; i++) {
      var cut = i + 1 < d.length ? d[i + 1].time : d[i].time + (i > 0 ? Math.min(86400 * 40, d[i].time - d[i - 1].time) : 86400);
      while (j + 1 < t.length && t[j + 1] + 86400 <= cut) j++;
      out.push(j);
    }
    return out;
  }
  function head(ctx, i, text, small) {
    var ve = ctx.head && ctx.head.querySelector && ctx.head.querySelector(".osc-v");
    if (!ve) return;
    ve.textContent = W && W.innerWidth < 640 ? small : text;
    if (!i) return;
    ve.title = tip(i); ctx.head.title = tip(i);
    if (!ctx.head.querySelector(".khi-i") && D) {
      var b = D.createElement("button");
      b.type = "button"; b.className = "khi-i"; b.textContent = "i"; b.setAttribute("aria-label", "What is inside " + i.name);
      b.style.cssText = "margin-left:6px;width:18px;height:18px;border-radius:50%;border:1px solid " + AMBER + ";background:none;color:" + AMBER + ";font:italic 12px Georgia,serif;line-height:1;cursor:pointer;padding:0;pointer-events:auto;vertical-align:middle";
      b.onclick = function (e) { e.stopPropagation(); card(i.id); };
      ve.parentNode.insertBefore(b, ve.nextSibling);
    }
  }
  function draw(ctx) {
    var id = ctx.o.id.replace(/^kh-/, ""), i = item(id), c = ctx.c;
    ctx.out = ctx.out || [];
    if (!i) { head(ctx, null, "loading…", "loading…"); load().then(function () { repaint(ctx.o.id); }, function () {}); return null; }
    var f = FILES[asked(id)];
    if (!f) {
      if (FAIL[asked(id)] && Date.now() - FAIL[asked(id)] < 60000) { head(ctx, i, i.name + ": its history could not be read, try again in a minute", "not read"); return null; }
      head(ctx, i, i.name + " loading…", "loading…");
      file(id).then(function () { repaint(ctx.o.id); }, function () { repaint(ctx.o.id); });
      return null;
    }
    var d = (ctx.d || []).filter(function (b) { return b && num(b.time); });
    if (!d.length) return null;
    var m = mapBars(d, f.t), pts = [], k;
    for (k = 0; k < d.length; k++) if (m[k] >= 0 && num(f.v[m[k]])) pts.push({ time: d[k].time, value: f.v[m[k]], color: tone(i.kind, f.v[m[k]]) });
    if (!pts.length) { head(ctx, i, i.name + ": starts " + iso(f.t[0] / 86400), "from " + iso(f.t[0] / 86400)); return null; }
    [[80, i.kind === "danger" ? "rgba(239,83,80,.75)" : "rgba(38,166,154,.75)"], [50, GUIDE]].forEach(function (g) {
      var s = c.addLineSeries({ color: g[1], lineWidth: 1, lineStyle: 2, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, title: "" });
      s.setData(pts.map(function (p) { return { time: p.time, value: g[0] }; })); ctx.out.push(s);
    });
    var L = c.addLineSeries({ color: tone(i.kind, pts[pts.length - 1].value), lineWidth: 2, lastValueVisible: true, priceLineVisible: false, title: "", crosshairMarkerVisible: true, crosshairMarkerRadius: 3,
      autoscaleInfoProvider: function () { return { priceRange: { minValue: 0, maxValue: 100 } }; } });
    L.setData(pts); ctx.out.push(L);
    try { L.priceScale().applyOptions({ scaleMargins: { top: .1, bottom: .04 } }); } catch (e) {}
    var marks = [], fall = pct(i.records[0].ask);   // each time it went high, and what came of it
    f.spells.forEach(function (s) {
      for (var q = 0; q < d.length; q++) if (m[q] >= 0 && f.t[m[q]] / 86400 >= s[0]) {
        if (q === 0 && f.t[m[q]] / 86400 > s[0] + 40) return;
        var came = s[1] === 1;
        marks.push({ time: d[q].time, position: "aboveBar", shape: "circle", size: 1, color: s[1] == null ? AMBER : came ? (i.kind === "danger" ? RED : GREEN) : "rgba(150,150,150,.9)", text: "" });
        return;
      }
    });
    marks.sort(function (a, b) { return a.time - b.time; });
    if (marks.length && L.setMarkers) { try { L.setMarkers(marks); } catch (e) {} }
    var now = pts[pts.length - 1].value, v0 = Math.round(now);
    head(ctx, i, v0 + " of 100, " + level({ today: { v: now } }) + (num(i.today.year) ? " · a year ago " + Math.round(i.today.year) : "") + " · " + SAY[i.verdict][0].toLowerCase() + (short(i) ? " · " + short(i) : "") + " · as of " + f.as_of,
      v0 + " · " + { edge: "tested edge", held: "held up twice", hint: "promising", short: "too new", none: "no edge" }[i.verdict]);
    ctx.marks = marks; ctx.fall = fall;
    return pts;
  }

  /* ---------------------------------------------------------------- what is inside one */
  function bar(v, col) { return "<span class=khi-bar><span style='width:" + Math.max(2, Math.min(100, num(v) ? v : 0)) + "%;background:" + col + "'></span></span>"; }
  function fmt(p) { return !num(p.now) ? "no reading" : (p.op !== "level" && p.now > 0 ? "+" : "") + p.now + (p.unit === "%" ? "%" : ""); }
  function tweakHtml(i) {                          // before and after, side by side, whichever of the two is on
    if (!i.tweak) return "";
    var now = (DOC && (DOC.items || []).filter(function (x) { return x.id === i.id; })[0]) || i, a = now.first.records[0], b = now.records.filter(function (r) { return r.ask === a.ask; })[0] || now.records[0], t = i.tweak.late || {};
    var s = function (r, z) { return !z ? "<td>–</td><td>–</td>" : "<td>" + z.order.toFixed(1) + "</td><td>" + (!num(z.high) ? "–" : pct(r.ask) ? z.high + "%" : (z.high > 0 ? "+" : "") + z.high + "%") + "</td>"; };
    return "<h5>Tweaked</h5><div class=khi-ver><b>" + esc(i.tweak.what.charAt(0).toUpperCase() + i.tweak.what.slice(1)) + ".</b> " + esc(i.tweak.why) + "</div><table class=khi-tw><tr><th>" + esc(a.ask.charAt(0).toUpperCase() + a.ask.slice(1)) + "</th><th colspan=2>First version</th><th colspan=2>Tweaked</th></tr>" +
      "<tr><td></td><td>Right order</td><td>After high</td><td>Right order</td><td>After high</td></tr><tr><td>1996 to 2010</td>" + s(a, a.early) + s(b, b.early) + "</tr><tr><td>2011 to today</td>" + s(a, a.late) + s(b, b.late) + "</tr></table>" +
      "<button type=button class=khi-sw data-old='" + (i.isFirst ? "" : "1") + "'>" + (i.isFirst ? "Show the tweaked version" : "Show the first version") + "</button>" +
      "<div class=khi-note>Picked from " + i.tweak.tried + " tweaks on the years before 2011 only, then judged once on the years since." + (num(t.p) ? " Luck gives a gain this big there about " + Math.max(1, Math.round(t.p * 100)) + " times in 100." : "") + "</div>";
  }
  function cardHtml(i) {
    var h = "<div class=khi-top><b>" + esc(i.name) + "</b><button type=button class=khi-x aria-label=Close>×</button></div>" +
      "<div class=khi-now><span style='color:" + tone(i.kind, i.today.v) + "'>" + Math.round(i.today.v) + "</span> of 100, " + level(i) + (num(i.today.year) ? "<i>a year ago " + Math.round(i.today.year) + "</i>" : "") + "</div>" +
      "<p>" + esc(i.idea) + "</p>";
    h += "<h5>" + (i.n_parts > i.parts.length ? "The conditions you mention most, of " + i.n_parts : "What it is made of") + "</h5>";
    i.parts.forEach(function (p) {
      h += "<div class=khi-p><span class=khi-w>" + esc(p.words.charAt(0).toUpperCase() + p.words.slice(1)) + "</span>" + bar(p.place, tone(i.kind, p.place)) + "<span class=khi-n>" + (num(p.place) ? p.place : "–") + "</span><span class=khi-v>" + fmt(p) + "</span></div>";
    });
    h += "<div class=khi-note>Each bar is where today stands against all its own past: 100 is the most it has been the way your notes describe.</div>";
    h += tweakHtml(i);
    h += "<h5>Its record</h5><div class=khi-ver><b>" + SAY[i.verdict][0] + ".</b> " + SAY[i.verdict][1] + (i.turned ? " In the record the opposite was true: high readings were followed by fewer falls." : "") + "</div>";
    i.records.forEach(function (r) {
      h += "<table><tr><th>" + esc(r.ask.charAt(0).toUpperCase() + r.ask.slice(1)) + "</th><th>After high</th><th>Usual</th><th>Right order</th></tr>";
      [["1996 to 2010", r.early], ["2011 to today", r.late]].forEach(function (z) {
        var s = function (v) { return !num(v) ? "–" : (pct(r.ask) ? v + "%" : (v > 0 ? "+" : "") + v + (/yield/.test(r.ask) ? "" : "%")); };
        h += "<tr><td>" + z[0] + "</td>" + (z[1] ? "<td>" + s(z[1].high) + "</td><td>" + s(z[1].usual) + "</td><td>" + Math.round(z[1].order) + " of 100</td>" : "<td colspan=3>too little data</td>") + "</tr>";
      });
      h += "</table>";
    });
    h += "<div class=khi-note>High means 80 or more. Right order: of 100 pairs of days, how many it ranked correctly; 50 is a coin toss. " +
      (i.live && i.live.days ? "Graded live on " + i.live.days + " days since " + when(i.live.since) + (num(i.live.order) ? ": " + Math.round(i.live.order) + " of 100." : ".") : "Live grades start once its first days have run their course (written " + when(i.born) + ").") + "</div>";
    return h;
  }
  function css() {
    if (!D || D.getElementById("khi-css")) return;
    var s = D.createElement("style"); s.id = "khi-css";
    s.textContent = "#khi-card{position:fixed;z-index:100001;right:16px;top:64px;width:min(460px,calc(100vw - 16px));max-height:calc(100vh - 90px);overflow:auto;box-sizing:border-box;background:var(--bg2,#1e222d);color:var(--fg,#d1d4dc);border:1px solid var(--line,#2a2e39);border-radius:8px;box-shadow:0 10px 30px rgba(0,0,0,.45);padding:14px 16px;font:13px/1.45 -apple-system,Segoe UI,Roboto,sans-serif}" +
      "@media(max-width:640px){#khi-card{right:8px;left:8px;width:auto;top:56px}}" +
      ".khi-top{display:flex;justify-content:space-between;align-items:center;font-size:15px}.khi-x{background:none;border:0;color:inherit;font-size:22px;line-height:1;cursor:pointer;padding:2px 8px}" +
      ".khi-now{margin:4px 0 6px;font-size:14px}.khi-now span{font-size:28px;font-weight:600}.khi-now i{font-style:normal;color:#868b99;margin-left:10px}#khi-card p{margin:0 0 6px}#khi-card h5{margin:12px 0 6px;font-size:11px;letter-spacing:.04em;text-transform:uppercase;color:#868b99}" +
      ".khi-p{display:grid;grid-template-columns:1fr 90px 26px 58px;gap:8px;align-items:center;padding:3px 0}.khi-n,.khi-v{text-align:right;font-variant-numeric:tabular-nums}.khi-v{color:#868b99}" +
      ".khi-bar{display:inline-block;height:6px;border-radius:3px;background:rgba(134,139,153,.28);overflow:hidden;width:100%}.khi-bar>span{display:block;height:100%;border-radius:3px}" +
      ".khi-left{font-size:12px;color:#868b99;padding:4px 10px 8px}.khi-left summary{cursor:pointer;padding:4px 0}.khi-left b{display:block;font-weight:600;color:var(--fg,#d1d4dc)}.khi-left div{margin:4px 0}" +
      ".khi-sw{background:none;border:1px solid " + AMBER + ";color:" + AMBER + ";border-radius:5px;font:inherit;padding:5px 10px;cursor:pointer;margin:6px 0 0}#khi-card .khi-tw tr:nth-child(2) td{color:#868b99;font-size:11.5px;border:0}" +
      ".khi-note{color:#868b99;font-size:11.5px;margin-top:6px}#khi-card table{width:100%;border-collapse:collapse;margin:8px 0 2px;font-variant-numeric:tabular-nums}#khi-card th{font-weight:500;text-align:right;color:#868b99;font-size:11.5px;padding:3px 0 3px 8px;vertical-align:bottom}#khi-card td{text-align:right;padding:3px 0 3px 8px;border-top:1px solid var(--line,#2a2e39)}#khi-card th:first-child,#khi-card td:first-child{text-align:left;padding-left:0}" +
      "#jhk-menu.khi{max-width:min(400px,calc(100vw - 16px));min-width:min(360px,calc(100vw - 16px))}#jhk-menu .khi-sub{padding:7px 12px 2px;font-size:11.5px;color:#868b99}#jhk-menu .khi-r button.go{display:grid;grid-template-columns:1fr 64px 26px;gap:8px;align-items:center}#jhk-menu .khi-r .khi-n{color:inherit}#jhk-menu .khi-r button.nfo{background:none;border:0;color:" + AMBER + ";cursor:pointer;padding:6px 12px;font:italic 13px Georgia,serif}#jhk-menu .khi-foot{padding:6px 12px 8px;color:#868b99;font-size:11.5px;line-height:1.4;white-space:normal;border-bottom:1px solid var(--line,#2a2e39)}";
    (D.head || D.documentElement).appendChild(s);
  }
  function shut() { var c = D && D.getElementById("khi-card"); if (c) c.parentNode.removeChild(c); }
  function card(id) {
    var i = item(id); if (!i || !D) return;
    css(); shut();
    var c = D.createElement("div"); c.id = "khi-card"; c.setAttribute("role", "dialog"); c.setAttribute("aria-label", i.name); c.setAttribute("data-id", id);
    c.innerHTML = cardHtml(i); D.body.appendChild(c);
    if (W.JHKhalidTools && W.JHKhalidTools.here) { var hb = D.createElement("div"); c.appendChild(hb); W.JHKhalidTools.here(i, hb); }
    c.addEventListener("click", function (e) {
      e.stopPropagation(); if (e.target.classList.contains("khi-x")) return shut();
      if (e.target.classList.contains("khi-sw")) { choose(id, !!e.target.getAttribute("data-old")); card(id); }
    });
  }

  /* ---------------------------------------------------------------- its group in the Khalid menu (jh-chart-khalid.js asks for it) */
  function rowHtml(i, top) {       // top: it stands among his color tags, away from its heading, so the row says what its record is
    var T = W.JHKhalidTags, id = "kh-" + i.id, on = !!(W.jhIndicatorOn && W.jhIndicatorOn(id)), v = i.today.v, n = (on ? "✓ " : "") + esc(i.name);
    return "<div class='row khi-r' data-row='" + esc(id) + "'>" + (T ? T.button(id, i.name) : "") + "<button type=button class='go" + (on ? " on" : "") + "' data-t=ind data-id='" + esc(id) + "' title='" + esc(tip(i)) + "'><span>" +
      (top && T ? "<span style='display:block'><span" + T.mark(id).replace("style='", "style='display:block;") + ">" + n + "</span></span><span class=jhkt-vd>" + SAY[i.verdict][0] + "</span>" : n) + "</span>" + bar(v, tone(i.kind, v)) + "<span class=khi-n>" + Math.round(v) + "</span></button><button type=button class=nfo data-khi='" + esc(i.id) + "' aria-label='What is inside " + esc(i.name) + "'>i</button></div>" + (T ? T.strip(id, i.name) : "");
  }
  /* what was written from his notes, tested, and left off the chart: named, so nothing that failed is hidden */
  function leftHtml() {
    var L = (DOC && DOC.left_out) || [];
    return !L.length ? "" : "<details class=khi-left><summary>Tested and left off the chart (" + L.length + ")</summary>" + L.map(function (x) {
      return "<div><b>" + esc(x.name) + "</b><span>" + esc(x.ask) + ": " + (num(x.early) ? "right order " + Math.round(x.early) + " of 100 before 2011, " : "") + (num(x.late) ? Math.round(x.late) + " since" : "too little data since") + "</span></div>"; }).join("") + "<div class=khi-note>50 of 100 is a coin.</div></details>";
  }
  function menuHtml() {
    css();
    if (!DOC) { load().then(function () { if (W.jhKhalid && W.jhKhalid.paint) W.jhKhalid.paint(); }, function () {}); return "<div class=lab>From your brain notes</div><div class=khi-sub>Loading your indicators…</div>"; }
    register();
    var h = "<div class=lab>From your brain notes</div>", last = null, T = W.JHKhalidTags;
    items().forEach(function (i) {
      if (T && T.get("kh-" + i.id)) return;                       // tagged: it stands at the top of the menu
      if (i.verdict !== last) { last = i.verdict; h += "<div class=khi-sub>" + SAY[last][0] + "</div>"; }
      h += rowHtml(i);
    });
    var t = DOC.tried || {};
    return h + "<div class=khi-foot>0 to 100 against its own past, red is danger, green is a chance. Your AI has written " + (t.ai || 0) + " of its own so far and kept " + (t.ai_kept || 0) + "; it tries more every night. As of " + esc(DOC.as_of) + ".</div>" + leftHtml();
  }

  var api = { version: VERSION, load: load, draw: draw, menuHtml: menuHtml, rowHtml: rowHtml, item: item, file: file, card: card, close: shut, mapBars: mapBars, unpack: unpack, tone: tone, tip: tip, cardHtml: cardHtml, items: items, choose: choose, SAY: SAY,
    _set: function (d, f) { DOC = d; Object.keys(f || {}).forEach(function (k) { FILES[k] = unpack(f[k]); }); } };
  if (W) {
    W.JHKhalidInd = api;
    if (D) {
      D.addEventListener("click", function (e) {
        var b = e.target && e.target.closest ? e.target.closest("[data-khi]") : null;
        if (b) { e.preventDefault(); e.stopPropagation(); card(b.getAttribute("data-khi")); return; }
        var c = D.getElementById("khi-card"); if (c && !c.contains(e.target) && !(e.target.classList && e.target.classList.contains("khi-i"))) shut();
      }, true);
      D.addEventListener("keydown", function (e) { if (e.key === "Escape") shut(); });
    }
    // the list is read once the chart itself is up, so it never holds the chart back
    var n = 0, t = W.setInterval ? W.setInterval(function () { if (Array.isArray(W.OSC) && W.jhToggleIndicator) { W.clearInterval(t); load().catch(function () {}); } else if (++n > 60) W.clearInterval(t); }, 500) : 0;
  }
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})();
