/* jh-watch-edge.js 2.5.0 (2027-01-01) jh-reskin-skip - on an engine's own page: what his watchlists say about the same subject.
 * Khalid, 2026-12-26: "make sure you implement those finding into all my different engines where needed to enehance them"; 21:02 UTC: "enrich all
 * my different engines from there. I have spent years in these watchlists so i trust them a lot".
 * topics.json (scripts/watch_barometers/topics.py) holds one reading for each subject, made of all his lists about it, with what followed
 * readings like today's before 2011 and since. edge.json tells where that reading helped the engine's own in both periods. The engine's own
 * score stays as it is there. Since 2.3.0 (Khalid, 2026-12-27: "plug them in the corresponding engines to enhance them and make them better and
 * smarter") plug/<page>.json (plug.py) puts the reading without his lists and with them side by side, with the test and the lists that did it;
 * where they made an engine's own warning better they are in its score. Since 2.4.0 (his "your interpretation
 * should be much much much deeper") the reason behind the reading, what usually breaks next and what speaks against it (depth.py) stand with it.
 * Since 2.5.0 (Khalid, 2027-01-01: "add through out my system all the visuals that would improve its different engines and pages") one line stands
 * under the title and the whole panel right after the engine's own first picture, so a page opens on what its engine says; nothing was taken out.
 * jh-nav-drawer.js loads this file on the pages topics.py names. */
(function (root) {
  "use strict";
  var TOPICS = "/data/watch-barometers/topics.json", EDGE = "/data/watch-barometers/edge.json", PLUG = "/data/watch-barometers/plug/", BLUE = "#6fb2ff", ORANGE = "#ff9458", GREY = "#8a91a0", FALL = { fall: 1, recession: 1 };
  var NAMES = { spx: "S&P 500", us2y: "US 2-year yield", us10y: "US 10-year yield", credit: "Company credit spreads", cpi: "US inflation", rec: "US business activity", dxy: "Dollar index", jpy: "Dollar against the yen", eur: "Euro", gold: "Gold", oil: "Oil", copper: "Copper", btc: "Bitcoin", housing: "US home building", em: "Emerging-market stocks", china: "Shanghai stocks", world: "World stocks outside the US" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function page(p) { return String(p || "").replace(/^\/+/, "").replace(/\/(index\.html)?$|\.html$/, "").toLowerCase(); }
  function pct(v) { return Math.round(v * 100) + "%"; }
  function ok(v) { return typeof v === "number" && isFinite(v); }
  function low(s) { return /^(US|S&P)\b/.test(s) ? s : s.charAt(0).toLowerCase() + s.slice(1); }
  /* what the reading says today: 80 and up a clear yes, 60 to 80 leaning, and the same downwards */
  function side(t) { var v = t.now; return v >= 60 ? 1 : v <= 40 ? -1 : 0; }
  function say(t) { var s = side(t), far = t.now >= 80 || t.now <= 20; return !s ? "No clear answer today" : (far ? "" : "Leaning: ") + (far ? (s > 0 ? t.hi : t.lo) : low(s > 0 ? t.hi : t.lo)); }
  function color(t) { var s = side(t); return !s ? "#c3c8d2" : (s > 0) === !!t.bad ? ORANGE : BLUE; }
  var NAMES_L = { fall: "crash ", recession: "economy " };
  function fifth(v) { return Math.min(4, Math.floor(v / 20)); }
  /* the odds after readings like today's, in one sentence */
  function proof(t) {
    var k = fifth(t.now), a = t.odds[0], b = t.odds[1], pa = a[1][k][0], pb = b[1][k][0];
    if (!ok(pb)) return "There is too little history at readings like this one to say what followed.";
    var s = "After readings like today's, " + esc(t.hit) + " <b>" + pct(pb) + "</b> of the time since " + t.cut + (ok(pa) ? " and " + pct(pa) + " before" : "") + ". The usual: " + pct(b[0][0]) + (ok(a[0][0]) ? " and " + pct(a[0][0]) : "") + ".";
    return s + (t.v === "held" ? " The link held up in both periods." : t.v === "leans" ? " It leaned the right way in both periods, not firmly." : t.v === "short" ? "" : " Taken over all readings it did not hold in both periods, so treat it as a view, not a forecast.");
  }
  function bar(t) {
    var c = color(t), m = function (v, k, n) { return ok(v) ? "<i title='" + n + ": " + Math.round(v) + "' style='position:absolute;left:" + v + "%;top:" + (k ? "-5px" : "1px") + ";height:" + (k ? 18 : 6) + "px;width:" + (k ? 4 : 2) + "px;margin-left:-2px;border-radius:2px;background:" + (k ? c : "#6b7280") + "'></i>" : ""; };
    return "<div style='display:flex;align-items:center;gap:10px;margin:9px 0 3px'><span style='flex:1;position:relative;height:8px;border-radius:4px;background:linear-gradient(90deg,rgba(127,140,165,.32),rgba(127,140,165,.1) 40%,rgba(127,140,165,.1) 60%,rgba(127,140,165,.32))'>" + m(t.y, 0, "A year ago") + m(t.now, 1, "Now") + "</span><b style='font-size:15px;color:" + c + "'>" + Math.round(t.now) + "</b><span style='font-size:12px;color:" + GREY + "'>of 100" + (ok(t.y) ? ", " + Math.round(t.y) + " a year ago" : "") + "</span></div>";
  }
  /* five bars: how often it followed in each fifth of the reading since the cut, the years before as an outline, today's fifth lit */
  function odds(t) {
    var a = t.odds[0], b = t.odds[1], v = [].concat.apply([], [a, b].map(function (p) { return p[1].map(function (q) { return q[0]; }).concat([p[0][0]]); })).filter(ok); if (!v.length) return "";
    var hi = Math.max.apply(null, v) * 1.12 || 1, W = 260, H = 92, w = W / 5, now = fifth(t.now), c = color(t), Y = function (x) { return H - 16 - (H - 30) * x / hi; }, g = "";
    for (var i = 0; i < 5; i++) {
      var p = b[1][i][0], q = a[1][i][0], x = i * w + 6;
      if (ok(p)) g += "<rect x='" + x + "' width='" + (w - 12) + "' y='" + Y(p).toFixed(1) + "' height='" + Math.max(1, H - 16 - Y(p)).toFixed(1) + "' rx='3' fill='" + (i === now ? c === "#c3c8d2" ? "#a6acb8" : c : "#3a4050") + "'/><text x='" + (x + w / 2 - 6) + "' y='" + (Y(Math.max(p, q || 0)) - 4).toFixed(1) + "' text-anchor='middle' font-size='11' fill='" + (i === now ? "#e8ebf1" : GREY) + "'>" + pct(p) + "</text>";
      if (ok(q)) g += "<line x1='" + (x - 2) + "' x2='" + (x + w - 10) + "' y1='" + Y(q).toFixed(1) + "' y2='" + Y(q).toFixed(1) + "' stroke='#c3c8d2' stroke-width='1.6' stroke-dasharray='3 2'/>";
      g += "<text x='" + (x + w / 2 - 6) + "' y='" + (H - 3) + "' text-anchor='middle' font-size='10' fill='" + GREY + "'>" + ["0–20", "20–40", "40–60", "60–80", "80–100"][i] + "</text>";
    }
    return "<div style='font-size:12px;color:" + GREY + ";margin-bottom:2px'>How often it followed, by reading: bars since " + t.cut + ", dashes before</div><svg viewBox='0 0 " + W + " " + H + "' style='width:100%;max-width:380px;display:block' role='img' aria-label='How often it followed, by reading'>" + g + "</svg>";
  }
  /* the market itself, colored where his lists stood far to one side: whether the warnings came before the falls is seen at once */
  function line(t, h) {
    var a = t.hist, D = a.step || 7, n = a.v.length, s = Math.max(0, Math.ceil((9496 - a.d0) / D)), W = 600, H = h || 128, g = "", P = a.p || [], i; if (n - s < 60) s = 0;       // from 1996 where it exists
    while (s < n && !ok(P[s])) s++;
    var z = P.slice(s).filter(ok), lg = z.length && Math.min.apply(null, z) > 0 && !/^(us2y|us10y|credit|cpi|rec)$/.test(t.s), f = function (v) { return lg ? Math.log(v) : v; };
    if (z.length < 30) return "";
    var lo = Math.min.apply(null, z.map(f)), hi = Math.max.apply(null, z.map(f)), X = function (k) { return (k - s) / (n - 1 - s) * W; }, Y = function (v) { return 5 + (H - 24) * (hi - f(v)) / (hi - lo || 1); };
    var cH = t.bad ? ORANGE : BLUE, cL = t.bad ? BLUE : ORANGE, seg = { "0": "", "1": "", "-1": "" }, was = null, old = null;
    for (i = s; i < n; i++) { if (!ok(P[i])) { old = was = null; continue; } var c = !ok(a.v[i]) ? 0 : a.v[i] >= 80 ? 1 : a.v[i] <= 20 ? -1 : 0, q = X(i).toFixed(1) + " " + Y(P[i]).toFixed(1); if (old) { seg[c] += (was === c ? "L" : "M" + old + "L") + q; was = c; } old = q; }
    var y0 = new Date((a.d0 + s * D) * 864e5).getUTCFullYear(), y1 = new Date((a.d0 + n * D) * 864e5).getUTCFullYear(), e = y1 - y0 > 20 ? 5 : 2, yr = "";
    for (var y = Math.ceil((y0 + 1) / e) * e; y < y1; y += e) { var x = X((Date.UTC(y, 0, 1) / 864e5 - a.d0) / D); g += "<line x1='" + x.toFixed(1) + "' x2='" + x.toFixed(1) + "' y1='0' y2='" + (H - 16) + "' stroke='rgba(127,140,165,.14)'/>"; yr += "<span style='position:absolute;left:" + (x / W * 100).toFixed(1) + "%;transform:translateX(-50%)'>" + y + "</span>"; }
    var path = function (d, c, w) { return d ? "<path d='" + d + "' fill='none' stroke='" + c + "' stroke-width='" + w + "' stroke-linejoin='round' vector-effect='non-scaling-stroke'/>" : ""; }, dot = function (c, w) { return "<i style='display:inline-block;width:14px;height:3px;border-radius:2px;background:" + c + ";vertical-align:middle;margin:0 5px 0 " + (w ? "12px" : "0") + "'></i>"; };
    return "<div style='font-size:12px;color:" + GREY + ";margin-bottom:4px'>" + esc(NAMES[t.s] || "The market") + ", with your lists: " + dot(cH) + esc(low(t.hi)) + dot(cL, 1) + esc(low(t.lo)) + "</div><svg viewBox='0 0 " + W + " " + (H - 16) + "' preserveAspectRatio='none' style='width:100%;height:" + (H - 16) + "px;display:block' role='img' aria-label='The market since " + y0 + ", colored where your lists stood far to one side'>" + g + path(seg[0], "#6b7280", 1.4) + path(seg[1], cH, 2.4) + path(seg[-1], cL, 2.4) + "</svg><div style='position:relative;height:15px;font-size:11px;color:" + GREY + "'>" + yr + "</div>";
  }
  function href(id) { return "/barometers.html#l=" + encodeURIComponent(id); }
  /* the name he gave a list, where he gave one (jh-names.js) */
  function ln(id, usual) { return root.JHNames && root.JHNames.ln ? root.JHNames.ln(String(id), usual) : usual; }
  function lists(t, n) {
    var s = side(t) || 1, L = t.lists.slice().sort(function (a, b) { return (b[4] === s) - (a[4] === s) || /predict/i.test(b[2]) - /predict/i.test(a[2]) || !!b[4] - !!a[4]; });
    var one = function (x) { return "<a href='" + href(x[0]) + "' title='" + esc(x[2]) + "' style='display:flex;gap:8px;align-items:baseline;padding:5px 9px;border:1px solid rgba(127,140,165,.25);border-radius:8px;text-decoration:none;color:#c3c8d2;font-size:12.5px;line-height:1.35'><b style='color:#e8ebf1;font:700 11px/1.4 IBM Plex Mono,Consolas,monospace'>" + esc(x[1]) + "</b><span>" + esc(ln(x[0], x[3])) + "</span></a>"; };
    var yes = t.lists.filter(function (x) { return x[4] === 1; }).length, no = t.lists.filter(function (x) { return x[4] === -1; }).length;
    return "<div style='display:flex;flex-wrap:wrap;gap:6px;margin-top:8px'>" + L.slice(0, n).map(one).join("") + "</div>" + (L.length > n ? "<details style='margin-top:6px'><summary style='cursor:pointer;color:" + BLUE + ";font-size:12.5px'>All " + L.length + " lists" + "</summary><div style='display:flex;flex-wrap:wrap;gap:6px;margin-top:6px'>" + L.slice(n).map(one).join("") + "</div></details>" : "");
  }
  function ideas(t) { return (t.ideas || []).slice(0, 2).map(function (z) { return "<div style='margin-top:8px;padding:7px 11px;border-left:3px solid " + ORANGE + ";background:rgba(255,148,88,.08);border-radius:0 8px 8px 0;font-size:13px'><b>Your idea, true today: " + esc(z.q) + ".</b> " + esc(z.who || "") + " " + esc(z.does || "") + (ok(z.k) && z.n ? ": " + z.k + " of " + z.n + " times" + (ok(z.base) ? ", against " + (z.base <= 1 ? pct(z.base) : Math.round(z.base) + "%") + " in calm times" : "") : "") + "</div>"; }).join(""); }
  function helps(e, T) {
    var q = e && e.topic; if (!q || !q.adds || !ok(q.both)) return "";
    var t = T[q.id], f = FALL[t.o], v = function (x) { return f ? pct(x) : (x >= 0 ? "+" : "−") + Math.abs((Math.exp(x) - 1) * 100).toFixed(1) + "%"; };
    return "<div style='margin-top:10px;padding:8px 12px;border-radius:8px;background:rgba(111,178,255,.09);font-size:13px'><b>They add to this engine.</b> Its " + esc(e.what) + " " + (f ? "alone puts the chance that " + esc(t.hit.replace("fell", "falls").replace("began", "begins")) + " at <b>" : "alone points to <b>") + v(q.alone) + "</b>. Read together with your " + t.n + " " + (NAMES_L[q.id] || "") + "lists: <b>" + v(q.both) + "</b>. The gain held before " + q.cut + " and since.</div>";
  }
  /* the two crashes he tested his lists on, in a line, with today and the times nothing followed. crash: crashes.py's document of these lists' tickers */
  function crash(t) {
    var c = t.crash, late = c && c.since > 3 && c.then && (ok(c.then["2008"]) || ok(c.then.Covid)), a = c && (late ? c.then : c.at) || {}, wk = late ? c.since + " weeks after the " : ""; if (!c || c.how !== "share" || !ok(c.now) || !ok(a["2008"]) && !ok(a.Covid)) return "";
    var hi = Math.max.apply(null, [c.now, a["2008"] || 0, a.Covid || 0, c.usual || 0]) * 1.12, row = function (n, v, k) { return ok(v) ? "<span style='color:" + GREY + "'>" + n + "</span><i style='display:block;height:8px;border-radius:0 3px 3px 0;background:" + k + ";width:" + (v / hi * 100).toFixed(1) + "%'></i><b style='text-align:right'>" + Math.round(v) + "%</b>" : ""; };
    return "<div style='margin-top:12px;font-size:12.5px'><div style='color:#c3c8d2;margin-bottom:4px'>Tickers of these lists that had turned the way they go in a crash</div><div style='display:grid;grid-template-columns:auto minmax(0,1fr) 40px;gap:4px 10px;align-items:center;max-width:520px'>" + row(wk ? wk + "2007 top" : "At the 2007 top", a["2008"], "#e76624") + row(wk ? wk + "2020 top" : "At the 2020 top", a.Covid, "#fcd34d") + row(wk ? "Today, " + c.since + " weeks after the last" : "Today", c.now, BLUE) + row("A usual week", c.usual, "#6b7280") + "</div>" + (c.later && c.later[0] ? "<div style='color:" + GREY + ";margin-top:5px'>Outside those two it stood this high " + c.later[0] + " times since " + c.later[3] + ". A fall of 10% or more followed " + c.later[1] + " of them within 26 weeks.</div>" : "") + "</div>";
  }
  /* why it moves (depth.py): the story with the most of its signs in place, what follows it, and the other stories that could explain it */
  function because(w) { var i = w.say.indexOf(". "); return i < 0 ? "" : w.say.slice(i + 2); }
  function why(w, own) {
    if (!w) return "";
    var c = w.tone < 0 ? ORANGE : w.tone > 0 ? BLUE : "#fcd34d", f = w.test && w.test.f, cell = function (n, x) { return "<div style='min-width:0'><div style='font-size:12px;color:" + GREY + "'>" + n + "</div><div>" + esc(x) + "</div></div>"; }, sign = "";
    for (var i = 0; i < w.of; i++) sign += "<i style='display:inline-block;width:13px;height:8px;border-radius:2px;margin-right:3px;background:" + (i < w["for"] ? c : "#2a2f3a") + "'></i>";
    return "<div class='jh-we-why' style='margin:0 0 16px;padding:12px 16px;border-radius:9px;background:rgba(127,140,165,.09)'>" +
      (own ? "<div style='font-size:12.5px;color:#a7adba'>Your list <a href='" + href(own.id) + "' style='color:" + BLUE + "'>" + esc(own.list.replace(/[.:\s]+$/, "")) + "</a> says: " + esc(low(w.say.split(". ")[0])) + "</div>" : "<div style='font-size:12.5px;color:#a7adba'>" + (w.sure ? "What most likely stands behind it" : "The closest reason, with little behind it") + "</div>") +
      "<div style='font-size:20px;font-weight:700;line-height:1.3;color:" + c + "'>" + esc(w.n) + "</div><div style='margin:3px 0 0'>" + (w.mean ? esc(because(w)) + " " : "") + esc(w.what) + "</div>" +
      "<div style='margin:9px 0 0;font-size:13px'><b>" + w["for"] + " of " + w.of + "</b> signs are in place <span style='margin-left:6px'>" + sign + "</span></div><div style='font-size:13px;color:#c3c8d2;margin-top:3px'>" + esc(w.yes.join(". ")) + (w.yes.length ? "." : "") + (w.no.length ? " <span style='color:" + GREY + "'>Against it: " + esc(w.no.map(low).join("; ")) + ".</span>" : "") + "</div>" +
      "<div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,190px),1fr));gap:8px 22px;margin-top:11px;font-size:13.5px'>" + cell("What usually comes next", w.next) + cell("Stocks", w.stocks) + cell("Credit", w.credit) + cell("The dollar", w.dollar) + "</div>" +
      (f && ok(f[1][2]) ? "<div style='margin-top:10px;font-size:13px;color:#c3c8d2'>When this much of it was in place the S&amp;P 500 fell 10% or more within half a year <b>" + pct(f[1][2]) + "</b> of the time since 2008, against " + pct(f[1][3]) + " in any week" + (ok(f[0][2]) ? ", and " + pct(f[0][2]) + " against " + pct(f[0][3]) + " before" : "") + ". That is " + f[1][1] + " separate times since 2008, and the signs were picked with those years in view.</div>" : "") +
      (w["else"] && w["else"].length ? "<details style='margin-top:8px'><summary style='cursor:pointer;color:" + BLUE + ";font-size:13px'>Other reasons it could have</summary><ul style='margin:6px 0 0;padding-left:20px;font-size:13px;color:#c3c8d2'>" + w["else"].map(function (x) { return "<li>" + esc(x[0]) + ": " + x[2] + " of " + x[3] + " signs. It would be so because " + esc(x[1]) + ".</li>"; }).join("") + "</ul></details>" : "") + "</div>";
  }
  function full(t, e, T) {
    return "<div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,330px),1fr));gap:14px 30px'><div style='min-width:0'><div style='color:#a7adba;font-size:13px'>" + esc(t.q) + "</div><div style='font-size:21px;font-weight:700;line-height:1.25;color:" + color(t) + "'>" + esc(say(t)) + "</div>" + bar(t) + "<p style='margin:8px 0 0;font-size:13.5px'>" + proof(t) + "</p>" + helps(e, T) + ideas(t) + "</div><div style='min-width:0'>" + line(t) + "<div style='margin-top:10px'>" + odds(t) + "</div></div></div>" + lists(t, 8);
  }
  /* on an engine's page: the answer beside the market's line, the odds and the lists one press away, open where the link held up or helps the engine */
  function brief(t, e, T) {
    var open = t.v === "held" || (e && e.topic && e.topic.adds && e.topic.id === t.id);
    return "<div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,330px),1fr));gap:10px 30px'><div style='min-width:0'><div style='color:#a7adba;font-size:13px'>" + esc(t.q) + "</div><div style='font-size:21px;font-weight:700;line-height:1.25;color:" + color(t) + "'>" + esc(say(t)) + "</div>" + bar(t) + "<p style='margin:8px 0 0;font-size:13.5px'>" + proof(t) + "</p>" + helps(e, T) + ideas(t) + "</div><div style='min-width:0'>" + line(t) + crash(t) + "</div></div><details" + (open ? " open" : "") + " style='margin-top:10px'><summary style='cursor:pointer;color:" + BLUE + ";font-size:13px'>The " + (t.n > 1 ? t.n + " lists" : "list") + " behind it, and how often it followed</summary><div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,330px),1fr));gap:4px 30px;margin-top:4px'><div style='min-width:0'>" + lists(t, 8) + "</div><div style='min-width:0;margin-top:8px'>" + odds(t) + "</div></div></details>";
  }
  function small(t) {
    var k = fifth(t.now), p = t.odds[1][1][k][0], u = t.odds[1][0][0], l = t.lists.filter(function (x) { return x[4] === (side(t) || 1); })[0] || t.lists[0];
    return "<div style='min-width:0;padding:10px 12px;border:1px solid rgba(127,140,165,.22);border-radius:9px'><div style='color:#a7adba;font-size:12.5px'>" + esc(t.q) + "</div><div style='font-weight:700;color:" + color(t) + "'>" + esc(say(t)) + "</div>" + bar(t) + "<div style='font-size:12px;color:" + GREY + "'>" + (ok(p) ? "After readings like this " + esc(t.hit) + " " + pct(p) + " of the time since " + t.cut + ", usual " + pct(u) + "." : "") + (t.v === "held" ? " Held up in both periods." : t.v === "leans" ? " Leaned the right way in both." : "") + "</div>" + (t.why ? "<div style='font-size:12.5px;color:#c3c8d2;margin-top:3px'>" + esc(t.why.mean ? because(t.why) : t.why.say.split(". ").slice(1).join(". ")) + "</div>" : "") + (l ? "<a href='" + href(l[0]) + "' style='font-size:12px;color:" + BLUE + "'>" + t.n + " lists, first " + esc(l[1]) + "</a>" : "") + "</div>";
  }
  /* ---- the engine's reading without his lists and with them (plug.py) ---- */
  var CALLS = { spx: "the S&P 500", world: "stocks outside the US", em: "emerging-market stocks", btc: "Bitcoin", gold: "gold", oil: "oil", copper: "copper", cpi: "inflation", credit: "credit stress", us10y: "the 10-year yield", us2y: "the 2-year yield", dxy: "the dollar", eur: "the euro", jpy: "the dollar against the yen", nikkei: "Japan's stocks", hsi: "Hong Kong's stocks" };
  function pct1(v) { return ok(v) ? pct(v) : "–"; }
  function two(a, b, c) {
    var row = function (n, v, k, w) { return "<span style='color:#a7adba'>" + n + "</span><span style='height:10px;border-radius:5px;background:rgba(127,140,165,.16);overflow:hidden'><i style='display:block;height:10px;border-radius:5px;background:" + k + ";width:" + Math.max(1, Math.min(100, v)).toFixed(1) + "%'></i></span><b style='text-align:right;color:" + w + "'>" + Math.round(v) + "</b>"; };
    return "<div style='display:grid;grid-template-columns:auto minmax(0,1fr) 34px;gap:6px 10px;align-items:center;margin:8px 0;font-size:13px'>" + row("Without your lists", a, "#7d8494", "#c3c8d2") + row("With your lists", b, c, c) + "</div>";
  }
  /* both readings since 1996, the falls of 10% and more shaded */
  function twoLines(h, falls, turn, c) {
    if (!h || !h.d || h.d.length < 60) return "";
    var W = 600, H = 120, d = h.d, d0 = d[0], d1 = d[d.length - 1], X = function (x) { return (x - d0) / (d1 - d0 || 1) * W; }, Y = function (v) { return 4 + (H - 8) * (1 - (turn ? 100 - v : v) / 100); }, g = "", yr = "";
    (falls || []).forEach(function (f) { var a = Date.parse(f[0]) / 864e5, b = Date.parse(f[1]) / 864e5; if (b > d0) g += "<rect x='" + X(Math.max(a, d0)).toFixed(1) + "' width='" + Math.max(1.5, X(b) - X(Math.max(a, d0))).toFixed(1) + "' y='0' height='" + H + "' fill='rgba(255,148,88,.17)'/>"; });
    var y0 = new Date(d0 * 864e5).getUTCFullYear(), y1 = new Date(d1 * 864e5).getUTCFullYear(), e = y1 - y0 > 20 ? 5 : 2;
    for (var y = Math.ceil((y0 + 1) / e) * e; y < y1; y += e) yr += "<span style='position:absolute;left:" + (X(Date.UTC(y, 0, 1) / 864e5) / W * 100).toFixed(1) + "%;transform:translateX(-50%)'>" + y + "</span>";
    var path = function (v, k, w) { var s = "", on = 0; for (var i = 0; i < d.length; i++) { if (!ok(v[i])) { on = 0; continue; } s += (on ? "L" : "M") + X(d[i]).toFixed(1) + " " + Y(v[i]).toFixed(1); on = 1; } return "<path d='" + s + "' fill='none' stroke='" + k + "' stroke-width='" + w + "' stroke-linejoin='round' vector-effect='non-scaling-stroke'/>"; };
    var key = function (k, n) { return "<span style='white-space:nowrap'><i style='display:inline-block;width:14px;height:3px;border-radius:2px;background:" + k + ";vertical-align:middle;margin-right:5px'></i>" + n + "</span>"; };
    return "<div style='display:flex;flex-wrap:wrap;gap:2px 14px;font-size:12px;color:" + GREY + ";margin-bottom:4px'>" + key("#7d8494", "Without your lists") + key(c, "With your lists") + (falls ? key("rgba(255,148,88,.45)", "S&amp;P 500 falling 10% or more") : "") + "</div><svg viewBox='0 0 " + W + " " + H + "' preserveAspectRatio='none' style='width:100%;height:" + H + "px;display:block' role='img' aria-label='The reading since " + y0 + ", without your lists and with them'>" + g + path(h.own, "#7d8494", 1.3) + path(h.with, c, 1.8) + "</svg><div style='position:relative;height:15px;font-size:11px;color:" + GREY + "'>" + yr + "</div>";
  }
  function plugOne(t, falls) {
    var f = !!FALL[t.o], turn = t.sign < 0, n = t.now || {}, v = function (x) { return turn ? 100 - x : x; }, a = v(n.own_place), b = v(n.place), c = f ? (b >= 60 ? ORANGE : b <= 40 ? BLUE : "#e8ebf1") : (b >= 50 ? BLUE : ORANGE), q = t.test && t.test.since || [], num = function (x) { return Math.abs(x) >= 1000 ? Math.round(x).toLocaleString("en-US") : Math.abs(x) >= 10 ? x.toFixed(1) : String(Math.round(x * 100) / 100); };
    var into = t.kind === "in", tag = f && into && t.what === "crisis score" ? "In its score" : into ? "In its warning" : "Beside its reading";
    var h = "<div style='min-width:0'><div style='display:flex;flex-wrap:wrap;gap:4px 10px;align-items:baseline'><b style='font-size:15px'>" + esc(t.name) + "</b><span style='font-size:12px;padding:1px 8px;border-radius:9px;background:" + (into ? "rgba(111,178,255,.16);color:" + BLUE : "rgba(127,140,165,.16);color:#c3c8d2") + "'>" + tag + "</span></div>";
    h += "<div style='font-size:12.5px;color:#a7adba;margin-top:2px'>" + (f ? "How strongly it warns of a fall, 0 to 100 against its own past" : "How far it favors " + esc(t.class ? "this market" : CALLS[t.o.replace("-", "")] || "it") + ", 0 to 100 against its own past") + "</div>";
    if (ok(a) && ok(b)) h += two(a, b, c);
    if (t.what === "crisis score" && ok(n.own)) h += "<div style='font-size:13px'>The score itself: <b>" + num(n.own) + "</b> without them, <b style='color:" + c + "'>" + num(n.score) + "</b> with them.</div>";
    if (ok(n.odds)) h += "<div style='font-size:13.5px'>From here the S&amp;P 500 fell 10% or more within 26 weeks <b>" + pct1(n.odds) + "</b> of the time with your lists in it, " + pct1(n.own_odds) + " without them. The usual is " + pct1(t.usual) + ".</div>";
    if (ok(q[0]) && ok(q[1])) h += "<div style='font-size:13px;color:#c3c8d2;margin-top:6px'>The test since 2011: shown a week " + (f ? "before a fall and a quiet one" : "before a rise and one before a drop") + ", it told them apart <b>" + Math.round(q[0]) + "</b> times in 100 alone and <b>" + Math.round(q[1]) + "</b> with your lists. Guessing gives 50.</div>";
    if (t.live && t.live[2] >= 120 && ok(t.live[1])) h += "<div style='font-size:12.5px;color:" + GREY + ";margin-top:3px'>Live since Dec 27, 2026: " + Math.round(t.live[0]) + " alone, " + Math.round(t.live[1]) + " with them.</div>";
    var L = (t.lists || []).filter(function (x) { return Math.abs(x[4]) >= .05; });
    if (L.length) h += "<div style='display:flex;flex-wrap:wrap;gap:6px;margin-top:8px'>" + L.map(function (x) { var up = (turn ? -x[4] : x[4]) > 0; return "<a href='" + href(x[0]) + "' title='" + esc(x[2]) + "' style='padding:3px 9px;border:1px solid rgba(127,140,165,.25);border-radius:8px;text-decoration:none;color:#c3c8d2;font-size:12.5px'><b style='color:" + (up === f ? ORANGE : BLUE) + "'>" + (up ? "▲" : "▼") + "</b> " + esc(x[2]) + "</a>"; }).join("") + "</div>";
    return h + "</div>";
  }
  function plugs(p) {
    var T = p && p.targets || {}, all = Object.keys(T).map(function (k) { return T[k]; }), on = all.filter(function (t) { return t.on && t.now; }).sort(function (a, b) { return (b.kind === "in") - (a.kind === "in"); }), seen = {}, off = all.filter(function (t) { if (t.on && t.now) return false; if (t.class) { if (seen[t.class]) return false; seen[t.class] = 1; } return true; });
    if (!all.length) return "";
    var box = function (t) { var c = FALL[t.o] ? ORANGE : BLUE, g = twoLines(t.hist, FALL[t.o] ? p.falls : null, t.sign < 0, c); return "<div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,330px),1fr));gap:10px 30px;padding:12px 0;border-top:1px solid rgba(127,140,165,.18)'>" + plugOne(t) + (g ? "<div style='min-width:0'>" + g + "</div>" : "") + "</div>"; };
    var no = off.map(function (t) { var q = t.test && t.test.since || []; return "<li>" + esc(t.class || t.name) + (ok(q[0]) && ok(q[1]) ? ": " + Math.round(q[0]) + " in 100 alone, " + Math.round(q[1]) + " with them" : "") + (t.why ? ", " + esc(t.why) : "") + "</li>"; }).join("");
    return "<div class='jh-we-plug' style='margin:14px 0 18px;padding-bottom:14px;border-bottom:1px solid rgba(127,140,165,.28)'><div style='font-size:17px;font-weight:700'>" + (on.length ? "This engine without your lists, and with them" : "Your lists were tested in this engine and left out") + "</div>" + on.slice(0, 3).map(box).join("") + (on.length > 3 ? "<details><summary style='cursor:pointer;color:" + BLUE + ";font-size:13px'>" + (on.length - 3) + " more</summary>" + on.slice(3).map(box).join("") + "</details>" : "") +
      (off.length ? "<details" + (on.length ? "" : " open") + " style='margin-top:6px'><summary style='cursor:pointer;color:" + BLUE + ";font-size:13px'>Tested and left out: " + off.length + "</summary><ul style='margin:6px 0 0;padding-left:20px;font-size:13px;color:#c3c8d2'>" + no + "</ul></details>" : "") + "</div>";
  }
  function rank(t) { return (t.v === "held" ? 0 : t.v === "leans" ? 100 : 200) - Math.abs(t.now - 50); }
  function plan(doc, edge, at) {
    var T = {}; (doc && doc.topics || []).forEach(function (t) { if (ok(t.now)) T[t.id] = t; });
    var ids = ((doc && doc.pages || {})[at] || []).filter(function (k) { return T[k]; });
    var e = (edge && edge.engines || []).filter(function (x) { return x.page === at; })[0], all = ids.length > 5;
    if (all) ids.sort(function (a, b) { return rank(T[a]) - rank(T[b]); });
    if (e && e.topic && e.topic.adds && T[e.topic.id]) ids = [e.topic.id].concat(ids.filter(function (k) { return k !== e.topic.id; }));      // the subject its lists were shown to help with
    return { T: T, ids: ids, e: e, all: all };
  }
  function first(doc, edge, at) { var p = plan(doc, edge, at); return p.T[p.ids[0]]; }
  function html(doc, edge, at, plug) {
    var p = plan(doc, edge, at), T = p.T, ids = p.ids, e = p.e, all = p.all; if (!ids.length) return "";
    var first = ids[0], rest = ids.slice(1), grid = "<div style='display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,270px),1fr));gap:10px;margin-top:12px'>";
    return "<section class='jh-we' id='jh-we' data-jh-chrome='1' style='margin:14px 0;padding:14px 18px;border:1px solid rgba(127,140,165,.28);border-left:3px solid " + color(T[first]) + ";border-radius:10px;background:#0f1218;font:14px/1.5 Inter,system-ui,sans-serif;color:#e8ebf1;text-align:left'><div style='font-size:12px;color:#a7adba;margin-bottom:6px'>What your watchlists say here <span style='color:" + GREY + "'>· " + T[first].n + " lists read as one</span></div>" + why(doc.why && doc.why[at] || T[first].why, doc.why && doc.why[at]) + plugs(plug) + brief(T[first], plug ? null : e, T) +
      (rest.length ? all ? "<details style='margin-top:12px'><summary style='cursor:pointer;color:" + BLUE + "'>The other " + rest.length + " subjects of your lists</summary>" + grid + rest.map(function (k) { return small(T[k]); }).join("") + "</div></details>" : grid + rest.map(function (k) { return small(T[k]); }).join("") + "</div>" : "") + "</section>";
  }
  var api = { version: "2.5.0", why: why, html: html, page: page, say: say, proof: proof, small: small, full: full, brief: brief, strip: strip, crash: crash, color: color, side: side, rank: rank, plugs: plugs };
  root.JHWatchEdge = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (!root.document) return;
  function get(u) { return fetch(u).then(function (r) { if (!r.ok) throw 0; return r.json(); }); }
  /* one line under the title where the engine's own pictures stand before the panel: the answer, and the way to it */
  function strip(t) {
    var b = t.odds[1], p = b[1][fifth(t.now)][0];
    return "<a href='#jh-we' class='jh-we-top' data-jh-chrome='1' style='display:flex;flex-wrap:wrap;align-items:center;gap:4px 14px;margin:12px 0;padding:9px 14px;border:1px solid rgba(127,140,165,.28);border-left:3px solid " + color(t) + ";border-radius:9px;background:#0f1218;font:13.5px/1.45 Inter,system-ui,sans-serif;color:#c3c8d2;text-decoration:none;text-align:left'><span>Your " + (t.n > 1 ? t.n + " lists" : "list") + " on this</span><b style='font-size:15px;color:" + color(t) + "'>" + esc(say(t)) + "</b><span style='display:inline-block;position:relative;width:110px;height:6px;border-radius:3px;background:rgba(127,140,165,.28)'><i style='position:absolute;left:" + t.now + "%;top:-4px;height:14px;width:4px;margin-left:-2px;border-radius:2px;background:" + color(t) + "'></i></span><b style='color:#e8ebf1'>" + Math.round(t.now) + "</b>" + (ok(p) ? "<span>" + esc(t.hit) + " " + pct(p) + " of the time after readings like this, usual " + pct(b[0][0]) + "</span>" : "") + "<span style='color:" + BLUE + "'>See the lists ↓</span></a>";
  }
  /* right under the page's title and its first lines, whatever the page is built of */
  var BIG = "section:not(.jh-we),table,canvas,article,[class*=card],[class*=panel],[class*=grid],[class*=chart],[class*=tile],[id*=chart]", ROOM = "main, .container, .wrap, .page, .shell, #app, #root";
  function seat(d) {
    var h = [].filter.call(document.querySelectorAll("h1"), function (x) { return x.offsetHeight && !x.closest("nav,footer,dialog,.jhnav-drawer"); })[0], p = h, q, room;
    if (!h) { room = document.querySelector(ROOM); if (!room || !room.offsetHeight) return false; room.insertBefore(d, room.firstChild); return true; }
    while ((q = p.parentElement) && q !== document.body) {
      var row = /flex|grid/.test(getComputedStyle(q).display) && !/column/.test(getComputedStyle(q).flexDirection);
      if (q.matches(ROOM) && !row || !row && q.querySelector(BIG)) break;
      p = q;
    }
    while (p.nextElementSibling && /^(P|SMALL|NAV)$/.test(p.nextElementSibling.tagName) && p.parentElement !== document.body) p = p.nextElementSibling;          // the lines that say what the page is stay with its title
    if (p.parentElement === document.body) {
      room = [].filter.call(document.querySelectorAll(ROOM), function (x) { return !x.contains(p) && !p.contains(x) && x.offsetHeight; })[0];
      if (room) { room.insertBefore(d, room.firstChild); return true; }
      d.style.margin = "14px auto"; d.style.maxWidth = "min(1400px, calc(100% - 32px))";
    }
    p.parentNode.insertBefore(d, p.nextSibling); return true;
  }
  /* pictures stand above the title itself: the line goes over the first of them */
  function over(up) {
    if (up.getBoundingClientRect().top + scrollY <= 900) return;
    var big = [].filter.call(document.querySelectorAll("section,[class*=jev],[class*=glance],[class*=map]"), function (x) { var r = x.getBoundingClientRect(); return r.height > 200 && r.width > 280 && !x.contains(up) && !x.closest("nav,.jh-we"); }).sort(function (x, y) { return x.getBoundingClientRect().top - y.getBoundingClientRect().top; })[0];
    if (big) { while (big.parentElement !== document.body && !big.parentElement.contains(up) && Math.abs(big.parentElement.getBoundingClientRect().top - big.getBoundingClientRect().top) < 40) big = big.parentElement; big.parentNode.insertBefore(up, big); if (big.parentElement === document.body) { up.style.margin = "12px auto"; up.style.maxWidth = Math.round(big.getBoundingClientRect().width) - 32 + "px"; } }
  }
  /* the block that holds the engine's own first picture: the largest piece of the page around it that is still one block, no taller than a screen and a
   * half, with the page's other blocks above and below it. The panel goes right after it. */
  var PIC = "svg,canvas,.jev,[class*=heatmap],[class*=treemap],[class*=hmap],[class*=heat-],[class*=tmap],[id*=heatmap],[id*=treemap],#map,#s-map,#s-bars,#s-rank", NOT = "nav,footer,header,dialog,aside,button,a,.jh-we,.jh-we-top,.jhnav-drawer,.jlh,[id*=long-view],[data-jh-rail],table";
  function own(up) {
    var h1 = [].filter.call(document.querySelectorAll("h1"), function (x) { return x.offsetHeight; })[0], top = h1 ? h1.getBoundingClientRect().top - 40 : -1e9, W = document.documentElement.clientWidth;
    var pics = [].map.call(document.querySelectorAll(PIC), function (x) { return [x, x.getBoundingClientRect()]; }).filter(function (p) { var r = p[1]; return r.width >= Math.min(260, W * .6) && r.height >= 110 && r.top >= top && !p[0].closest(NOT) && !(p[0].parentElement && p[0].parentElement.closest("svg")); }).sort(function (x, y) { return x[1].top - y[1].top; });
    if (!pics.length) return null;
    var p = pics[0][0].closest(".jev") || pics[0][0], from = (up && up.parentNode ? up : h1 || p).getBoundingClientRect().top; if (pics[0][1].top - from > 2600) return null;
    if (p.matches(".jev")) return p;
    for (var best = null, q = p; q && q !== document.body && !(up && q.contains(up)) && !(h1 && q.contains(h1)); q = q.parentElement) {
      var room = q.parentElement, cs = room && getComputedStyle(room), r = q.getBoundingClientRect(); if (!room || r.height > 1350) break;
      var flow = /^(block|flow-root|inline-block)$/.test(cs.display) || /flex/.test(cs.display) && /^column/.test(cs.flexDirection) || /grid/.test(cs.display) && cs.gridTemplateColumns.split(" ").length < 2;
      if (flow && r.width >= room.clientWidth * .8 && r.width >= W * .5) best = q;
    }
    return best;
  }
  /* no picture of the page's own: what the page says first (its figures, its short lists) keeps the first screen, and the panel follows it */
  function below(up) {
    for (var q = up, end = up.getBoundingClientRect().bottom + 950, n; (n = q.nextElementSibling) && !n.matches("footer,script") && n.getBoundingClientRect().bottom <= end;) q = n;
    return q;
  }
  function mount() {
    var at = page(location.pathname); if (at === "barometers" || root.JHWatchEdgeOn || /[?&]embed=/.test(location.search)) return;   // one section of a page shown inside another keeps its room for its own figures
    root.JHWatchEdgeOn = 1;                                                          // a page that loads this file twice still gets one panel
    Promise.all([get(TOPICS).then(function (d) { return Promise.all([d, (d.plug || []).indexOf(at) >= 0 ? get(PLUG + at + ".json").catch(function () { return null; }) : null]); }), get(EDGE).catch(function () { return null; })]).then(function (a) {
      a = [a[0][0], a[1], a[0][1]];
      var h = html(a[0], a[1], at, a[2]); if (!h || document.querySelector(".jh-we")) return;
      var d = document.createElement("div"), n = 0; d.innerHTML = h; d = d.firstChild; d.jhFirst = first(a[0], a[1], at);
      (function put() {                                                             // a page that draws itself late, or draws itself again, gets it back
        var up = document.querySelector(".jh-we-top"), t = d.jhFirst;
        if (!up && t) { up = document.createElement("div"); up.innerHTML = strip(t); up = up.firstChild; up.onclick = function (e) { e.preventDefault(); d.scrollIntoView({ behavior: "smooth", block: "start" }); }; if (seat(up)) over(up); else up = null; }
        var jev = document.querySelector(".jev"); if (jev && jev.offsetHeight > 200 && document.contains(d) && d.compareDocumentPosition(jev) & 4 && own(up) === jev) d.remove();   // the engine's picture came after the panel did
        if (!document.contains(d)) {
          var b = own(up), same = b && b === d.jhAt && Math.abs(b.offsetHeight - d.jhTall) < 40; d.jhAt = b; d.jhTall = b ? b.offsetHeight : 0;
          if (b && (same || n > 3)) { b.parentNode.insertBefore(d, b.nextSibling); if (b.parentElement === document.body) { d.style.margin = "14px auto"; d.style.maxWidth = "min(1400px, calc(100% - 32px))"; } }
          else if (n > 5) { if (up && up.parentNode) { b = below(up); b.parentNode.insertBefore(d, b.nextSibling); } else seat(d); }
          if (up && document.contains(up) && document.contains(d) && d.compareDocumentPosition(up) & 4) { b = b && b.parentNode ? b : d; b.parentNode.insertBefore(up, b); }          // the line never stands under the panel it points to
          if (document.contains(d)) document.body.setAttribute("data-jh-we", at);
        }
        if (n++ < 12) setTimeout(put, n < 8 ? 900 : 3000);
      })();
    }).catch(function (x) { if (root.console) root.console.warn("watchlist lines:", x && x.message || x); });
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount); else mount();
})(typeof window !== "undefined" ? window : this);
