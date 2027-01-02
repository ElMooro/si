/* jh-explosive.js 1.0.0 - Most explosive (explosive.html): the stocks and funds whose pumps and dumps run the furthest.
   Reads /data/explosive.json, /data/explosive/record.json, /data/explosive/m/<n>.json (justhodl-explosive) and today's prices from the
   data proxy. Khalid, 2026-12-30: "tracks the stocks the most explosive stocks and etfs the ones that once they pump or dump. They pump
   or dump big". */
(function (root) {
  "use strict";
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev", UP = "#2fbf71", DN = "#ff5c6c";
  var KINDS = [["stock", "Stocks"], ["etf", "ETFs"], ["geared", "Leveraged and inverse"]];
  var SIZES = { stock: [["trade", "Easy to trade"], ["big", "Big companies"], ["all", "All, tiny ones too"], ["new", "New listings"]], etf: [["trade", "Easy to trade"], ["all", "All"], ["new", "New listings"]] };
  SIZES.geared = SIZES.etf;
  var SORTS = [["score", "Most explosive"], ["pump", "Biggest pumps"], ["dump", "Biggest dumps"], ["change", "Getting wilder"], ["often", "Most often"], ["cap", "Largest first"]];
  var MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" "), DAY = 864e5, ZERO = Date.UTC(1997, 11, 31);

  /* ---------------------------------------------------------------- words and numbers */
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function ok(v) { return typeof v === "number" && isFinite(v); }
  function pct(v, d) { if (!ok(v)) return "–"; var a = Math.abs(100 * v), t = a.toFixed(d == null ? (a < 9.95 ? 1 : 0) : d); if (a >= 1000) t = Math.round(a).toLocaleString("en-US"); return (+t === 0 ? "" : v < 0 ? "−" : "+") + t + "%"; }
  function pc(v, d) { return ok(v) ? "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + pct(v, d) + "</span>" : "<span class='mut'>–</span>"; }
  function plain(v, d) { return ok(v) ? Math.abs(100 * v).toFixed(d == null ? 0 : d) + "%" : "–"; }
  function money(m) { return !ok(m) ? "–" : m >= 1e6 ? "$" + (m / 1e6).toFixed(1) + "T" : m >= 1e3 ? "$" + (m / 1e3).toFixed(m >= 1e5 ? 0 : 1) + "B" : "$" + Math.round(m) + "M"; }
  function day(s, yr) { return s ? MON[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) + (yr === false ? "" : ", " + s.slice(0, 4)) : "–"; }
  function iso(n) { return new Date(ZERO + n * DAY).toISOString().slice(0, 10); }
  function many(n, w) { return n.toLocaleString("en-US") + " " + w + (n === 1 ? "" : "s"); }
  var SMALL = /^(INC|CORP|LTD|CO|NEW|ERA|RED|CAT|RUN|AIR|BIO|GAS|OIL|SUN|SEA|BAY|BIG|ONE|TWO|TOP|KEY|CAR|SKY|WEB|NET|LAB|FOR|AND|THE|OF|TO|IN|ON|UP|AT|BY|OLD|ALL|GO|FUND)$/;
  function nice(s) { s = String(s || ""); return /[a-z]{2}/.test(s) ? s : s.replace(/[A-Z]+/g, function (w) { return w.length > 3 || SMALL.test(w) ? w.charAt(0) + w.slice(1).toLowerCase() : w; }); }      // names come in capitals
  function objects(doc) { return doc.rows.map(function (a) { var o = {}; doc.fields.forEach(function (f, i) { o[f] = a[i]; }); o.change = ok(o.year) && ok(o.year_ago) && o.year_n >= 3 && o.year_ago_n >= 3 ? o.year / o.year_ago - 1 : null; o.often = (o.pumps + o.dumps) * 252 / Math.max(60, o.sessions); return o; }); }
  function crc(s) { var c = -1, i, k; for (i = 0; i < s.length; i++) { c ^= s.charCodeAt(i); for (k = 0; k < 8; k++) c = c & 1 ? c >>> 1 ^ 0xEDB88320 : c >>> 1; } return (c ^ -1) >>> 0; }
  function median(a) { if (!a.length) return null; a = a.slice().sort(function (x, y) { return x - y; }); var n = a.length; return n % 2 ? a[(n - 1) / 2] : (a[n / 2 - 1] + a[n / 2]) / 2; }

  /* ---------------------------------------------------------------- which names, in which order */
  function pick(rows, kind, size) {
    return rows.filter(function (r) {
      if (r.kind !== kind || r.t === "SPY") return false;
      if (size === "new") return r.score == null && r.dollars >= 10 && r.pumps + r.dumps >= 2;
      if (r.score == null || r.pumps < 3 || r.dumps < 3) return false;
      return size === "all" || r.dollars >= 10 && (kind !== "stock" || ok(r.cap) && r.cap >= (size === "big" ? 10000 : 300));
    });
  }
  function order(rows, by) {
    var f = by === "dump" ? function (r) { return -r.dump; } : function (r) { return r[by]; }, none = -Infinity;
    return rows.slice().sort(function (a, b) { var x = f(a), y = f(b); x = ok(x) ? x : none; y = ok(y) ? y : none; return y - x || (b.score || 0) - (a.score || 0) || (a.t < b.t ? -1 : 1); });
  }
  /* today's price moves the size of a move under way; a quote of the same day as the engine's last close adds nothing */
  function nyDay(ts) { try { return new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York" }).format(new Date(ts > 1e11 ? ts : ts * 1000)); } catch (e) { return ""; } }
  function today(q, asOf) { if (!q) return null; var c = +q.dayClose, p = +q.prevClose, at = +q.updatedTs; if (!(c > 0) || !(p > 0) || !(at > 0) || nyDay(at) <= asOf) return null; var v = c / p - 1; return Math.abs(v) < 9 ? v : null; }
  function sizeNow(r, live) { return r.now ? (1 + r.now_size) * (1 + (ok(live) ? live : 0)) - 1 : null; }
  function moving(rows, sign, live, fresh) {
    return rows.filter(function (r) { return r.now === sign && r.score >= 50; }).map(function (r) {
      var v = sizeNow(r, live && live[r.t]), best = sign > 0 ? Math.max(r.now_best, v) : Math.min(r.now_best, v), usual = sign > 0 ? r.pump : r.dump;
      return { r: r, v: v, best: best, usual: usual, share: Math.log(1 + best) / Math.log(1 + usual) };
    }).filter(function (x) { return x.v * sign > 0; }).sort(function (a, b) { return fresh && a.r.now_days !== b.r.now_days ? a.r.now_days - b.r.now_days : b.best * sign - a.best * sign; });
  }
  function sizing(r) { return ok(r.dump) ? 0.01 / Math.abs(r.dump) : null; }

  /* ---------------------------------------------------------------- pictures (width in px, so text keeps its size on a phone) */
  function hue(s) { return s >= 90 ? "#ff5a1f" : s >= 75 ? "#ff8b3d" : s >= 50 ? "#f0b45a" : s >= 25 ? "#9aa3b5" : "#6b7383"; }
  function hero(rows, W) {
    var phone = W < 620, L = phone ? 62 : 200, R = 8, H = 27, top = 24, big = Math.max.apply(null, rows.map(function (r) { return Math.max(r.pump || 0, -r.dump || 0); })), max = Math.min(1.2, Math.max(0.1, big * 1.25)), mid = L + (W - L - R) / 2, half = (W - L - R) / 2 - (phone ? 40 : 52);
    var X = function (v) { return Math.min(1, Math.abs(v) / max) * half; }, g = "", tick = max > 0.7 ? 0.25 : max > 0.3 ? 0.1 : 0.05, y = top, t;
    for (t = tick; t <= max; t += tick) [-1, 1].forEach(function (s) { g += "<line class='g' x1='" + (mid + s * X(t)).toFixed(1) + "' x2='" + (mid + s * X(t)).toFixed(1) + "' y1='" + (top - 4) + "' y2='" + (top + rows.length * H) + "'/>" + (phone && Math.round(t / tick) % 2 === 0 ? "" : "<text x='" + (mid + s * X(t)).toFixed(1) + "' y='13' text-anchor='middle'>" + (s < 0 ? "−" : "+") + Math.round(100 * t) + "%</text>"); });
    rows.forEach(function (r) {
      var sp = r.t === "SPY", yb = y + 5, h = H - 11, name = sp ? "S&P 500" : r.t;
      g += "<g data-t='" + esc(r.t) + "'><rect x='0' y='" + y + "' width='" + W + "' height='" + H + "' fill='" + (sp ? "#0c1626" : "transparent") + "'/><text class='lb' x='" + (phone ? 2 : 6) + "' y='" + (y + 17) + "'" + (sp ? " style='fill:#4da3ff'" : "") + ">" + esc(name) + "</text>";
      if (!phone && !sp) g += "<text x='66' y='" + (y + 17) + "'>" + esc(nice(r.name).slice(0, 18)) + "</text>";
      [[-1, r.dump, r.top_dump, DN], [1, r.pump, r.top_pump, UP]].forEach(function (q) {
        if (!ok(q[1])) return;
        var w = X(q[1]), b = X(q[2]), x = q[0] < 0 ? mid - w : mid;
        g += "<line x1='" + (mid + q[0] * w).toFixed(1) + "' x2='" + (mid + q[0] * b).toFixed(1) + "' y1='" + (yb + h / 2) + "' y2='" + (yb + h / 2) + "' stroke='" + q[3] + "' stroke-opacity='.45' stroke-width='2'/><rect x='" + x.toFixed(1) + "' y='" + yb + "' width='" + Math.max(1.5, w).toFixed(1) + "' height='" + h + "' rx='3' fill='" + q[3] + "'/>";
        g += "<text class='lb' x='" + (q[0] < 0 ? mid - half - 6 : mid + half + 6).toFixed(1) + "' y='" + (y + 17) + "' text-anchor='" + (q[0] < 0 ? "end" : "start") + "'>" + pct(q[1], 0) + "</text>";
      });
      g += "</g>"; y += H;
    });
    g += "<line class='z' x1='" + mid + "' x2='" + mid + "' y1='" + (top - 4) + "' y2='" + y + "'/>";
    return "<svg class='xp-svg' data-hero='" + rows.length + "' viewBox='0 0 " + W + " " + (y + 4) + "' role='img' aria-label='Usual dump and usual pump of the " + rows.length + " names'>" + g + "</svg>";
  }
  /* every move of one name: a bar at its start, as tall as the move; a log scale, so a double and a half are the same height */
  function moves(list, W, H, from, to) {
    var L = 58, R = 8, T = 10, B = 20, hi = 0.1, lo = -0.1;
    list.forEach(function (m) { var v = m[2] / 1000; if (v > hi) hi = v; if (v < lo) lo = v; });
    var a = Math.log(1 + hi) * 1.06, b = -Math.log(1 + Math.max(-0.985, lo)) * 1.06, Y = function (v) { return T + (H - T - B) * (a - Math.log(1 + v)) / (a + b); }, X = function (d) { return L + (W - L - R) * (d - from) / Math.max(1, to - from); }, g = "", v, y0, y1, y, step;
    [[0.05, 0.1, 0.2, 0.35, 0.5, 1, 2, 4, 9, 19, 49, 99], [-0.05, -0.1, -0.2, -0.35, -0.5, -0.75, -0.9, -0.97]].forEach(function (list) {
      var in_ = list.filter(function (q) { return q > 0 ? q <= hi * 1.03 : q >= lo * 1.03; }).reverse(), at = null;      // the furthest line first, then every one with room for its number
      in_.forEach(function (q) { var yq = Y(q); if (at != null && Math.abs(yq - at) < 26 || Math.abs(yq - Y(0)) < 14) return; at = yq; g += "<line class='g' x1='" + L + "' x2='" + (W - R) + "' y1='" + yq.toFixed(1) + "' y2='" + yq.toFixed(1) + "'/><text x='" + (L - 5) + "' y='" + (yq + 4).toFixed(1) + "' text-anchor='end'>" + pct(q, 0) + "</text>"; });
    });
    y0 = +iso(from).slice(0, 4) + 1; y1 = +iso(to).slice(0, 4); step = Math.max(1, Math.ceil((y1 - y0 + 1) * 44 / (W - L)));
    for (y = y0; y <= y1; y++) if ((y1 - y) % step === 0) { v = X((Date.UTC(y, 0, 1) - ZERO) / DAY); g += "<text x='" + v.toFixed(1) + "' y='" + (H - 5) + "' text-anchor='" + (v > W - 24 ? "end" : "middle") + "'>" + y + "</text>"; }
    list.forEach(function (m, i) { var p = m[2] / 1000, w = Math.max(1.6, X(m[1]) - X(m[0])), ya = Y(Math.max(0, p)), yb = Y(Math.min(0, p)); g += "<rect data-i='" + i + "' x='" + X(m[0]).toFixed(1) + "' y='" + ya.toFixed(1) + "' width='" + w.toFixed(1) + "' height='" + Math.max(1, yb - ya).toFixed(1) + "' fill='" + (p > 0 ? UP : DN) + "'" + (m[3] ? " stroke='#fff'" : "") + "/>"; });
    g += "<line class='z' x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "'/>";
    return "<svg class='xp-svg' data-moves='" + list.length + "' data-first='" + (list.length ? iso(list[0][0]) : "") + "' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='Every pump and dump by date and size'>" + g + "</svg>";
  }
  /* months: [month, pumps, dumps] -> bars up and down; yoy = change against the same month a year before */
  function marketRows(months, kind, view) {
    var k = kind === "etf" ? 4 : 1, by = {};
    months.forEach(function (m) { by[m[0]] = m; });
    return months.filter(function (m) { return ok(m[k]); }).map(function (m) {
      if (view !== "yoy") return [m[0], m[k], -m[k + 1]];
      var p = by[(+m[0].slice(0, 4) - 1) + m[0].slice(4)];
      return p && ok(p[k]) ? [m[0], m[k] - p[k], m[k + 1] - p[k + 1]] : null;
    }).filter(Boolean);
  }
  function market(rows, W, H, yoy) {
    var L = 40, R = 6, T = 10, B = 20, all = [], g = "", n = rows.length;
    rows.forEach(function (r) { if (yoy) all.push(r[1] + r[2]); else all.push(r[1], r[2]); });
    var hi = Math.max.apply(null, all.concat(1)), lo = Math.min.apply(null, all.concat(-1)), Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); }, bw = (W - L - R) / n, step = Math.max(hi, -lo) > 120 ? 50 : Math.max(hi, -lo) > 60 ? 25 : Math.max(hi, -lo) > 24 ? 10 : 5, v;
    for (v = Math.ceil(lo / step) * step; v <= hi; v += step) g += "<line class='" + (v ? "g" : "z") + "' x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4).toFixed(1) + "' text-anchor='end'>" + (yoy && v > 0 ? "+" : "") + (yoy ? String(v).replace("-", "−") : Math.abs(v)) + "</text>";
    var every = Math.max(1, Math.ceil((n / 12) * 44 / (W - L))), last = +rows[n - 1][0].slice(0, 4);
    rows.forEach(function (r, i) {
      var x = L + i * bw, w = Math.max(0.8, bw - (bw > 3 ? 1 : 0.25));
      if (yoy) { var s = r[1] + r[2]; g += "<rect x='" + x.toFixed(2) + "' y='" + Y(Math.max(0, s)).toFixed(1) + "' width='" + w.toFixed(2) + "' height='" + Math.max(0.5, Math.abs(Y(s) - Y(0))).toFixed(1) + "' fill='" + (s >= 0 ? "#ff7a1a" : "#6b7a94") + "'/>"; }
      else g += "<rect x='" + x.toFixed(2) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + w.toFixed(2) + "' height='" + (Y(0) - Y(r[1])).toFixed(1) + "' fill='" + UP + "'/><rect x='" + x.toFixed(2) + "' y='" + Y(0).toFixed(1) + "' width='" + w.toFixed(2) + "' height='" + (Y(r[2]) - Y(0)).toFixed(1) + "' fill='" + DN + "'/>";
      if (r[0].slice(5) === "01" && (last - +r[0].slice(0, 4)) % every === 0) g += "<text x='" + x.toFixed(1) + "' y='" + (H - 5) + "' text-anchor='" + (x > W - 22 ? "end" : "middle") + "'>" + r[0].slice(0, 4) + "</text>";
    });
    return "<svg class='xp-svg' data-market='" + n + "' data-first='" + rows[0][0] + "' data-last='" + rows[n - 1][0] + "' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='Pumps and dumps a month'>" + g + "</svg>";
  }
  function stay(years, W, H) {
    var L = 40, R = 6, T = 12, B = 20, Y = function (v) { return T + (H - T - B) * (1 - v); }, g = "", bw = (W - L - R) / years.length, every = Math.max(1, Math.ceil(years.length * 40 / (W - L)));
    [0, 0.25, 0.5, 0.75, 1].forEach(function (v) { g += "<line class='" + (v ? "g" : "z") + "' x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(v) + "' y2='" + Y(v) + "'/><text x='" + (L - 5) + "' y='" + (Y(v) + 4) + "' text-anchor='end'>" + 100 * v + "%</text>"; });
    years.forEach(function (y, i) { var x = L + i * bw; g += "<rect data-y='" + i + "' x='" + (x + bw * 0.12).toFixed(1) + "' y='" + Y(y[4]).toFixed(1) + "' width='" + (bw * 0.76).toFixed(1) + "' height='" + (Y(0) - Y(y[4])).toFixed(1) + "' rx='2' fill='#ff7a1a'/>" + ((years.length - 1 - i) % every ? "" : "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 5) + "' text-anchor='middle'>" + y[0] + "</text>"); });
    g += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0.2) + "' y2='" + Y(0.2) + "' stroke='#fff' stroke-dasharray='5 4'/><text class='lb' x='" + (W - R - 4) + "' y='" + (Y(0.2) - 5) + "' text-anchor='end' style='paint-order:stroke;stroke:#000;stroke-width:3px'>by chance: 20%</text>";
    return "<svg class='xp-svg' data-years='" + years.length + "' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='Share still among the wildest a year later'>" + g + "</svg>";
  }

  /* ---------------------------------------------------------------- what the numbers say */
  function say(rows, kind, size, live, rec) {
    var word = { stock: "stock", etf: "fund", geared: "leveraged or inverse fund" }[kind], a = order(rows, "score")[0], out = [];
    if (!a) return "<p>No name here right now.</p>";
    if (size === "new") return "<p><b>" + many(rows.length, "name") + " here traded for less than a year, too short to rank.</b> Their numbers cover only the days since they were listed.</p>";
    out.push("<b>" + esc(a.t) + " is the most explosive " + word + (size === "trade" ? " that is easy to trade" : size === "big" ? " worth over $10 billion" : "") + ".</b> Its usual pump is " + pct(a.pump, 0) + " and its usual dump " + pct(a.dump, 0) + ".");
    var u = moving(rows, 1, live).length, d = moving(rows, -1, live).length;
    out.push("Of the wilder half, " + u + " are pumping now and " + d + " are dumping.");
    var p = rec && rec.persistence && rec.persistence[kind === "etf" ? "etf" : "stock"], t = p && p.top && p.top.late;
    if (t && kind !== "geared") out.push("Wild isn’t the same as good: since 2011 the wildest tenth made " + pct(t.mean, 1) + " a year against " + pct(t.spx, 1) + " for the S&amp;P 500, dividends in, and in an average year the middle " + (kind === "etf" ? "fund " : "one ") + (t.middle < 0 ? "lost " + plain(t.middle) : "made " + plain(t.middle)) + ".");
    if (kind === "geared") out.push("These funds reset every day, so a choppy market wears them down even when the thing they follow ends flat.");
    if (kind === "stock" && size === "all") out.push("Many of these are tiny. Some of the biggest pumps here were pump-and-dump schemes that ended in a fall of 90% or more.");
    return out.map(function (x) { return "<p>" + x + "</p>"; }).join("");
  }
  function testSay(p, kind) {
    var t = p.top.whole, m = p.mid.whole, l = p.top.late, w = kind === "etf" ? "funds" : "stocks", b = p.balance_again.whole;
    return "<p><b>Yes, explosive " + w + " stay explosive.</b> " + Math.round(100 * t.stay) + " of 100 were still among the wildest fifth a year later, where chance gives 20. Their biggest pump of the next year was " + pct(t.biggest_pump, 0) + " and their biggest dump " + pct(t.biggest_dump, 0) + ", against " + pct(m.biggest_pump, 0) + " and " + pct(m.biggest_dump, 0) + " for the middle of the market.</p>"
      + "<p><b>No, holding them didn’t pay.</b> Since 2011 they made " + pct(l.mean, 1) + " a year against " + pct(l.spx, 1) + " for the S&amp;P 500, dividends in. " + Math.round(100 * l.lost_half) + " of 100 lost more than half in a year, and " + Math.round(100 * l.doubled) + " of 100 doubled.</p>"
      + "<p>" + (Math.abs(b) < 0.15 ? "A name whose pumps ran further than its dumps didn’t keep doing so. So a big pump on record is no reason to expect more pumps than dumps." : "Names whose pumps ran further than their dumps tended to " + (b > 0 ? "do so again." : "do the opposite the year after.")) + "</p>";
  }

  var api = { esc: esc, pct: pct, objects: objects, pick: pick, order: order, moving: moving, today: today, sizeNow: sizeNow, sizing: sizing, hero: hero, moves: moves, marketRows: marketRows, market: market, stay: stay, say: say, testSay: testSay, crc: crc, nice: nice, mount: mount };
  if (typeof module === "object" && module.exports) { module.exports = api; return; }
  root.JHExplosive = api;

  /* ================================================================ the page */
  function mount(win) {
    var D = win.document, $ = function (id) { return D.getElementById(id); };
    var S = { fresh: "", kind: "stock", size: "trade", sort: "score", n: 40, t: "", mk: "stock", view: "count", tk: "stock", live: {}, asked: {} }, doc, rec, rows, byT, shards = {};
    function get(u) { return win.fetch(u).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    function width(el) { return Math.max(300, Math.floor(el.getBoundingClientRect().width - 34) || 900); }
    function inner(el) { return Math.max(280, Math.floor(el.clientWidth) || 900); }
    function chips(id, list, cur, cb, lead) { var el = $(id); el.innerHTML = (lead ? "<i>" + lead + "</i>" : "") + list.map(function (x) { return "<button type='button' class='xp-chip" + (x[0] === cur ? " on" : "") + "' aria-pressed='" + (x[0] === cur) + "' data-k='" + x[0] + "'>" + esc(x[1]) + "</button>"; }).join(""); el.onclick = function (e) { var b = e.target.closest("[data-k]"); if (b) cb(b.getAttribute("data-k")); }; }
    function tip(html, e) { var t = $("xp-tip"); if (!html) { t.hidden = true; return; } t.innerHTML = html; t.hidden = false; var w = t.offsetWidth, h = t.offsetHeight, x = e.clientX + 14, y = e.clientY + 14; if (x + w > win.innerWidth - 6) x = Math.max(6, e.clientX - w - 14); if (y + h > win.innerHeight - 6) y = Math.max(6, e.clientY - h - 14); t.style.left = x + "px"; t.style.top = y + "px"; }
    function hover(el, f) { el.onmousemove = el.onclick = function (e) { tip(f(e), e); }; el.onmouseleave = function () { tip(""); }; }
    function open(e) { var r = e.target.closest("[data-t]"); if (!r) return; tip(""); one(r.getAttribute("data-t"), true); }
    var sel = function () { return pick(rows, S.kind, S.size); };

    function status() { var n = Object.keys(S.live).filter(function (k) { return S.live[k] != null; }).length; $("xp-status").textContent = "Closing prices of " + day(doc.as_of) + " · " + ["stock", "etf", "geared"].reduce(function (a, k) { return a + doc.counts[k].ranked; }, 0).toLocaleString("en-US") + " names ranked" + (n ? " · today’s prices on " + n + " names, 15 minutes late" : ""); }
    function top() {
      chips("xp-kind", KINDS, S.kind, function (k) { S.kind = k; if (!SIZES[k].some(function (x) { return x[0] === S.size; })) S.size = "trade"; S.n = 40; draw(); });
      chips("xp-size", SIZES[S.kind], S.size, function (k) { S.size = k; S.n = 40; draw(); });
      var a = sel();
      $("xp-say").innerHTML = say(a, S.kind, S.size, S.live, rec);
      $("xp-hero").innerHTML = hero([byT.SPY].concat(order(a, "score").slice(0, 15)), inner($("xp-hero")));
      $("xp-hero").onclick = open;
    }
    function fly(r, max) { return "<div class='xp-fly'><i><b style='width:" + (ok(r.dump) ? Math.min(100, -100 * r.dump / max).toFixed(0) : 0) + "%'></b></i><i><b style='width:" + (ok(r.pump) ? Math.min(100, 100 * r.pump / max).toFixed(0) : 0) + "%'></b></i></div>"; }
    function row(r, max) {
      var sp = r.t === "SPY", v = sizeNow(r, S.live[r.t]), lv = S.live[r.t], z = sizing(r);
      return "<tr data-t='" + esc(r.t) + "'" + (sp ? " class='sp'" : "") + "><th class='n'><b>" + (sp ? "S&amp;P 500" : esc(r.t)) + "</b>" + (r.leader && !sp ? "<span class='xp-tag'>leader</span>" : "") + "<small>" + (sp ? "SPY, the yardstick" : esc(nice(r.name))) + "</small></th>"
        + "<td>" + (sp || r.score == null ? "–" : "<span class='xp-score' style='background:" + hue(r.score) + "'>" + Math.round(r.score) + "</span>") + "</td><td>" + fly(r, max) + "</td><td>" + pc(r.dump, 0) + "</td><td>" + pc(r.pump, 0) + "</td>"
        + "<td>" + pc(r.top_dump, 0) + "<small>" + day(r.top_dump_day) + "</small></td><td>" + pc(r.top_pump, 0) + "<small>" + day(r.top_pump_day) + "</small></td>"
        + "<td>" + r.often.toFixed(1) + "<small>" + r.pumps + " up, " + r.dumps + " down</small></td><td>" + (ok(r.change) ? pct(r.change, 0) + "<small>" + plain(r.year) + " from " + plain(r.year_ago) + "</small>" : "<span class='mut'>–</span>") + "</td>"
        + "<td>" + (r.now ? pc(v, 0) + "<small>" + (v * r.now > 0 ? (r.now > 0 ? "pump" : "dump") + " since " + day(r.now_start, false) : (r.now > 0 ? "pump" : "dump") + " given back") + "</small>" : "<span class='mut'>quiet</span>") + "</td><td>" + (ok(lv) ? pc(lv, 1) : "<span class='mut'>–</span>") + "</td>"
        + "<td>" + (ok(z) ? (100 * Math.min(1, z)).toFixed(z < 0.0995 ? 1 : 0) + "%" : "–") + "</td><td>" + (sp || r.kind !== "stock" ? "–" : money(r.cap)) + "<small>" + money(r.dollars) + " a day</small></td></tr>";
    }
    var HEAD = [["score", "Score"], ["", "Usual dump and pump"], ["dump", "Usual dump"], ["pump", "Usual pump"], ["", "Biggest dump<br>in 3 years"], ["", "Biggest pump<br>in 3 years"], ["often", "Moves a year"], ["change", "Size this year<br>against last"], ["", "Now"], ["", "Today"], ["", "Most to put in to<br>lose 1% in a dump"], ["cap", "Company value"]];
    function table() {
      var a = order(sel(), S.size === "new" && S.sort === "score" ? "often" : S.sort), show = a.slice(0, S.n), max = Math.max(0.15, Math.min(0.6, Math.max.apply(null, show.map(function (r) { return Math.max(r.pump || 0, -r.dump || 0); }).concat(0.1))));
      chips("xp-sort", SORTS.filter(function (x) { return x[0] !== "cap" || S.kind === "stock"; }), S.sort, sort, "Sort by");
      $("xp-list-n").textContent = S.size === "new" ? many(a.length, "name") + ", the S&P 500 on top" : many(a.length, "name") + " with three pumps and three dumps or more in three years, the S&P 500 on top";
      $("xp-table").innerHTML = "<table class='xp-t'><thead><tr><th class='n'>Name</th>" + HEAD.map(function (h) { return "<th" + (h[0] ? " data-k='" + h[0] + "'" + (h[0] === S.sort ? " class='on'" : "") : "") + ">" + h[1] + "</th>"; }).join("") + "</tr></thead><tbody>" + [byT.SPY].concat(show).map(function (r) { return row(r, max); }).join("") + "</tbody></table>";
      $("xp-table").onclick = function (e) { var h = e.target.closest("th[data-k]"); if (h) sort(h.getAttribute("data-k")); else open(e); };
      var m = $("xp-more"); m.hidden = a.length <= S.n; m.textContent = "Show " + Math.min(100, a.length - S.n) + " more"; m.onclick = function () { S.n += 100; table(); ask(); };
      $("xp-table-note").textContent = "Press a name for every move it made since 1998. Score: 100 is the wildest of its group; half is how far its pumps and dumps ran in three years, half is how much it swings day to day. “Most to put in” means a usual dump would cost 1% of all your money.";
    }
    function sort(k) { S.sort = k; S.n = 40; table(); ask(); }
    function moved() {
      var a = sel(), word = S.kind === "stock" ? "stocks" : "funds";
      if (S.size === "new") a = pick(rows, S.kind, "trade");
      chips("xp-fresh", [["", "Biggest move"], ["new", "Just started"]], S.fresh, function (k) { S.fresh = k; moved(); ask(); }, "Show first");
      [[1, "xp-pumping", "Pumping", UP], [-1, "xp-dumping", "Dumping", DN]].forEach(function (q) {
        var l = moving(a, q[0], S.live, S.fresh), top = l.slice(0, 12), spv = S.live.SPY, sp = byT.SPY, max = Math.max.apply(null, top.map(function (x) { return Math.max(Math.abs(Math.log(1 + x.best)), Math.abs(Math.log(1 + x.usual))); }).concat(0.1)), w = function (v) { return (100 * Math.abs(Math.log(1 + v)) / max).toFixed(1); };
        var h = "<h3 style='margin:0 0 6px'>" + q[2] + " <span>" + l.length + " of the wilder half</span></h3><div class='xp-mv' data-t='SPY'><b style='color:var(--blue)'>S&amp;P 500</b><div><p style='margin:0'>" + (sp.now ? (sp.now > 0 ? "In a pump" : "In a dump") + " since " + day(sp.now_start, false) : "No move of 8% under way") + "</p></div><div class='v'>" + (ok(spv) ? pc(spv, 1) + "<small>today</small>" : sp.now ? pc(sp.now_size, 0) : "–") + "</div></div>";
        $(q[1]).innerHTML = h + (top.map(function (x) {
          return "<div class='xp-mv' data-t='" + esc(x.r.t) + "'><b>" + esc(x.r.t) + "<small>" + (x.r.kind === "stock" ? money(x.r.cap) : "fund") + "</small></b><div><div class='xp-trk'><u style='width:" + w(x.best) + "%;background:" + q[3] + ";opacity:.35'></u><u style='width:" + w(x.v) + "%;background:" + q[3] + "'></u><s style='left:" + w(x.usual) + "%'></s></div><p>" + many(x.r.now_days, "day") + " in, usually " + pct(x.usual, 0) + (Math.abs(x.best - x.v) > 0.03 ? ", reached " + pct(x.best, 0) : "") + "</p></div><div class='v'>" + pc(x.v, 0) + (ok(S.live[x.r.t]) ? "<small>" + pct(S.live[x.r.t], 1) + " today</small>" : "") + "</div></div>";
        }).join("") || "<p class='xp-note'>None right now.</p>");
        $(q[1]).onclick = open;
      });
      $("xp-moving-n").textContent = word + " from the list above";
    }

    function one(t, go) {
      t = String(t || "").trim().toUpperCase().replace("-", ".");
      if (t === "S&P 500" || t === "SPX") t = "SPY";
      var n = crc(t) % doc.shards, r = byT[t], box = $("xp-one");
      S.t = t; $("xp-q").value = t;
      if (go) { $("s-one").scrollIntoView({ block: "start", behavior: "smooth" }); try { win.history.replaceState(null, "", "#t=" + encodeURIComponent(t)); } catch (e) { } }
      (shards[n] || (shards[n] = get("/data/explosive/m/" + n + ".json"))).then(function (d) {
        if (S.t !== t) return;
        var list = d[t];
        if (!list) { box.innerHTML = "<p class='xp-note'>" + esc(t) + " isn’t here. The list covers US stocks and funds that trade today with at least 60 days of history.</p>"; return; }
        var up = list.filter(function (m) { return m[2] > 0; }), dn = list.filter(function (m) { return m[2] < 0; }), end = Math.round((Date.parse(doc.as_of) - ZERO) / DAY), from = list.length ? Math.max(0, list[0][0] - 60) : 0, len = median(up.map(function (m) { return m[1] - m[0]; })), dl = median(dn.map(function (m) { return m[1] - m[0]; })), sorted = up.map(function (m) { return m[2] / 1000; }).sort(function (a, b) { return b - a; }), q = sorted[Math.floor(sorted.length / 4)], z = r && sizing(r), name = t === "SPY" ? "S&amp;P 500 (SPY)" : esc(t);
        var h = "<h3 style='font-size:16px'>" + name + " <span>" + esc(t === "SPY" ? "" : nice(r && r.name)) + (r && r.sector ? " · " + esc(r.sector) : "") + " · <a href='/chart.html?s=" + encodeURIComponent(t) + "'>open the chart</a></span></h3>";
        if (!list.length) { box.innerHTML = h + "<p class='xp-note'>It never made a move this big.</p>"; return; }
        h += "<div class='xp-tiles'><div><b>" + pc(r ? r.pump : median(up.map(function (m) { return m[2] / 1000; })), 0) + "</b>usual pump, best day after " + (len == null ? "–" : many(Math.round(len), "day")) + "</div><div><b>" + pc(r ? r.dump : median(dn.map(function (m) { return m[2] / 1000; })), 0) + "</b>usual dump, low after " + (dl == null ? "–" : many(Math.round(dl), "day")) + "</div><div><b>" + (sorted.length > 7 ? pct(q, 0) : "–") + "</b>1 pump in 4 ran further than this</div><div><b>" + (ok(z) ? (100 * Math.min(1, z)).toFixed(z < 0.0995 ? 1 : 0) + "%" : "–") + "</b>of your money at most, so a usual dump costs you 1%</div></div>";
        h += "<div class='xp-card' id='xp-mv'>" + moves(list, width(box), 300, from, end) + "</div>";
        var yrs = {}; list.forEach(function (m) { var y = iso(m[0]).slice(0, 4), o = yrs[y] || (yrs[y] = { u: [], d: [] }); (m[2] > 0 ? o.u : o.d).push(m[2] / 1000); });
        var ys = Object.keys(yrs).sort().reverse(), av = function (o) { var a = o ? o.u.concat(o.d) : []; return median(a.map(Math.abs)); };
        h += "<h3>Year by year</h3><div class='xp-scroll'><table class='xp-t'><thead><tr><th class='n'>Year</th><th>Pumps</th><th>Biggest pump</th><th>Dumps</th><th>Biggest dump</th><th>Usual move</th><th>Change on a year</th></tr></thead><tbody>" + ys.map(function (y) { var o = yrs[y], a = av(o), b = av(yrs[+y - 1]); return "<tr><th class='n'>" + y + "</th><td>" + o.u.length + "</td><td>" + pc(o.u.length ? Math.max.apply(null, o.u) : null, 0) + "</td><td>" + o.d.length + "</td><td>" + pc(o.d.length ? Math.min.apply(null, o.d) : null, 0) + "</td><td>" + plain(a) + "</td><td>" + (ok(a) && ok(b) ? pct(a / b - 1, 0) : "–") + "</td></tr>"; }).join("") + "</tbody></table></div>";
        box.innerHTML = h; box.setAttribute("data-one", t);
        hover($("xp-mv"), function (e) { var i = e.target.getAttribute && e.target.getAttribute("data-i"); if (i == null) return ""; var m = list[+i]; return "<b class='" + (m[2] > 0 ? "up" : "dn") + "'>" + (m[2] > 0 ? "Pump " : "Dump ") + pct(m[2] / 1000, 0) + "</b><br>" + day(iso(m[0])) + " to " + day(iso(m[1])) + (m[3] ? "<br>Still under way" : ""); });
      }).catch(function () { delete shards[n]; box.innerHTML = "<p class='xp-note'>The history didn’t load. Press Show to try again.</p>"; });
    }

    function mk() {
      chips("xp-mk", [["stock:count", "Stocks"], ["stock:yoy", "Stocks, change on a year"], ["etf:count", "ETFs"], ["etf:yoy", "ETFs, change on a year"]], S.mk + ":" + S.view, function (k) { k = k.split(":"); S.mk = k[0]; S.view = k[1]; mk(); });
      var a = marketRows(doc.months, S.mk, S.view), yoy = S.view === "yoy", box = $("xp-market"), W = inner(box) - 34, H = 300, k = S.mk === "etf" ? 4 : 1;
      box.innerHTML = market(a, Math.max(280, W), H, yoy);
      hover(box, function (e) { var s = box.querySelector("svg").getBoundingClientRect(), i = Math.floor((e.clientX - s.left - 40 * s.width / W) / ((W - 46) * s.width / W) * a.length), r = a[i]; if (!r) return ""; var m = MON[+r[0].slice(5) - 1] + " " + r[0].slice(0, 4); return yoy ? "<b>" + m + "</b><br>" + (r[1] >= 0 ? "+" : "−") + Math.abs(r[1]).toFixed(1) + " pumps and " + (r[2] >= 0 ? "+" : "−") + Math.abs(r[2]).toFixed(1) + " dumps for every 100 names against a year before" : "<b>" + m + "</b><br><span class='up'>" + r[1].toFixed(1) + " pumps</span>, <span class='dn'>" + (-r[2]).toFixed(1) + " dumps</span> for every 100 names"; });
      var full = doc.months.filter(function (m) { return ok(m[k]); }), last = full[full.length - 1], tot = full.map(function (m) { return m[k] + m[k + 1]; }), under = tot.filter(function (v) { return v < tot[tot.length - 1]; }).length / tot.length, p = full.filter(function (m) { return m[0] === (+last[0].slice(0, 4) - 1) + last[0].slice(4); })[0];
      $("xp-market-note").textContent = MON[+last[0].slice(5) - 1] + " so far: " + last[k].toFixed(0) + " pumps and " + last[k + 1].toFixed(0) + " dumps started for every 100 " + (S.mk === "etf" ? "funds" : "stocks") + ", busier than " + Math.round(100 * under) + "% of all months since 1998" + (p ? ". A year before it was " + p[k].toFixed(0) + " and " + p[k + 1].toFixed(0) : "") + ". Names that no longer trade are counted in the months they traded.";
    }
    function test() {
      chips("xp-tk", [["stock", "Stocks"], ["etf", "ETFs"]], S.tk, function (k) { S.tk = k; test(); });
      var p = rec.persistence[S.tk], f = rec.follow[S.tk], w = S.tk === "etf" ? "funds" : "stocks";
      $("xp-test-n").textContent = p.years.length + " years, " + (rec.names[S.tk]).toLocaleString("en-US") + " " + w + ", " + rec.not_trading_now[S.tk].toLocaleString("en-US") + " of them no longer trading";
      $("xp-test-say").innerHTML = testSay(p, S.tk);
      $("xp-years").innerHTML = stay(p.years, inner($("xp-years")), 220);
      hover($("xp-years"), function (e) { var i = e.target.getAttribute && e.target.getAttribute("data-y"), y = i != null && p.years[+i]; return y ? "<b>" + y[0] + "</b><br>" + Math.round(100 * y[4]) + " of 100 stayed wild (" + y[1] + " names)<br>Average return " + pct(y[5]) + ", middle one " + pct(y[6]) + "<br>S&amp;P 500 " + pct(y[7]) : ""; });
      var T = function (x, b, n, s) { return "<tr" + (b ? " class='sp'" : "") + "><th class='n'><b>" + n + "</b><small>" + s + "</small></th>" + (b ? "<td>–</td><td>–</td><td>–</td><td>" + pc(x.spx, 1) + "</td><td>–</td><td>–</td><td>–</td><td>–</td>" : "<td>" + pc(x.biggest_pump, 0) + "</td><td>" + pc(x.biggest_dump, 0) + "</td><td>" + plain(x.both) + "</td><td>" + pc(x.mean, 1) + "</td><td>" + pc(x.middle, 1) + "</td><td>" + plain(x.lost_half) + "</td><td>" + plain(x.doubled) + "</td><td>" + plain(x.beat) + "</td>") + "</tr>"; };
      $("xp-groups").innerHTML = "<table class='xp-t'><thead><tr><th class='n'>The year after, since 2011</th><th>Biggest pump</th><th>Biggest dump</th><th>Had both<br>+30% and −30%</th><th>Return a year,<br>compounded</th><th>Middle name in<br>an average year</th><th>Lost over half</th><th>Doubled</th><th>Beat the<br>S&amp;P 500</th></tr></thead><tbody>" + T(p.top.late, 1, "S&amp;P 500", "the yardstick") + T(p.top.late, 0, "Wildest tenth", "top scores at year end") + T(p.mid.late, 0, "Middle", "the eight tenths between") + T(p.low.late, 0, "Calmest tenth", "lowest scores") + "</tbody></table>";
      var F = function (n, x, era) { var c = function (q) { q = x[q]; return "<td>" + (q ? pc(q.over) + "<small>" + (Math.abs(q.t) >= 2 ? "not luck" : "could be luck") + "</small>" : "–") + "</td>"; }; return "<tr><th class='n'><b>" + n + "</b><small>" + era + ", " + x.n.toLocaleString("en-US") + " times</small></th>" + c("week") + c("month") + c("quarter") + "<td>" + (x.month ? plain(x.month.won) : "–") + "</td></tr>"; };
      $("xp-follow").innerHTML = "<table class='xp-t'><thead><tr><th class='n'>Bought when</th><th>A week later</th><th>A month later</th><th>Three months later</th><th>Beat the S&amp;P 500<br>after a month</th></tr></thead><tbody>" + F("A pump starts", f.pump_early, "1999 to 2010") + F("A pump starts", f.pump_late, "since 2011") + F("A dump starts", f.dump_early, "1999 to 2010") + F("A dump starts", f.dump_late, "since 2011") + "</tbody></table>";
      $("xp-test-note").textContent = "At each year end the score used only what was known then, on names trading $10 million a day or more. Returns include dividends and compound: equal money in every name at each year end, held for the calendar year, then spread again. A name that stopped trading ends at its last price. No trading costs are taken off, and with costs the results are worse. The mix behind the score was chosen on the years to 2009 and checked on the years after.";
    }
    function method() {
      var z = rec.sizes, s = z.stock, e = z.etf;
      $("xp-method").innerHTML = "<ul><li>A move is counted from the low (or high) it started from to its furthest close. It’s over when half of it is given back, or after ten days without going further.</li><li>Since 1998 US stocks made " + (s.pump_whole.n + s.dump_whole.n).toLocaleString("en-US") + " such moves. The usual pump was " + pct(s.pump_whole.half, 0) + " and the usual dump −" + plain(s.dump_whole.half) + "; for ordinary funds " + pct(e.pump_whole.half, 0) + " and −" + plain(e.dump_whole.half) + ".</li><li>Once a stock’s pump has started, the middle one goes only " + plain(s.pump_whole.left) + " further, and " + Math.round(100 * s.pump_whole.stopped) + " of 100 go no further at all.</li><li>A move counts only where at least $1 million a day was changing hands, and a name is ranked only when it trades $2 million a day now. “Easy to trade” means $10 million a day, and for stocks a company worth $300 million or more.</li><li>Splits and dividends are taken out, so neither looks like a move. " + rec.repaired_prices.toLocaleString("en-US") + " wrong prices were found and left out, and moves across a share count that nobody recorded are dropped.</li><li>Prices: Sharadar. Its record of every company, the ones that no longer trade included, begins on December 31, 1997, so this one doesn’t reach 1996.</li><li>The list is new every morning before the US market opens. The Today column and the moves under way add prices of the day, 15 minutes late.</li></ul>";
    }

    /* today's prices for the names on screen, fifty at a time, each asked once every five minutes */
    function ask() {
      var want = {}, now = Date.now(), a = sel();
      ["SPY"].concat(order(a, S.sort).slice(0, S.n).map(function (r) { return r.t; }), moving(a, 1, null, S.fresh).slice(0, 16).map(function (x) { return x.r.t; }), moving(a, -1, null, S.fresh).slice(0, 16).map(function (x) { return x.r.t; })).forEach(function (t) { if (!(S.asked[t] > now - 3e5)) want[t] = 1; });
      want = Object.keys(want); if (!want.length) return Promise.resolve();
      var jobs = []; want.forEach(function (t) { S.asked[t] = now; });
      for (var i = 0; i < want.length; i += 50) jobs.push(get(PROXY + "/quotes?tickers=" + encodeURIComponent(want.slice(i, i + 50).join(","))).catch(function () { return {}; }));
      return Promise.all(jobs).then(function (got) {
        var hit = 0; got.forEach(function (g) { var m = g.tickers || {}; Object.keys(m).forEach(function (t) { S.live[t] = today(m[t], doc.as_of); if (S.live[t] != null) hit++; }); });
        D.body.setAttribute("data-xp-live", hit); if (hit) { $("xp-say").innerHTML = say(sel(), S.kind, S.size, S.live, rec); table(); moved(); status(); }
      });
    }
    function draw() { top(); table(); moved(); ask(); }
    function hash() { var h = decodeURIComponent(win.location.hash.slice(1)), m = /^t=([\w.\-]+)$/.exec(h), k = /^(stock|etf|geared)s?$/.exec(h); if (k) { S.kind = k[1]; draw(); } if (m) { one(m[1], true); return true; } return false; }

    Promise.all([get("/data/explosive.json"), get("/data/explosive/record.json")]).then(function (d) {
      doc = d[0]; rec = d[1]; rows = objects(doc); byT = {}; rows.forEach(function (r) { byT[r.t] = r; });
      status(); draw(); mk(); test(); method();
      $("xp-names").innerHTML = rows.slice(0, 2500).map(function (r) { return "<option value='" + esc(r.t) + "'>" + esc(nice(r.name)) + "</option>"; }).join("");
      $("xp-form").onsubmit = function (e) { e.preventDefault(); one($("xp-q").value, true); };
      if (!hash()) one((order(sel(), "score")[0] || byT.SPY).t, false);
      win.addEventListener("hashchange", hash);
      var w = win.innerWidth, tm; win.addEventListener("resize", function () { if (win.innerWidth === w) return; w = win.innerWidth; clearTimeout(tm); tm = setTimeout(function () { top(); mk(); test(); if (S.t) one(S.t, false); }, 200); });
      win.setInterval(function () { if (!D.hidden) ask(); }, 3e5);
      D.body.setAttribute("data-xp-ready", doc.as_of);
      if (/^#s-/.test(win.location.hash) && D.querySelector(win.location.hash)) setTimeout(function () { D.querySelector(win.location.hash).scrollIntoView(); }, 60);
    }).catch(function (e) { $("xp-status").textContent = "The list didn’t load (" + e.message + "). Reload the page to try again."; D.body.setAttribute("data-xp-error", e.message); });
  }
})(typeof window !== "undefined" ? window : globalThis);
