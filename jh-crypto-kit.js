/* jh-crypto-kit.js 1.0.0 - what the crypto desk's pages share: the row of links between them, line charts (log scale, periods, change on a
   year, crosshair), bars, colour grids, tables with the S&P 500 first, tiles. Khalid, 2026-12-31: "The next big gap i think my system need
   coverage on is crypto tool". Colours: the validated dark set of eight, one per thing (Bitcoin orange, S&P 500 blue). jh-reskin-skip */
(function (root) {
  "use strict";
  var COL = { spy: "#338ced", btc: "#e76624", rule: "#00a888", gold: "#d28e05", pink: "#e24d8b", green: "#0aac23", eth: "#9887ef", red: "#eb6263", grey: "#7d8594" };
  var UP = "#3ec97a", DN = "#ff6b78";
  var PAGES = [
    ["/crypto-desk.html", "Crypto desk"], ["/crypto-strategies.html", "Strategies tested"], ["/crypto-dominance.html", "Dominance and altseason"], ["/crypto-miners.html", "Miners and transfers"], ["/crypto-cycle.html", "Cycle signals"], ["/crypto-holders.html", "Holders"], ["/crypto-network.html", "Bitcoin network"], ["/crypto-traders.html", "Big traders"], ["/crypto-exchanges.html", "Exchanges"], ["/crypto-chains.html", "Chains and DeFi"], ["/crypto-screener.html", "Coin screener"], ["/crypto-stocks.html", "Crypto stocks"], ["/crypto-tools.html", "Buying tools"], ["/crypto-buzz.html", "Buzz and builders"],
    ["/crypto-fees.html", "Fees and revenue"], ["/crypto-seasons.html", "Seasons and halvings"], ["/crypto-together.html", "Moves together"], ["/crypto-options.html", "Options"], ["/crypto-funds.html", "Funds and companies"], ["/crypto-funding.html", "Funding map"], ["/ether-desk.html", "Ether"], ["/crypto-mood.html", "Mood and odds"], ["/crypto-yields.html", "Yields and hacks"], ["/crypto-risk.html", "Dump risk"], ["/alts-vs-btc.html", "Altcoins against Bitcoin"], ["/crypto-positioning.html", "Leverage"], ["/crypto-pressure.html", "Buying and selling"], ["/onchain.html", "On-chain value"]
  ];
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function ok(v) { return typeof v === "number" && isFinite(v); }
  function pct(v, n, sign) { if (!ok(v)) return "–"; var a = v * 100, d = n == null ? (Math.abs(a) < 10 ? 1 : 0) : n; return (sign && a > 0 ? "+" : "") + a.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }).replace("-", "−") + "%"; }
  function big(v, dol) {
    if (!ok(v)) return "–"; var a = Math.abs(v), s = v < 0 ? "−" : "", p = dol === false ? "" : "$";
    var t = a >= 1e12 ? (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B" : a >= 1e6 ? (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M" : a >= 1e4 ? (a / 1e3).toFixed(0) + "K" : a >= 100 ? Math.round(a).toLocaleString("en-US") : a >= 1 ? a.toFixed(2) : a === 0 ? "0" : a.toPrecision(3);
    return s + p + t;
  }
  function price(v) { if (!ok(v)) return "–"; return "$" + (v >= 1000 ? Math.round(v).toLocaleString("en-US") : v >= 1 ? v.toFixed(2) : v.toPrecision(3)); }
  function num(v, n) { return ok(v) ? v.toLocaleString("en-US", { minimumFractionDigits: n || 0, maximumFractionDigits: n || 0 }).replace("-", "−") : "–"; }
  function dt(d) { if (!d) return "–"; d = String(d); return MON[+d.slice(5, 7) - 1] + (d.length > 7 ? " " + (+d.slice(8, 10)) + "," : "") + " " + d.slice(0, 4); }
  function sg(v, n, inv) { if (!ok(v)) return "<span class='mut'>–</span>"; var u = inv ? v < 0 : v > 0; return "<span class='" + (v === 0 ? "mut" : u ? "up" : "dn") + "'>" + pct(v, n, true) + "</span>"; }
  function t0(d) { return Date.UTC(+d.slice(0, 4), +d.slice(5, 7) - 1, +(d.slice(8, 10) || 1)) / 864e5; }

  var CSS = ":root{--bg:#000;--bg1:#0b0c0f;--line:#1f232c;--tx:#e8ebf1;--tx2:#a6acb8;--tx3:#8a91a0;--acc:#4da3ff;--mono:'IBM Plex Mono',ui-monospace,monospace}" +
    "*{box-sizing:border-box}html,body{background:#000!important}body{margin:0;color:var(--tx);font-family:Inter,system-ui,sans-serif}.wrap{max-width:1560px;margin:0 auto;padding:14px 20px 44px}" +
    "h1{font-size:23px;margin:8px 0 2px}.sub{color:var(--tx2);font-size:13.5px;margin:0 0 8px;max-width:1040px;line-height:1.5}h2{font-size:17px;margin:32px 0 4px}h2+p{margin-top:2px}h3{font-size:14px;margin:16px 0 4px}section{scroll-margin-top:64px}a{color:var(--acc)}" +
    ".jc-nav{display:flex;gap:6px;overflow-x:auto;padding:2px 0 8px;scrollbar-width:thin}.jc-nav a{flex:0 0 auto;font-size:12.5px;color:var(--tx2);text-decoration:none;border:1px solid var(--line);border-radius:16px;padding:5px 11px;white-space:nowrap}.jc-nav a:hover{color:var(--tx);border-color:#3a4150}.jc-nav a.on{color:#fff;border-color:#e76624;background:#1c1009}" +
    ".jc-st{font-family:var(--mono);font-size:11.5px;color:var(--tx3);margin:4px 0 8px}.jc-read{background:var(--bg1);border:1px solid var(--line);border-left:3px solid #e76624;border-radius:10px;padding:12px 14px;margin:8px 0;max-width:1100px;font-size:14.5px;line-height:1.55}.jc-read ul{margin:6px 0 0;padding-left:18px}.jc-read li{margin:3px 0}" +
    ".jc-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(178px,1fr));gap:8px;margin:10px 0}.jc-tile{background:var(--bg1);border:1px solid var(--line);border-radius:10px;padding:10px 12px;color:inherit;text-decoration:none;display:block}.jc-tile .k{font-size:12px;color:var(--tx2)}.jc-tile .v{font:600 20px Inter,system-ui,sans-serif;margin:3px 0}.jc-tile .x{font-size:12px;color:var(--tx3);line-height:1.4}a.jc-tile:hover{border-color:#3a4150}" +
    ".jc-note{font-size:12.5px;color:var(--tx2);margin:6px 0 8px;line-height:1.55;max-width:1100px}.jc-scroll{overflow:auto;-webkit-overflow-scrolling:touch;border:1px solid var(--line);border-radius:10px;max-height:680px}" +
    ".jc-t{border-collapse:collapse;width:100%;font-size:13px}.jc-t th,.jc-t td{padding:6px 9px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}.jc-t thead th{position:sticky;top:0;background:var(--bg1);color:var(--tx2);font-weight:500;z-index:2;vertical-align:bottom}.jc-t thead th[data-jc-s]{cursor:pointer}.jc-t thead th[data-jc-s]:hover{color:var(--tx)}.jc-t .l{text-align:left}.jc-t tbody th{font-weight:500;text-align:left;position:sticky;left:0;background:#000;z-index:1;max-width:330px;overflow:hidden;text-overflow:ellipsis}.jc-t tr.bench th,.jc-t tr.bench td{background:#0f1622}.jc-t tr.base th,.jc-t tr.base td{background:#1a110b}.jc-t tr.pick{cursor:pointer}.jc-t tr.pick:hover td,.jc-t tr.pick:hover th{background:#121621}.jc-t tr.on th{box-shadow:inset 3px 0 #00a888}.jc-t small{color:var(--tx3);font-weight:400}.jc-t .w{white-space:normal;min-width:210px;text-align:left;color:var(--tx2)}" +
    ".up{color:" + UP + "}.dn{color:" + DN + "}.mut{color:var(--tx3)}.jc-chip{display:inline-block;border-radius:5px;padding:2px 7px;font-size:11.5px;line-height:1.35;background:#1b1f28;color:var(--tx2)}.jc-chip.g{background:#0d2a19;color:#6fe0a0}.jc-chip.r{background:#33141a;color:#ff97a1}.jc-chip.y{background:#2b230c;color:#efc65c}" +
    ".jc-ch{position:relative;margin:6px 0 4px}.jc-ch svg{width:100%;height:auto;display:block}.jc-ch text{fill:var(--tx3);font:11px Inter,system-ui,sans-serif}.jc-ch text.v{fill:var(--tx)}.jc-ch text.o{fill:var(--tx2)}.jc-bt{display:flex;flex-wrap:wrap;gap:5px;margin:4px 0}.jc-bt button,.jc-bt select,.jc-bt input{background:var(--bg1);border:1px solid var(--line);color:var(--tx2);border-radius:7px;padding:5px 10px;font:12.5px Inter,system-ui,sans-serif;cursor:pointer}.jc-bt button.on{border-color:#e76624;color:#fff}.jc-bt input{cursor:text;min-width:170px}.jc-bt i{width:1px;background:var(--line);margin:2px 4px}" +
    ".jc-lg{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:12.5px;color:var(--tx2);margin:2px 0 4px}.jc-lg i{display:inline-block;width:14px;height:3px;border-radius:2px;margin-right:6px;vertical-align:middle}.jc-tip{position:absolute;pointer-events:none;background:#14161c;border:1px solid #2a2f3a;border-radius:8px;padding:7px 9px;font-size:12px;line-height:1.5;z-index:5;white-space:nowrap}.jc-tip b{font-weight:600}.jc-tip i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:6px}" +
    "#jc-ft{position:fixed;z-index:80;pointer-events:none;background:#14161c;border:1px solid #2a2f3a;border-radius:8px;padding:6px 9px;font-size:12px;color:var(--tx);max-width:300px;line-height:1.45}#jc-ft[hidden]{display:none}" +
    ".jc-two{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px}.jc-heat{border-collapse:separate;border-spacing:2px;font-size:12px;font-variant-numeric:tabular-nums}.jc-heat td,.jc-heat th{padding:4px 6px;text-align:center;border-radius:4px;min-width:42px;white-space:nowrap}.jc-heat th{color:var(--tx2);font-weight:500}.jc-heat th.l{text-align:left;position:sticky;left:0;background:#000;z-index:1}" +
    ".jc-row{display:grid;grid-template-columns:minmax(90px,170px) 1fr 78px;gap:8px;align-items:center;font-size:13px;padding:3px 0}.jc-row .nm{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.jc-row .bk{height:12px;position:relative}.jc-row .bk i{position:absolute;top:0;height:100%;border-radius:0 4px 4px 0}.jc-row .vl{text-align:right;font-variant-numeric:tabular-nums}" +
    "@media (max-width:860px){.jc-two{grid-template-columns:minmax(0,1fr)}}@media (max-width:760px){.wrap{padding:10px 10px 30px}h1{font-size:20px}.jc-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}.jc-tile .v{font-size:17px}.jc-t tbody th{min-width:128px;max-width:150px;white-space:normal}}";

  function start(win, o) {
    var d = win.document, s = d.createElement("style"); s.textContent = CSS; d.head.appendChild(s);
    var n = d.getElementById("jc-nav"), here = win.location.pathname;
    if (n) { n.className = "jc-nav"; n.innerHTML = PAGES.map(function (p) { return "<a href='" + p[0] + "'" + (p[0] === here ? " class='on' aria-current='page'" : "") + ">" + p[1] + "</a>"; }).join(""); var c = n.querySelector(".on"); if (c && c.offsetLeft > n.clientWidth - 80) n.scrollLeft = c.offsetLeft - 40; }
    var tip = d.createElement("div"); tip.id = "jc-ft"; tip.hidden = true; d.body.appendChild(tip);
    function show(e) {
      var el = e.target.closest && e.target.closest("[data-tip]"); if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false; tip.style.left = Math.max(6, Math.min(e.clientX + 12, win.innerWidth - tip.offsetWidth - 8)) + "px"; tip.style.top = (e.clientY + 16 + tip.offsetHeight > win.innerHeight ? e.clientY - tip.offsetHeight - 10 : e.clientY + 16) + "px";
    }
    d.addEventListener("mousemove", show); d.addEventListener("click", show);
  }
  function get(win, url) { return win.fetch(url, { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error(url.split("/").pop() + " " + r.status); return r.json(); }); }

  function tiles(xs) { return xs.map(function (x) { var t = x[3] ? "a" : "div"; return "<" + t + " class='jc-tile'" + (x[3] ? " href='" + x[3] + "'" : "") + "><div class='k'>" + x[0] + "</div><div class='v'>" + x[1] + "</div><div class='x'>" + (x[2] || "") + "</div></" + t + ">"; }).join(""); }

  /* a table: cols [{k, h (heading), f (row -> html), s (row -> value to sort by), l (left), tip}]; the bench rows stay on top whatever the order */
  function table(el, cols, rows, o) {
    o = o || {}; var st = { k: o.sort || null, dir: o.dir || -1 };
    function draw() {
      var r = rows.slice(), c = cols.filter(function (q) { return q.k === st.k; })[0];
      if (c && c.s) r.sort(function (a, b) { var x = c.s(a), y = c.s(b); if (x == null && y == null) return 0; if (x == null) return 1; if (y == null) return -1; return (x > y ? 1 : x < y ? -1 : 0) * st.dir; });
      var top = o.top || [], lim = o.limit && !st.all ? o.limit : 1e9;
      var h = "<table class='jc-t' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'" + (o.id ? " id='" + o.id + "'" : "") + "><thead><tr>" + cols.map(function (q) { return "<th" + (q.l ? " class='l'" : "") + (q.s ? " data-jc-s='" + q.k + "' tabindex='0'" : "") + (q.tip ? " data-tip='" + esc(q.tip) + "'" : "") + ">" + q.h + (st.k === q.k ? (st.dir < 0 ? " ▾" : " ▴") : "") + "</th>"; }).join("") + "</tr></thead><tbody>";
      top.concat(r.slice(0, lim)).forEach(function (row) {
        var cl = (row._c || "") + (o.pick && !row._c ? " pick" : "") + (o.pick && row._c === "base" ? " pick" : "");
        h += "<tr" + (cl.trim() ? " class='" + cl.trim() + "'" : "") + (row.id != null ? " data-id='" + esc(row.id) + "'" : "") + ">" + cols.map(function (q, i) { var v = q.f(row); return i ? "<td" + (q.w ? " class='w'" : q.l ? " class='l'" : "") + ">" + v + "</td>" : "<th scope='row'>" + v + "</th>"; }).join("") + "</tr>";
      });
      h += "</tbody></table>"; if (r.length > lim) h += "<div class='jc-bt' style='padding:8px'><button data-jc-all='1'>Show all " + r.length + "</button></div>";
      el.innerHTML = h;
      if (o.after) o.after(el);
    }
    el.addEventListener("click", function (e) {
      var t = e.target.closest("[data-jc-s]"); if (t) { var k = t.getAttribute("data-jc-s"); if (st.k === k) st.dir = -st.dir; else { st.k = k; st.dir = -1; } draw(); return; }
      if (e.target.closest("[data-jc-all]")) { st.all = 1; draw(); return; }
      var r = e.target.closest("tr[data-id]"); if (r && o.pick && !e.target.closest("a")) o.pick(r.getAttribute("data-id"));
    });
    el.addEventListener("keydown", function (e) { if (e.key === "Enter" && e.target.hasAttribute && e.target.hasAttribute("data-jc-s")) e.target.click(); });
    draw();
    return { draw: draw, set: function (r) { rows = r; draw(); } };
  }

  function nice(lo, hi, n) { var s = (hi - lo) / (n || 5), p = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), m = s / p, k = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p, out = []; for (var v = Math.ceil(lo / k) * k; v <= hi + k * 1e-6; v += k) out.push(Math.abs(v) < k * 1e-6 ? 0 : v); return out; }
  function yoy(s) { var m = {}, out = { d: [], v: [] }; s.d.forEach(function (d, i) { m[Math.round(t0(d))] = s.v[i]; }); s.d.forEach(function (d, i) { var t = Math.round(t0(d)) - 365, p = null; for (var k = 0; k < 9 && p == null; k++) p = m[t - k] != null ? m[t - k] : m[t + k]; if (ok(p) && p !== 0 && ok(s.v[i])) { out.d.push(d); out.v.push(s.diff ? s.v[i] - p : s.v[i] / p - 1); } }); return out; }

  /* a line chart. o: {series:[{id,name,color,d,v,w,dash,fill}], log, h, fmt, ranges, range, year (offer the change on a year), refs:[{v,name}], bands:[{a,b,color,name}], marks:[{d,name}], zero, end (label ends), fall (offer the fall from the high)} */
  function line(el, o) {
    var win = el.ownerDocument.defaultView, st = { r: o.range || "All", m: o.mode || "level", log: !!o.log };
    function clip(s) { if (st.r === "All") return s; var all = Math.max.apply(null, o.series.map(function (q) { return q.d.length ? t0(q.d[q.d.length - 1]) : 0; })), a = all - ({ "3M": 92, "6M": 183, "1Y": 366, "2Y": 731, "3Y": 1096, "5Y": 1827, "10Y": 3653 }[st.r] || 1e6), i = 0; while (i < s.d.length && t0(s.d[i]) < a) i++; return { d: s.d.slice(i), v: s.v.slice(i) }; }
    function shaped(s) {
      var x = s; if (st.m === "yoy") x = yoy(s); var c = clip(x);
      if (st.m === "fall") { var pk = -1e99, f = []; s.v.forEach(function (v) { if (ok(v)) pk = Math.max(pk, v); f.push(ok(v) ? v / pk - 1 : null); }); c = clip({ d: s.d, v: f }); }
      if (o.rebase && st.m === "level") { var b = null; for (var i = 0; i < c.v.length && b == null; i++) if (ok(c.v[i])) b = c.v[i]; c = { d: c.d, v: c.v.map(function (v) { return ok(v) ? v / b : v; }) }; }
      return { id: s.id, name: s.name, short: s.short, color: s.color, w: s.w, fill: s.fill, d: c.d, v: c.v };
    }
    function draw() {
      var W = Math.max(320, el.clientWidth || 900), H = o.h || (W < 560 ? 250 : 330), ss = o.series.filter(function (s) { return !s.off; }).map(shaped).filter(function (s) { return s.d.length > 1; });
      var log = st.log && st.m === "level", fmt = st.m !== "level" ? function (v) { return o.series[0].diff && st.m === "yoy" ? (o.fmt || num)(v) : pct(v, Math.abs(v) < .1 ? 1 : 0, st.m === "yoy"); } : (o.fmt || function (v) { return big(v, false); });
      var bt = "<div class='jc-bt'>"; (o.ranges || ["1Y", "3Y", "5Y", "All"]).forEach(function (r) { bt += "<button data-r='" + r + "'" + (st.r === r ? " class='on'" : "") + ">" + r + "</button>"; });
      if (o.year || o.fall) { bt += "<i></i><button data-m='level'" + (st.m === "level" ? " class='on'" : "") + ">" + (o.levelName || "Level") + "</button>"; if (o.year) bt += "<button data-m='yoy'" + (st.m === "yoy" ? " class='on'" : "") + ">Change on a year</button>"; if (o.fall) bt += "<button data-m='fall'" + (st.m === "fall" ? " class='on'" : "") + ">Fall from the high</button>"; }
      if (o.log && st.m === "level") bt += "<button data-l='1'" + (st.log ? " class='on'" : "") + " data-tip='Equal steps up the chart are equal percentage moves'>Log scale</button>";
      bt += "</div>";
      if (!ss.length) { el.innerHTML = "<div class='jc-ch'>" + bt + "<p class='jc-note'>Too few days for this view.</p></div>"; return bind(); }
      var lo = 1e99, hi = -1e99, a = 1e99, b = -1e99; ss.forEach(function (s) { s.v.forEach(function (v) { if (ok(v) && (!log || v > 0)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); a = Math.min(a, t0(s.d[0])); b = Math.max(b, t0(s.d[s.d.length - 1])); });
      (o.refs || []).forEach(function (r) { if (st.m === "level" && r.keep) { lo = Math.min(lo, r.v); hi = Math.max(hi, r.v); } });
      if ((o.zero || st.m === "yoy") && !log) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
      if (st.m === "yoy" && hi > 12) hi = 12;
      if (hi === lo) { hi += 1; lo -= 1; }
      var pad = log ? 0 : (hi - lo) * .04; if (log) { lo = Math.log(lo) - .05; hi = Math.log(hi) + .05; } else { hi += pad; if (lo !== 0) lo -= pad; }
      var L = 14 + Math.max(5, Math.max.apply(null, (log ? [Math.exp(lo), Math.exp(hi)] : nice(lo, hi, 5)).map(function (v) { return String(fmt(v)).length; }))) * 6.3, R = o.end === false ? 12 : W < 560 ? 12 : 128, T = 10, B = 24, X = function (t) { return L + (W - L - R) * (t - a) / ((b - a) || 1); }, Y = function (v) { v = log ? Math.log(v) : v; return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); };
      var s = "<svg viewBox='0 0 " + W + " " + H + "' role='img' aria-label='" + esc(o.label || ss.map(function (q) { return q.name; }).join(", ")) + "'>";
      (o.bands || []).forEach(function (q) { if (st.m !== "level") return; var y1 = Y(q.b), y0 = Y(q.a); if (y0 - y1 < 1) return; s += "<rect x='" + L + "' width='" + (W - L - R) + "' y='" + y1.toFixed(1) + "' height='" + (y0 - y1).toFixed(1) + "' fill='" + q.color + "' opacity='.13'/>"; });
      var tk = []; if (log) { var span = (hi - lo) / Math.LN10; for (var e = Math.floor(lo / Math.LN10) - 1; e <= hi / Math.LN10 + 1; e++) (span > 4 ? [1] : span > 1.4 ? [1, 3] : [1, 2, 3, 5, 7]).forEach(function (m) { var v = m * Math.pow(10, e); if (Math.log(v) >= lo && Math.log(v) <= hi) tk.push(v); }); } else tk = nice(lo, hi, H < 220 ? 4 : 5);
      tk.forEach(function (v) { var y = Y(v).toFixed(1); s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + y + "' y2='" + y + "' stroke='" + (v === 0 ? "#3a4150" : "#1a1e26") + "'/><text x='" + (L - 6) + "' y='" + (+y + 4) + "' text-anchor='end'>" + esc(fmt(v)) + "</text>"; });
      var y0 = new Date(a * 864e5).getUTCFullYear(), y1 = new Date(b * 864e5).getUTCFullYear(), n = y1 - y0, stp = Math.max(1, Math.ceil(n / (W < 560 ? 5 : 11)));
      if (n >= 2) for (var y = y0 + 1; y <= y1; y++) { if ((y - y0) % stp) continue; var x = X(Date.UTC(y, 0, 1) / 864e5); if (x > W - R - 10) continue; s += "<text x='" + x.toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle'>" + y + "</text>"; }
      else { var mm = Math.max(1, Math.round((b - a) / 30.4 / (W < 560 ? 4 : 8))), dd = new Date(a * 864e5); for (var k = 1; k < 40; k += mm) { var q = Date.UTC(dd.getUTCFullYear(), dd.getUTCMonth() + k, 1), xx = X(q / 864e5); if (xx > W - R - 8) break; s += "<text x='" + xx.toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle'>" + MON[new Date(q).getUTCMonth()] + (new Date(q).getUTCMonth() === 0 || k === 1 ? " " + new Date(q).getUTCFullYear() : "") + "</text>"; } }
      (o.marks || []).forEach(function (m) { var t = t0(m.d); if (t < a || t > b) return; var x = X(t).toFixed(1); s += "<line x1='" + x + "' x2='" + x + "' y1='" + T + "' y2='" + (H - B) + "' stroke='#59606e' stroke-dasharray='3 4'/><text class='o' x='" + (+x + 4) + "' y='" + (T + 10) + "'>" + esc(m.name) + "</text>"; });
      ss.forEach(function (q) {
        var p = "", up = false, st0 = Math.max(1, Math.floor(q.d.length / 1800)), x1 = 0, x0 = null; for (var i = 0; i < q.d.length; i++) { if (i % st0 && i !== q.d.length - 1) continue; var v = q.v[i]; if (!ok(v) || (log && v <= 0)) { up = false; continue; } x1 = X(t0(q.d[i])); if (x0 == null) x0 = x1; p += (up ? "L" : "M") + x1.toFixed(1) + " " + Y(v).toFixed(1); up = true; }
        if (q.fill || (ss.length === 1 && st.m === "fall")) s += "<path d='" + p + "L" + x1.toFixed(1) + " " + Y(st.m === "fall" ? 0 : log ? Math.exp(lo) : Math.max(lo, 0)).toFixed(1) + "L" + (x0 || L).toFixed(1) + " " + Y(st.m === "fall" ? 0 : log ? Math.exp(lo) : Math.max(lo, 0)).toFixed(1) + "Z' fill='" + q.color + "' opacity='.10'/>";
        s += "<path data-line='" + esc(q.id || q.name) + "' d='" + p + "' fill='none' stroke='" + q.color + "' stroke-width='" + (q.w || 2) + "' stroke-linejoin='round' stroke-linecap='round'/>";
      });
      (o.refs || []).forEach(function (r) { if (st.m !== "level") return; var lv = log ? Math.log(r.v) : r.v; if (lv < lo || lv > hi) return; var y = Y(r.v).toFixed(1); s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + y + "' y2='" + y + "' stroke='#a6acb8' stroke-width='1.3' stroke-dasharray='6 4'/><text class='o' x='" + (L + 4) + "' y='" + (+y - 5) + "'>" + esc(r.name) + "</text>"; });
      var ends = ss.map(function (q) { var i = q.v.length - 1; while (i > 0 && !ok(q.v[i])) i--; return { q: q, x: X(t0(q.d[i])), y: Y(q.v[i]), v: q.v[i] }; }).sort(function (p, q) { return p.y - q.y; });
      ends.forEach(function (e) { s += "<circle cx='" + e.x.toFixed(1) + "' cy='" + e.y.toFixed(1) + "' r='4' fill='" + e.q.color + "' stroke='#000' stroke-width='2'/>"; });
      if (R > 50 && ends.length <= 5) { var last = -99; ends.forEach(function (e) { var y = Math.max(e.y + 4, last + 14); last = y; s += "<text class='v' x='" + (W - R + 9) + "' y='" + y.toFixed(1) + "'>" + esc(fmt(e.v)) + (ends.length > 1 ? " " + esc((e.q.short || e.q.name).slice(0, 13)) : "") + "</text>"; }); }
      s += "<line data-x='1' x1='0' x2='0' y1='" + T + "' y2='" + (H - B) + "' stroke='#7d8594' visibility='hidden'/></svg><div class='jc-tip' hidden></div>";
      var lg = ss.length > 1 || o.legend ? "<div class='jc-lg'>" + ss.map(function (q) { return "<span><i style='background:" + q.color + "'></i>" + esc(q.name) + "</span>"; }).join("") + "</div>" : "";
      el.innerHTML = "<div class='jc-ch'>" + bt + lg + "<div style='position:relative' data-plot='1'>" + s + "</div></div>";
      bind(); var pl = el.querySelector("[data-plot]"), tip = pl.querySelector(".jc-tip"), xl = pl.querySelector("[data-x]");
      function move(ev) {
        var bx = pl.getBoundingClientRect(), px = (ev.clientX - bx.left) / bx.width * W; if (px < L || px > W - R + 6) { out(); return; }
        var t = a + (px - L) / (W - L - R) * (b - a), day = null, rows = ss.map(function (q) { var i = 0, j = q.d.length - 1; while (i < j) { var m = (i + j) >> 1; if (t0(q.d[m]) < t) i = m + 1; else j = m; } if (i && Math.abs(t0(q.d[i - 1]) - t) < Math.abs(t0(q.d[i]) - t)) i--; if (Math.abs(t0(q.d[i]) - t) > 40) return ""; if (!day || Math.abs(t0(q.d[i]) - t) < Math.abs(t0(day) - t)) day = q.d[i]; return "<div><i style='background:" + q.color + "'></i>" + esc(q.name) + " <b>" + esc(fmt(q.v[i])) + "</b></div>"; }).join("");
        if (!day) { out(); return; } var gx = X(t0(day)); xl.setAttribute("x1", gx); xl.setAttribute("x2", gx); xl.setAttribute("visibility", "visible");
        tip.innerHTML = "<div style='color:#a6acb8'>" + dt(day) + "</div>" + rows; tip.hidden = false; var left = gx / W * bx.width; tip.style.left = (left + tip.offsetWidth + 16 > bx.width ? Math.max(0, left - tip.offsetWidth - 12) : left + 12) + "px"; tip.style.top = "8px";
      }
      function out() { tip.hidden = true; xl.setAttribute("visibility", "hidden"); }
      pl.addEventListener("pointermove", move); pl.addEventListener("pointerdown", move); pl.addEventListener("pointerleave", out);
    }
    function bind() { el.querySelectorAll("button[data-r],button[data-m],button[data-l]").forEach(function (b) { b.onclick = function () { if (b.hasAttribute("data-l")) st.log = !st.log; else if (b.dataset.r) st.r = b.dataset.r; else st.m = b.dataset.m; draw(); }; }); }
    draw(); var tm; win.addEventListener("resize", function () { win.clearTimeout(tm); tm = win.setTimeout(draw, 200); });
    return { set: function (n) { Object.assign(o, n); draw(); }, state: st };
  }

  /* level bars either side of zero: rows [[name, value, tip, color]] */
  function bars(rows, fmt, o) {
    o = o || {}; var m = Math.max.apply(null, rows.map(function (r) { return Math.abs(r[1]) || 0; })) || 1, neg = rows.some(function (r) { return r[1] < 0; }), z = neg ? 50 : 0;
    return rows.map(function (r) { var w = Math.abs(r[1] || 0) / m * (neg ? 50 : 100); return "<div class='jc-row'" + (r[2] ? " data-tip='" + esc(r[2]) + "'" : "") + "><span class='nm'>" + esc(r[0]) + "</span><span class='bk'>" + "<i style='" + (r[1] < 0 ? "right:" + (100 - z) + "%;border-radius:4px 0 0 4px" : "left:" + z + "%") + ";width:" + w.toFixed(1) + "%;background:" + (r[3] || (neg ? (r[1] < 0 ? "#eb6263" : "#338ced") : o.color || "#338ced")) + "'></i></span><span class='vl'>" + fmt(r[1]) + "</span></div>"; }).join("");
  }
  /* colour of a value between -m and m: red, grey, blue (or green) on black */
  function heat(v, m, inv) {
    if (!ok(v)) return "background:#0b0c0f;color:#59606e"; var x = Math.max(-1, Math.min(1, v / m)); if (inv) x = -x; var a = Math.pow(Math.abs(x), .75), c = x > 0 ? [35, 122, 208] : [205, 66, 72], g = [32, 34, 40];
    return "background:rgb(" + c.map(function (q, i) { return Math.round(g[i] + (q - g[i]) * a); }).join(",") + ");color:#fff";
  }
  /* the table of tested readings (cs_signals.test_row): what the price did after each one, early and recent, against every other day */
  var WORD = { edge: ["g", "Had an edge"], hint: ["y", "Weak hint"], none: ["r", "No edge"], "short": ["", "Too few cases"] };
  function tests(el, rows, h, o) {
    o = o || {};
    function cell(x) { if (!x || x.avg == null) return "<span class='mut'>too few</span>"; return sg(x.mid, 0) + " <small>/ " + pct(x.rest_mid, 0, true) + "</small>"; }
    function g(r, k, f) { var x = r.h[h] && r.h[h][k]; return x && x[f] != null ? x[f] : null; }
    return table(el, [
      { k: "n", h: "Reading", l: 1, f: function (r) { return "<span data-tip='" + esc(r.what) + "'>" + esc(r.name) + "</span>"; } },
      { k: "o", h: "Today", f: function (r) { return r.on == null ? "–" : r.on ? "<span class='jc-chip y'>On</span>" : "<span class='mut'>off</span>"; } },
      { k: "v", h: "Verdict", l: 1, f: function (r) { var w = WORD[r.verdict]; return "<span class='jc-chip " + w[0] + "'>" + w[1] + "</span>"; } },
      { k: "l", h: "Recent years: middle move<br>after it / other days", s: function (r) { return g(r, "late", "mid"); }, f: function (r) { return cell(r.h[h] && r.h[h].late); } },
      { k: "e", h: "Early years: middle move<br>after it / other days", s: function (r) { return g(r, "early", "mid"); }, f: function (r) { return cell(r.h[h] && r.h[h].early); } },
      { k: "p", h: "Chance it<br>was luck", tip: "Recent years: share of 400 random placings of the same days with a gap as wide", s: function (r) { var v = g(r, "late", "p"); return v == null ? null : -v; }, f: function (r) { return pct(g(r, "late", "p"), 0); } },
      { k: "c", h: "Separate<br>times", tip: "How many separate spells the reading was on, all years", s: function (r) { return g(r, "whole", "runs"); }, f: function (r) { return num(g(r, "whole", "runs")); } }], rows, { id: o.id });
  }
  /* the start every page shares: reads its document, fills the status line, draws, and says so when it can't */
  function page(win, url, ready, draw) {
    var d = win.document; start(win);
    return get(win, url).then(function (j) {
      d.getElementById("x-status").textContent = "Through " + dt(j.as_of) + " · built " + String(j.generated_at).slice(0, 16).replace("T", " ") + " UTC";
      draw(j, function (id) { return d.getElementById(id); }); d.body.setAttribute(ready, "1");
    }).catch(function (e) { d.body.setAttribute(ready, "error"); d.getElementById("x-status").textContent = "Could not read the file (" + (e && e.message || e) + ")."; d.getElementById("x-read").textContent = "It is written once a day; try again in a minute."; if (win.console) win.console.error(e); });
  }
  /* one line under a table of tests */
  function tested(ts) {
    var e = ts.filter(function (t) { return t.verdict === "edge"; }), h = ts.filter(function (t) { return t.verdict === "hint"; });
    return "<b>" + (e.length ? e.map(function (t) { return esc(t.name); }).join(", ") + " had an edge in both periods." : "None of the " + ts.length + " readings had an edge in both periods.") + "</b>" + (h.length ? " " + h.map(function (t) { return esc(t.name); }).join(", ") + (h.length > 1 ? " are weak hints" : " is a weak hint") + ": the right way both times, but no more than luck could do." : "");
  }
  /* buttons that switch one drawing: xs [[id, name]] */
  function pick(el, xs, on, fn) { function draw() { el.innerHTML = xs.map(function (x) { return "<button data-p='" + esc(x[0]) + "'" + (x[0] === on ? " class='on'" : "") + ">" + esc(x[1]) + "</button>"; }).join(""); } el.onclick = function (e) { var b = e.target.closest("[data-p]"); if (!b) return; on = b.dataset.p; draw(); fn(on); }; draw(); fn(on); }
  var api = { page: page, tested: tested, pick: pick, tests: tests, WORD: WORD, COL: COL, PAGES: PAGES, esc: esc, ok: ok, pct: pct, big: big, price: price, num: num, dt: dt, sg: sg, t0: t0, start: start, get: get, tiles: tiles, table: table, line: line, bars: bars, heat: heat, yoy: yoy, MON: MON, CSS: CSS };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHC = api;
})(typeof window !== "undefined" ? window : globalThis);
