/* jh-whats-hot.js 1.0.0 - What's hot: the front of the desktop app (index.html #hd-hot) and its own page (whats-hot.html).
   One document for both, and for the phone app: /data/whats-hot.json (justhodl-whats-hot); day by day counts in /data/whats-hot/history.json.
   Khalid, 2027-01-01: "In both desktop and mobile app you should highlist hottest themes, hottest etfs, hottest stocks. Etfs and stocks with
   biggest inflows and outflows. Stocks and etfs and themes witn biggest mentions". jh-reskin-skip */
(function (root) {
  "use strict";
  var KEY = "/data/whats-hot.json", HIST = "/data/whats-hot/history.json";
  var MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");
  var KINDS = [["themes", "Themes"], ["etfs", "ETFs"], ["stocks", "Stocks"]];
  var SPANS = [["d", "1 day", "the last day"], ["w", "1 week", "the last five sessions"], ["m", "1 month", "the last 20 sessions"]];

  /* ------------------------------------------------------------------ words and numbers */
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function ok(v) { return typeof v === "number" && isFinite(v); }
  function day(s, yr) { return s ? MON[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) + (yr ? ", " + s.slice(0, 4) : "") : "–"; }
  function pct(v, d) { if (!ok(v)) return "–"; var a = Math.abs(v), t = a.toFixed(d == null ? (a < 99.95 ? 1 : 0) : d); return (+t === 0 ? "" : v < 0 ? "−" : "+") + t + "%"; }
  function pc(v) { return ok(v) ? '<span class="' + (v >= 0 ? "wh-up" : "wh-dn") + '">' + pct(v) + "</span>" : '<span class="wh-mut">–</span>'; }
  function cash(v, sign) {
    if (!ok(v)) return "–"; if (!v) return "$0";
    var a = Math.abs(v), t = a >= 9.995e11 ? (a / 1e12).toFixed(2) + "T" : a >= 9.995e9 ? (a / 1e9).toFixed(1) + "B" : a >= 9.995e8 ? (a / 1e9).toFixed(2) + "B" : a >= 1e6 ? Math.round(a / 1e6) + "M" : Math.round(a / 1e3) + "K";
    return (sign === false ? "" : v < 0 ? "−" : "+") + "$" + t;
  }
  function cc(v) { return ok(v) ? '<span class="' + (v >= 0 ? "wh-up" : "wh-dn") + '">' + cash(v) + "</span>" : '<span class="wh-mut">–</span>'; }
  function num(v) { return ok(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function times(r) { return r.new ? "new" : ok(r.x) ? (r.x >= 9.95 ? Math.round(r.x) : r.x.toFixed(1)) + "×" : ""; }
  function TC(s) { return String(s || "").replace(/,? (Common Stock|Class [A-C]|American Depositary Shares?|Ordinary Shares?).*$/i, "").replace(/,? (Inc|Incorporated|Corporation|Corp|Company|Ltd|Limited|plc|N\.V|S\.A|SE|AG|Co)\.?$/i, "").replace(/,$/, ""); }
  function heatColor(h) { var t = Math.max(0, Math.min(1, (h - 50) / 50)); return "rgb(" + [255, Math.round(196 - 128 * t), Math.round(70 - 30 * t)].join(",") + ")"; }
  function href(kind, r) { return kind === "themes" ? "/theme-heat.html" : "/chart.html?s=" + encodeURIComponent(r.t || r.k); }

  /* ------------------------------------------------------------------ small pictures */
  function heatBar(h) { return '<i class="wh-bar"><u style="width:' + Math.max(2, h).toFixed(0) + "%;background:" + heatColor(h) + '"></u></i><b class="wh-n">' + Math.round(h) + "</b>"; }
  /* how far this week is from a usual one: the white mark is a usual week, the end of the track three of them */
  function talkBar(r) { var x = r.new ? 3 : ok(r.x) ? Math.min(3, r.x) : null; return '<i class="wh-bar wh-talk">' + (x == null ? "" : '<u style="width:' + Math.max(2, 100 * x / 3).toFixed(1) + "%" + (x >= 1.5 ? ";background:#ffb020" : "") + '"></u><s style="left:33.3%"></s>') + '</i><b class="wh-n">' + num(r.n) + "</b>"; }
  function weeks(a) {
    if (!a || !a.length) return ""; var m = Math.max.apply(null, a.concat([1])), n = a.length;
    return '<svg class="wh-wk" viewBox="0 0 ' + n * 6 + ' 18" preserveAspectRatio="none" aria-hidden="true">' + a.map(function (v, i) { var h = Math.max(1, 17 * v / m); return '<rect x="' + (i * 6 + 0.7) + '" y="' + (18 - h).toFixed(1) + '" width="4.6" height="' + h.toFixed(1) + '" class="' + (i === n - 1 ? "on" : "") + '"/>'; }).join("") + "</svg>";
  }
  function name(kind, r) { return kind === "themes" ? "<b>" + esc(r.name) + "</b>" : "<b>" + esc(r.t || r.k) + "</b><small>" + esc(TC(r.name)) + "</small>"; }

  /* ------------------------------------------------------------------ the front: nine small cards */
  function card(title, sub, body, more) { return '<article class="wh-card"><h3>' + title + "<span>" + sub + "</span></h3>" + body + "</article>"; }
  function frontHot(doc, kind, label) {
    var rows = doc.hot[kind].slice(0, 5);
    return card("Hottest " + label, "heat, and the last week", "<ol>" + rows.map(function (r) { return '<li><a title="' + esc(r.name) + '" href="' + href(kind, r) + '">' + name(kind, r) + '</a><span class="wh-v">' + heatBar(r.heat) + "</span><em>" + pc(r.w) + "</em></li>"; }).join("") + "</ol>");
  }
  function frontFlow(rows, v, title, sub, side) {
    var max = Math.max.apply(null, rows.map(function (r) { return Math.abs(r[v]); }).concat([1]));
    return card(title, sub, "<ol>" + rows.slice(0, 5).map(function (r) { return '<li><a title="' + esc(r.name) + '" href="' + href("etfs", r) + '">' + name("etfs", r) + '</a><span class="wh-v"><i class="wh-bar"><u class="' + side + '" style="width:' + Math.max(2, 100 * Math.abs(r[v]) / max).toFixed(0) + '%"></u></i></span><em>' + cc(r[v]) + "</em></li>"; }).join("") + "</ol>");
  }
  function frontTalk(doc, kind, label) {
    var rows = doc.mentions[kind].top.slice(0, 5);
    return card("Most mentioned " + label, "this week, and times a usual week", "<ol>" + rows.map(function (r) { return '<li><a title="' + esc(r.name) + '" href="/whats-hot.html#s-talk">' + name(kind, r) + '</a><span class="wh-v">' + talkBar(r) + "</span><em class='" + (r.new || r.x >= 1.5 ? "wh-hot" : "") + "'>" + (times(r) || "–") + "</em></li>"; }).join("") + "</ol>");
  }
  function front(doc) {
    var f = doc.flows, b = doc.bench, m = doc.mentions, t = doc.test;
    return '<header><h2>What’s hot</h2><p><b>S&amp;P 500</b> ' + pc(b.w) + " this week, " + pc(b.y) + " in a year</p><a href=\"/whats-hot.html\">Open the whole list</a></header>" +
      '<div class="wh-row wh-3">' + frontHot(doc, "themes", "themes") + frontHot(doc, "etfs", "ETFs") + frontHot(doc, "stocks", "stocks") + "</div>" +
      '<div class="wh-row wh-4">' + frontFlow(f.etfs.w.in, "flow", "ETFs: money in", "one week", "in") + frontFlow(f.etfs.w.out, "flow", "ETFs: money out", "one week", "out") +
      frontFlow(f.stocks.w.in, "press", "Stocks: money in", "one week, estimate", "in") + frontFlow(f.stocks.w.out, "press", "Stocks: money out", "one week, estimate", "out") + "</div>" +
      '<div class="wh-row wh-3">' + frontTalk(doc, "stocks", "stocks") + frontTalk(doc, "etfs", "ETFs") + frontTalk(doc, "themes", "themes") + "</div>" +
      '<p class="wh-foot">Closes of ' + day(doc.as_of) + ". Mentions: headlines and Reddit, " + day(m.from) + " to " + day(m.to) + "; the white mark is a usual week, the full bar three. Hot is not a reason to buy" + (t && ok(t.hot) ? ": buying the 20 hottest stocks made " + (100 * t.hot).toFixed(1) + "% a year since " + t.from.slice(0, 4) + ", the S&amp;P 500 " + (100 * t.sp).toFixed(1) + "%." : ".") + "</p>";
  }
  var CSS = ".wh{--wh-tx:#e8ebf1;--wh-tx2:#a6acb8;--wh-tx3:#8a91a0;--wh-line:#242833;--wh-bg:#0d0f13;color:var(--wh-tx);font-family:Inter,system-ui,sans-serif}.wh *{box-sizing:border-box}.wh h2,.wh h3,.wh h4,.wh h3 span,.wh th,.wh th *,.wh td,.wh p,.wh li,.wh em,.wh b{font-family:Inter,system-ui,sans-serif!important;letter-spacing:0!important;text-transform:none!important}.wh-up{color:#2fbf71}.wh-dn{color:#ff5c6c}.wh-mut{color:#8a91a0}" +
    ".wh-front{margin:0 0 12px}.wh-front header{display:flex;flex-wrap:wrap;align-items:baseline;gap:4px 16px;margin:0 0 8px}.wh-front h2{margin:0;font-size:19px;font-weight:700}.wh-front header p{margin:0;font-size:13px;color:var(--wh-tx2)}.wh-front header a{margin-left:auto;font-size:13px;color:#4da3ff;text-decoration:none}.wh-front header a:hover{text-decoration:underline}" +
    ".wh-row{display:grid;gap:10px;margin:0 0 10px}.wh-3{grid-template-columns:repeat(3,minmax(0,1fr))}.wh-4{grid-template-columns:repeat(4,minmax(0,1fr))}" +
    ".wh-card{background:var(--wh-bg);border:1px solid var(--wh-line);border-radius:10px;padding:10px 12px;min-width:0}.wh-card h3{margin:0 0 5px;font-size:13.5px;font-weight:650;color:var(--wh-tx);display:flex;justify-content:space-between;gap:8px;text-transform:none;letter-spacing:0}.wh-card h3 span{font-weight:400;font-size:11.5px;color:var(--wh-tx3);text-align:right}" +
    ".wh-card ol{list-style:none;margin:0;padding:0}.wh-card li{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(70px,1fr) 58px;gap:8px;align-items:center;min-height:25px;font-size:12.8px;border-top:1px solid #171a21}.wh-4 .wh-card li{grid-template-columns:minmax(0,1.25fr) minmax(36px,.7fr) 64px}.wh-card li:first-child{border-top:0}.wh-card li a{color:inherit;text-decoration:none;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-width:0}.wh-card li a:hover b{text-decoration:underline}.wh-card li b{font-weight:650}.wh-card li small{margin-left:6px;font-size:11.5px;color:var(--wh-tx3)}.wh-card em{font-style:normal;text-align:right;font-variant-numeric:tabular-nums;font-size:12.5px;color:var(--wh-tx2)}.wh-card em.wh-hot{color:#ffb020;font-weight:650}" +
    ".wh-v{display:flex;align-items:center;gap:7px;min-width:0}.wh-bar{position:relative;flex:1;height:8px;border-radius:4px;background:#1b1f27;min-width:30px}.wh-bar u{position:absolute;left:0;top:0;bottom:0;border-radius:4px;background:#4da3ff}.wh-bar u.in{background:#2fbf71}.wh-bar u.out{background:#ff5c6c}.wh-bar s{position:absolute;top:-3px;bottom:-3px;width:2px;background:#fff;text-decoration:none}.wh-n{min-width:26px;text-align:right;font-variant-numeric:tabular-nums;font-weight:600;font-size:12.3px}" +
    ".wh-foot{margin:2px 0 0;font-size:12px;line-height:1.5;color:var(--wh-tx3)}.wh-wk{width:48px;margin-left:auto;height:18px;display:block}.wh-wk rect{fill:#3a4152}.wh-wk rect.on{fill:#4da3ff}" +
    "@media(max-width:1180px){.wh-4{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:860px){.wh-3,.wh-4{grid-template-columns:minmax(0,1fr)}}";
  function css(doc) { if (doc.getElementById("wh-css")) return; var s = doc.createElement("style"); s.id = "wh-css"; s.textContent = CSS; doc.head.appendChild(s); }
  function get(win, url) { return win.fetch(url, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(String(r.status)); return r.json(); }); }
  function mountFront(win) {
    var d = win.document, el = d.getElementById("hd-hot"); if (!el) return Promise.resolve(null);
    css(d);
    return get(win, KEY).then(function (doc) { el.innerHTML = front(doc); el.style.minHeight = ""; el.hidden = false; el.dataset.whReady = "1"; return doc; }).catch(function () { el.hidden = true; el.dataset.whReady = "0"; return null; });
  }

  /* ------------------------------------------------------------------ the page */
  function page(win) {
    var d = win.document, $ = function (i) { return d.getElementById(i); }, st = { kind: "stocks", span: "w", by: "press", talk: "top", one: null }, doc, hist;
    css(d);
    function chips(id, list, on, fn) { $(id).innerHTML = list.map(function (x) { return '<button type="button" class="whp-chip' + (x[0] === on ? " on" : "") + '" data-v="' + x[0] + '" aria-pressed="' + (x[0] === on) + '">' + x[1] + "</button>"; }).join(""); $(id).onclick = function (e) { var b = e.target.closest("button"); if (b) fn(b.dataset.v); }; }
    function hot() {
      var h = doc.hot, b = doc.bench;
      $("wh-hot").innerHTML = KINDS.map(function (K) {
        var k = K[0], theme = k === "themes", rows = h[k], stock = k === "stocks";
        return '<div class="whp-card"><h3>' + K[1] + ' <span>' + rows.length + " hottest of " + num(h.of[k]) + "</span></h3><table data-jh-nosort='1' data-jh-own-order='1' data-jhx-off='1'><thead><tr><th class='n'>Name</th><th>Heat</th><th>1 week</th><th>1 month</th><th>1 year</th><th>" + (stock ? "Via ETFs, week" : "Money, week") + "</th></tr></thead><tbody>" +
          '<tr class="sp"><th class="n"><b>S&amp;P 500</b></th><td></td><td>' + pc(b.w) + "</td><td>" + pc(b.m) + "</td><td>" + pc(b.y) + "</td><td>" + cc(b.flow_w) + "</td></tr>" +
          rows.map(function (r) { return '<tr data-go="' + href(k, r) + '"><th class="n"><i>' + r.rank + "</i>" + name(k, r) + (r.new ? '<span class="whp-new">new</span>' : "") + '</th><td class="h"><span class="wh-v">' + heatBar(r.heat) + "</span></td><td>" + pc(r.w) + "</td><td>" + pc(r.m) + "</td><td>" + pc(r.y) + "</td><td>" + cc(r.flow_w) + "</td></tr>"; }).join("") + "</tbody></table></div>";
      }).join("");
    }
    function side(rows, v, cls, max, kind) {
      return "<ol>" + rows.map(function (r) { return '<li data-go="' + href("etfs", r) + '"><span class="nm">' + name("etfs", r) + '</span><i class="wh-bar"><u class="' + cls + '" style="width:' + Math.max(1, 100 * Math.abs(r[v]) / max).toFixed(1) + '%"></u></i><b>' + cc(r[v]) + "</b><em>" + (ok(r.share) && !(kind === "stocks" && v === "funds") ? Math.abs(r.share).toFixed(Math.abs(r.share) < 9.95 ? 1 : 0) + "%" : "") + "</em><em>" + pc(r.chg) + "</em></li>"; }).join("") + "</ol>";
    }
    function flows() {
      var f = doc.flows, s = st.span, e = f.etfs[s], q = f.stocks[s], v = st.by === "press" ? "press" : "funds", qi = v === "press" ? q.in : q.funds_in, qo = v === "press" ? q.out : q.funds_out, words = SPANS.filter(function (x) { return x[0] === s; })[0];
      chips("wh-span", SPANS, s, function (x) { st.span = x; flows(); });
      function block(title, sub, i, o, v, kind, heads) {
        var max = Math.max.apply(null, i.concat(o).map(function (r) { return Math.abs(r[v]); }).concat([1]));
        return '<div class="whp-card"><h3>' + title + " <span>" + sub + '</span></h3><div class="whp-two"><div><h4 class="wh-up">Money in <span>' + heads + "</span></h4>" + side(i, v, "in", max, kind) + '</div><div><h4 class="wh-dn">Money out <span>' + heads + "</span></h4>" + side(o, v, "out", max, kind) + "</div></div></div>";
      }
      var b = doc.bench, bf = { d: b.flow_d, w: b.flow_w, m: b.flow_m }[s];
      $("wh-flow-sp").innerHTML = "<b>S&amp;P 500</b> (its largest fund, SPY): " + cc(bf) + " in " + words[2] + ", price " + pc({ d: b.d, w: b.w, m: b.m }[s]);
      $("wh-flow-etf").innerHTML = block("ETFs", "shares created less shares redeemed, " + words[2] + " to " + day(f.as_of), e.in, e.out, "flow", "etfs", "share of the fund, price");
      $("wh-flow-stock").innerHTML = block("Stocks", (v === "press" ? "an estimate from trading, " : "money that came through the funds holding it, ") + words[2] + " to " + day(f.stocks_as_of), qi, qo, v, "stocks", v === "press" ? "share of its trading, price" : "price");
      chips("wh-by", [["press", "Estimate from trading"], ["funds", "Through ETFs that hold it"]], st.by, function (x) { st.by = x; flows(); });
    }
    function find(k) { var o = null; KINDS.forEach(function (K) { var l = doc.mentions[K[0]]; l.top.concat(l.jump).forEach(function (r) { if (r.k === k && !o) o = { kind: K[0], r: r }; }); }); return o; }
    function talk() {
      var m = doc.mentions, sp = m.sp;
      chips("wh-tk", [["top", "Most mentioned"], ["jump", "Jumping"]], st.talk, function (x) { st.talk = x; talk(); });
      $("wh-talk").innerHTML = ["stocks", "etfs", "themes"].map(function (k) {
        var rows = m[k][st.talk].slice(0, 20), K = { stocks: "Stocks", etfs: "ETFs", themes: "Themes" }[k];
        function row(r, cls) { return '<tr class="' + cls + (st.one === r.k ? " on" : "") + '"' + (cls ? "" : ' data-k="' + esc(r.k) + '" tabindex="0"') + '><th class="n">' + (cls ? "<b>S&amp;P 500</b>" : name(k, r)) + '</th><td class="h"><span class="wh-v">' + talkBar(r) + '</span></td><td class="' + (r.new || r.x >= 1.5 ? "hot" : "") + '">' + (times(r) || "–") + "</td><td>" + weeks(r.wk) + "</td><td>" + num(r.news) + "</td><td>" + (ok(r.reddit) ? num(r.reddit) : "–") + "</td></tr>"; }
        return '<div class="whp-card"><h3>' + K + " <span>" + (k === "themes" ? "headlines that name it" : "headlines and Reddit") + "</span></h3>" + (rows.length ? "<table data-jh-nosort='1' data-jh-own-order='1' data-jhx-off='1'><thead><tr><th class='n'>Name</th><th>Mentions</th><th>Times usual</th><th>9 weeks</th><th>News</th><th>Reddit</th></tr></thead><tbody>" + (sp && st.talk === "top" ? row(sp, "sp") : "") + rows.map(function (r) { return row(r, ""); }).join("") + "</tbody></table>" : '<p class="whp-note">Nothing here is talked about half again as much as usual.</p>') + "</div>";
      }).join("");
    }
    function one(k, go) {
      var f = find(k); if (!f) return; st.one = k; talk();
      var r = f.r, s = hist && hist.k[k], h = "<h3>" + name(f.kind, r) + " <span>" + num(r.n) + " mentions from " + day(doc.mentions.from) + " to " + day(doc.mentions.to) + (ok(r.usual) ? ", a usual week brings " + num(r.usual) : "") + "</span></h3>";
      if (s) h += line(hist.days, s);
      h += (r.ex || []).length ? '<ul class="whp-ex">' + r.ex.map(function (x) { return "<li>" + (/^https?:\/\//.test(x.u) ? '<a href="' + esc(x.u) + '" target="_blank" rel="noopener noreferrer">' + esc(x.t) + "</a>" : esc(x.t)) + "<span>" + esc(x.site) + ", " + day(x.d) + "</span></li>"; }).join("") + "</ul>" : '<p class="whp-note">No headline this week; the talk is on Reddit.</p>';
      $("wh-one").innerHTML = h; $("wh-one").hidden = false; if (go) $("wh-one").scrollIntoView({ block: "nearest", behavior: "smooth" });
    }
    /* a bar a day: headlines under, Reddit on top */
    function line(days, s) {
      var W = 1000, H = 190, L = 40, B = 24, T = 10, n = days.length, sum = days.map(function (_, i) { return (s.news[i] || 0) + ((s.reddit || [])[i] || 0); }), m = Math.max.apply(null, sum.concat([4])), w = (W - L) / n, y = function (v) { return T + (H - T - B) * (1 - v / m); }, o = "", i;
      [0.5, 1].forEach(function (g) { o += '<line class="g" x1="' + L + '" x2="' + W + '" y1="' + y(m * g) + '" y2="' + y(m * g) + '"/><text x="' + (L - 6) + '" y="' + (y(m * g) + 4) + '" text-anchor="end">' + num(m * g) + "</text>"; });
      for (i = 0; i < n; i++) {
        var a = s.news[i] || 0, b = (s.reddit || [])[i] || 0, x = L + i * w, tip = day(days[i], true) + ": " + (s.news[i] == null ? "headlines not read" : num(a) + " headlines") + (s.reddit ? ", " + (s.reddit[i] == null ? "Reddit not read" : num(b) + " on Reddit") : "");
        o += '<g><title>' + tip + '</title><rect x="' + x.toFixed(1) + '" y="' + T + '" width="' + w.toFixed(1) + '" height="' + (H - T - B) + '" fill="transparent"/><rect class="nw" x="' + (x + w * .1).toFixed(1) + '" width="' + (w * .8).toFixed(1) + '" y="' + y(a).toFixed(1) + '" height="' + (H - B - y(a)).toFixed(1) + '"/>' + (b ? '<rect class="rd" x="' + (x + w * .1).toFixed(1) + '" width="' + (w * .8).toFixed(1) + '" y="' + y(a + b).toFixed(1) + '" height="' + (y(a) - y(a + b)).toFixed(1) + '"/>' : "") + "</g>";
        if (days[i].slice(8) === "01" && i < n - 3) o += '<text x="' + x.toFixed(1) + '" y="' + (H - 6) + '">' + day(days[i], days[i].slice(5, 7) === "01") + "</text>";
      }
      return '<div class="whp-key"><i class="nw"></i>Headlines' + (s.reddit ? '<i class="rd"></i>Reddit' : "") + ' <span>a bar a day; headlines are read from ' + day(days[Math.max(0, s.news.findIndex(function (v) { return v != null; }))], true) + '</span></div><svg class="whp-line" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Mentions by day">' + o + "</svg>";
    }
    function say() {
      var h = doc.hot, f = doc.flows, m = doc.mentions, j = m.stocks.jump[0], t = doc.test, e = f.etfs.w;
      $("wh-say").innerHTML = "<p><b>" + esc(h.themes[0].name) + "</b> is the hottest theme, <b>" + esc(h.etfs[0].name) + "</b> the hottest ETF and <b>" + esc(TC(h.stocks[0].name)) + "</b> the hottest stock.</p>" +
        "<p>Last week the most money went into <b>" + esc(e.in[0].name) + "</b> (" + cc(e.in[0].flow) + ") and out of <b>" + esc(e.out[0].name) + "</b> (" + cc(e.out[0].flow) + ").</p>" +
        "<p><b>" + esc(TC(m.stocks.top[0].name)) + "</b> is the most mentioned stock" + (j ? ", and talk about <b>" + esc(TC(j.name)) + "</b> jumped the most" : "") + ".</p>";
      $("wh-test").innerHTML = t && ok(t.hot) ? "<p><b>Hot is not a reason to buy.</b> Buying the 20 hottest stocks every month made <b>" + (100 * t.hot).toFixed(1) + "%</b> a year after costs since " + t.from.slice(0, 4) + ", and the S&amp;P 500 <b>" + (100 * t.sp).toFixed(1) + "%</b>. The worst fall was " + Math.abs(100 * t.worst).toFixed(0) + "%, against " + Math.abs(100 * t.worst_sp).toFixed(0) + "%.</p>" : "";
      $("wh-status").textContent = "Closes of " + day(doc.as_of, true) + ". Headlines to " + day(m.to) + ", Reddit to " + day(m.reddit_to) + ". Made new every morning.";
      var c = f.cover, n = m.days.news;
      $("wh-method").innerHTML = "<ul><li><b>Heat</b> is the score of Hottest themes: half momentum (six months), a third money coming into funds, a sixth how much more is traded than usual. Each part is a rank from 0 to 100. The ETFs here are ranked among all " + num(h.of.etfs) + " plain US funds over $250 million, leveraged ones left out.</li>" +
        "<li><b>Money in and out of an ETF</b> is exact: shares created less shares redeemed, times the price. Figures are current for " + num(c.current) + " of " + num(c.of) + " funds, with " + Math.round(c.assets_share) + "% of all the money. Vanguard's funds are among the missing ones" + (c.left_out ? ", and " + c.left_out + " with a one-day jump larger than half the fund are left out" : "") + ".</li>" +
        "<li><b>A stock has no inflow of its own</b>, because every share bought is a share sold. The estimate looks at where in the day's range it closed and how much was traded. The other view is exact: money that came through the ETFs holding it.</li>" +
        "<li><b>Mentions</b> are headlines plus Reddit, over seven days. A headline counts once, however many sites ran it, when it names the company, fund or theme. " + num(m.headlines) + " headlines this week from " + m.sites + " business, market, technology and national news sites; Reddit from its stock forums. Talk on X isn't counted, because X sells that data.</li>" +
        "<li><b>A usual week</b> is the name's share of all talk over the eight weeks before, at this week's amount of talk. So a quiet holiday week doesn't look like a loss of interest. " + (Math.min.apply(null, n) < 6 ? "Some of those weeks miss a day or more." : "") + "</li>" +
        "<li>On Reddit, tickers that are also words (IT, ON, ALL, NOW) are left out, and a theme's Reddit number is the talk about its stocks and funds.</li></ul><p>Sources: " + doc.sources.map(function (s) { return '<a href="' + esc(s.url) + '"' + (/justhodl\.ai/.test(s.url) ? "" : ' target="_blank" rel="noopener noreferrer"') + ">" + esc(s.name) + "</a>"; }).join("; ") + ".</p>";
    }
    d.addEventListener("click", function (e) { if (e.target.closest("a")) return; var g = e.target.closest("[data-go]"), k = e.target.closest("[data-k]"); if (g) win.location.href = g.dataset.go; else if (k && k.closest("#wh-talk")) one(k.dataset.k, true); });
    d.addEventListener("keydown", function (e) { var k = e.key === "Enter" && e.target.closest && e.target.closest("#wh-talk [data-k]"); if (k) one(k.dataset.k, true); });
    return get(win, KEY).then(function (x) {
      doc = x; say(); hot(); flows(); talk(); d.body.dataset.whReady = "1";
      return get(win, HIST).then(function (y) { hist = y; }).catch(function () { hist = null; }).then(function () { var first = doc.mentions.stocks.jump[0] || doc.mentions.stocks.top[0]; if (first) one(first.k); d.body.dataset.whLine = hist ? "1" : "0"; var h = win.location.hash; if (h && d.querySelector(h)) d.querySelector(h).scrollIntoView(); });
    }).catch(function () { $("wh-status").textContent = "The list can’t be read right now. Reload the page in a minute."; d.body.dataset.whReady = "0"; });
  }
  root.JHWhatsHot = { front: front, mountFront: mountFront, page: page, cash: cash, pct: pct, times: times };
  if (typeof module !== "undefined" && module.exports) module.exports = root.JHWhatsHot;
  if (root.document && root.document.getElementById && root.document.getElementById("hd-hot")) mountFront(root);
})(typeof window !== "undefined" ? window : globalThis);
