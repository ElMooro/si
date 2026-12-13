/* jh-movers.js 1.0.1 - Market movers page (Bloomberg MOST): most active, gainers, losers, unusual volume, gaps,
 * new highs and lows, with a bar chart for each list, breadth today and since July, and breadth by sector.
 * Reads data/finviz-signals.json (justhodl-finviz-signals, refreshed every trading day).
 * Large companies only (worth $2 billion or more) by default, because the raw lists are full of penny stocks. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHMovers = factory();
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOC = "data/finviz-signals.json";
  var BIG = 2000; // market value in $ millions
  var LISTS = [
    ["most_active", "Most active", "the most shares traded today"],
    ["top_gainers", "Biggest gainers", "the largest rises today"],
    ["top_losers", "Biggest losers", "the largest falls today"],
    ["unusual_volume", "Unusual volume", "trading far more shares than usual"],
    ["gap_up_vol", "Gapped up", "opened well above yesterday's close, on heavy trading"],
    ["gap_down_vol", "Gapped down", "opened well below yesterday's close, on heavy trading"],
    ["new_high_52w", "New 52-week highs", "the highest price in a year"],
    ["new_low_52w", "New 52-week lows", "the lowest price in a year"]
  ];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pct(x, d) { return num(x) ? (x > 0 ? "+" : "") + x.toFixed(d == null ? 1 : d) + "%" : "–"; }
  function tone(x) { return !num(x) ? "mv-dim" : x > 0 ? "mv-good" : x < 0 ? "mv-bad" : "mv-dim"; }
  function cap(m) {
    if (!num(m)) return "–";
    if (m >= 1e6) return "$" + (m / 1e6).toFixed(2) + "T";
    if (m >= 1e3) return "$" + (m / 1e3).toFixed(1) + "B";
    return "$" + Math.round(m) + "M";
  }
  function vol(v) {
    if (!num(v)) return "–";
    if (v >= 1e9) return (v / 1e9).toFixed(2) + "B";
    if (v >= 1e6) return (v / 1e6).toFixed(1) + "M";
    if (v >= 1e3) return (v / 1e3).toFixed(0) + "K";
    return String(Math.round(v));
  }
  /* avg_volume in the source is in thousands of shares */
  function relVol(r) { return num(r.volume) && num(r.avg_volume) && r.avg_volume > 0 ? r.volume / (r.avg_volume * 1000) : null; }

  function pick(doc, key, big) {
    var rows = ((doc && doc.signals && doc.signals[key]) || []).filter(function (r) { return r && r.ticker; });
    if (big) rows = rows.filter(function (r) { return num(r.market_cap) && r.market_cap >= BIG; });
    var by = key === "most_active" ? "volume" : key === "unusual_volume" ? "rv" : key === "top_losers" || key === "gap_down_vol" || key === "new_low_52w" ? "down" : "up";
    rows = rows.map(function (r) { var o = {}; for (var k in r) o[k] = r[k]; o.rv = relVol(r); return o; });
    rows.sort(function (a, b) {
      if (by === "volume") return (b.volume || 0) - (a.volume || 0);
      if (by === "rv") return (b.rv || 0) - (a.rv || 0);
      if (by === "down") return (a.change_pct || 0) - (b.change_pct || 0);
      return (b.change_pct || 0) - (a.change_pct || 0);
    });
    return rows;
  }

  function barsSvg(rows, n) {
    rows = rows.slice(0, n || 15);
    if (!rows.length) return '<p class="ws-note">None of today\'s list are worth $2 billion or more. Switch to all companies to see them.</p>';
    var W = 560, rowH = 20, top = 6, H = top + rows.length * rowH + 6, left = 70, right = 70;
    var m = 0;
    rows.forEach(function (r) { if (num(r.change_pct)) m = Math.max(m, Math.abs(r.change_pct)); });
    m = m || 1;
    var zero = rows.some(function (r) { return r.change_pct < 0; }) && rows.some(function (r) { return r.change_pct > 0; }) ? left + (W - left - right) / 2 : rows.every(function (r) { return !(r.change_pct > 0); }) ? W - right : left;
    var span = zero === left || zero === W - right ? W - left - right : (W - left - right) / 2;
    var out = ['<svg class="mv-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Change today">'];
    out.push('<line x1="' + zero + '" x2="' + zero + '" y1="2" y2="' + (H - 2) + '" stroke="#6a6455"/>');
    rows.forEach(function (r, i) {
      var y = top + i * rowH, v = num(r.change_pct) ? r.change_pct : 0, w = Math.abs(v) / m * span;
      var x = v >= 0 ? zero : zero - w;
      out.push('<text class="mv-ax" x="4" y="' + (y + 14) + '">' + esc(r.ticker) + "</text>");
      out.push('<rect x="' + x.toFixed(1) + '" y="' + (y + 4) + '" width="' + Math.max(1, w).toFixed(1) + '" height="12" rx="2" fill="' + (v >= 0 ? "#5cc8a8" : "#e07a6a") + '"><title>' + esc(r.ticker + " " + (r.company || "") + " " + pct(v)) + "</title></rect>");
      out.push('<text class="mv-ax" x="' + (v >= 0 ? Math.min(W - 4, x + w + 4) : Math.max(4, x - 4)) + '" y="' + (y + 14) + '" text-anchor="' + (v >= 0 ? "start" : "end") + '">' + pct(v) + "</text>");
    });
    out.push("</svg>");
    return out.join("");
  }

  function tableHtml(rows, key) {
    if (!rows.length) return "";
    var h = '<div class="mv-tw"><table class="ws-table mv-table"><thead><tr><th>Stock</th><th>Change today</th><th>Price</th><th>Shares traded</th><th>Vs usual</th><th>Worth</th><th>Past month</th><th>Past year</th><th>Sector</th></tr></thead><tbody>';
    rows.slice(0, 40).forEach(function (r) {
      h += '<tr data-mv-t="' + esc(r.ticker) + '"><td><a href="/chart.html?s=' + encodeURIComponent(r.ticker) + '"><b>' + esc(r.ticker) + '</b></a> <span class="mv-co">' + esc(r.company || "") + "</span></td>" +
        '<td class="' + tone(r.change_pct) + '">' + pct(r.change_pct) + "</td><td>" + (num(r.price) ? "$" + r.price.toFixed(2) : "–") + "</td><td>" + vol(r.volume) + "</td><td>" + (num(r.rv) ? r.rv.toFixed(1) + "x" : "–") + "</td><td>" + cap(r.market_cap) + '</td><td class="' + tone(r.perf_m) + '">' + pct(r.perf_m) + '</td><td class="' + tone(r.perf_y) + '">' + pct(r.perf_y) + "</td><td>" + esc(r.sector || "") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }

  function tilesHtml(doc) {
    var b = (doc && doc.breadth) || {}, c = b.counts || {};
    var sp = num(b.sp500_pct_above_sma200) ? b.sp500_pct_above_sma200 : b.sp500_pa200;
    var t = [
      ["S&P 500 above its 200-day average", pct(sp, 1).replace("+", ""), "of S&P 500 members; under 50% means most of the index is in a downtrend", sp >= 50 ? "mv-good" : "mv-bad"],
      ["Stocks rising today", pct(b.advancers_pct, 1).replace("+", ""), "of " + (b.universe_n || "–") + " US stocks", b.advancers_pct >= 50 ? "mv-good" : "mv-bad"],
      ["All stocks above their 200-day average", pct(b.pct_above_sma200, 1).replace("+", ""), "50-day " + pct(b.pct_above_sma50, 1).replace("+", "") + " · 20-day " + pct(b.pct_above_sma20, 1).replace("+", ""), b.pct_above_sma200 >= 50 ? "mv-good" : "mv-bad"],
      ["New 52-week highs vs lows", (c.nh52 == null ? "–" : c.nh52) + " vs " + (c.nl52 == null ? "–" : c.nl52), "net " + (num(c.net_hl_52w) ? (c.net_hl_52w > 0 ? "+" : "") + c.net_hl_52w : "–") + " · record highs " + (c.nh_ath == null ? "–" : c.nh_ath) + ", record lows " + (c.nl_atl == null ? "–" : c.nl_atl), c.net_hl_52w >= 0 ? "mv-good" : "mv-bad"]
    ];
    return t.map(function (x) { return '<div class="ws-tile"><div class="ws-tl">' + esc(x[0]) + '</div><div class="ws-tv ' + x[3] + '">' + esc(x[1]) + '</div><div class="ws-ts">' + esc(x[2]) + "</div></div>"; }).join("") +
      (b.regime ? '<div class="ws-tile"><div class="ws-tl">Breadth reading</div><div class="ws-tv ' + (b.regime === "BULL" ? "mv-good" : b.regime === "BEAR" ? "mv-bad" : "mv-dim") + '">' + esc(b.regime === "BULL" ? "Broad strength" : b.regime === "BEAR" ? "Broad weakness" : b.regime) + '</div><div class="ws-ts">from the share of stocks in uptrends</div></div>' : "");
  }

  function historySvg(hist) {
    hist = (hist || []).filter(function (h) { return h && h.date; });
    if (hist.length < 2) return '<p class="ws-note">Breadth history starts when enough days are stored.</p>';
    var W = 900, H = 260, L = 44, R = 12, T = 12, B = 30, n = hist.length;
    var x = function (i) { return L + i / (n - 1) * (W - L - R); }, y = function (v) { return T + (100 - v) / 100 * (H - T - B); };
    var lines = [["sp500_pa200", "#F0B429", "S&P 500 above 200-day"], ["pa200", "#7aa6e0", "all stocks above 200-day"], ["pa50", "#5cc8a8", "above 50-day"], ["adv_pct", "#b5ad99", "rising that day"]];
    var out = ['<svg class="mv-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Breadth since ' + esc(hist[0].date) + '">'];
    [0, 25, 50, 75, 100].forEach(function (v) {
      out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(v) + '" y2="' + y(v) + '" stroke="' + (v === 50 ? "#6a6455" : "#2B2820") + '"' + (v === 50 ? ' stroke-dasharray="4 3"' : "") + "/>");
      out.push('<text class="mv-ax" x="' + (L - 6) + '" y="' + (y(v) + 4) + '" text-anchor="end">' + v + "%</text>");
    });
    var lastM = "";
    hist.forEach(function (h, i) {
      var m = h.date.slice(0, 7);
      if (m !== lastM) { lastM = m; out.push('<text class="mv-ax" x="' + x(i) + '" y="' + (H - 10) + '" text-anchor="middle">' + ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][+m.slice(5) - 1] + "</text>"); }
    });
    lines.forEach(function (l) {
      var d = "", pen = false;
      hist.forEach(function (h, i) { var v = h[l[0]]; if (num(v)) { d += (pen ? "L" : "M") + x(i).toFixed(1) + " " + y(v).toFixed(1); pen = true; } else pen = false; });
      out.push('<path d="' + d + '" fill="none" stroke="' + l[1] + '" stroke-width="' + (l[0] === "sp500_pa200" ? 2.2 : 1.4) + '"/>');
    });
    out.push("</svg>");
    var key = '<div class="mv-key">' + lines.map(function (l) { return '<span><i style="background:' + l[1] + '"></i>' + esc(l[2]) + "</span>"; }).join("") + "</div>";
    var hl = hist.map(function (h) { return h.net_hl_52w; });
    var mm = Math.max.apply(null, hl.filter(num).map(Math.abs).concat([1]));
    var H2 = 110, mid = 55, bw = (W - L - R) / n;
    var o2 = ['<svg class="mv-chart" viewBox="0 0 ' + W + " " + H2 + '" role="img" aria-label="New highs minus new lows">', '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + mid + '" y2="' + mid + '" stroke="#6a6455"/>',
      '<text class="mv-ax" x="' + (L - 6) + '" y="14" text-anchor="end">+' + mm + '</text><text class="mv-ax" x="' + (L - 6) + '" y="' + (H2 - 6) + '" text-anchor="end">-' + mm + "</text>"];
    hist.forEach(function (h, i) {
      var v = h.net_hl_52w; if (!num(v)) return;
      var hh = Math.abs(v) / mm * (mid - 8);
      o2.push('<rect x="' + (L + i * bw).toFixed(1) + '" y="' + (v >= 0 ? mid - hh : mid).toFixed(1) + '" width="' + Math.max(1, bw - 0.6).toFixed(1) + '" height="' + Math.max(0.5, hh).toFixed(1) + '" fill="' + (v >= 0 ? "#5cc8a8" : "#e07a6a") + '"><title>' + esc(h.date + ": " + (h.nh52 || 0) + " new highs, " + (h.nl52 || 0) + " new lows") + "</title></rect>");
    });
    o2.push("</svg>");
    return out.join("") + key + '<div class="ws-h4">New 52-week highs minus new lows, each day</div>' + o2.join("");
  }

  function sectorsSvg(sec) {
    var rows = Object.keys(sec || {}).map(function (k) { return [k, sec[k]]; }).filter(function (r) { return num(r[1]); });
    rows.sort(function (a, b) { return b[1] - a[1]; });
    if (!rows.length) return "";
    var W = 560, rowH = 22, L = 170, H = rows.length * rowH + 8;
    var out = ['<svg class="mv-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Share of each sector above its 200-day average">'];
    var x50 = L + 0.5 * (W - L - 50);
    rows.forEach(function (r, i) {
      var y = 4 + i * rowH, w = r[1] / 100 * (W - L - 50);
      out.push('<text class="mv-ax" x="4" y="' + (y + 15) + '">' + esc(r[0]) + "</text>");
      out.push('<rect x="' + L + '" y="' + (y + 4) + '" width="' + Math.max(1, w).toFixed(1) + '" height="13" rx="2" fill="' + (r[1] >= 50 ? "#5cc8a8" : "#e07a6a") + '"/>');
      out.push('<text class="mv-ax" x="' + (L + w + 5).toFixed(1) + '" y="' + (y + 15) + '">' + r[1].toFixed(0) + "%</text>");
    });
    out.push('<line x1="' + x50 + '" x2="' + x50 + '" y1="0" y2="' + H + '" stroke="#6a6455" stroke-dasharray="4 3"/></svg>');
    return out.join("");
  }

  function listHtml(doc, key, big) {
    var meta = LISTS.filter(function (l) { return l[0] === key; })[0] || LISTS[0];
    var rows = pick(doc, key, big);
    var all = ((doc && doc.signals && doc.signals[key]) || []).length;
    return '<div class="ws-h4">' + esc(meta[1]) + ' <span class="mv-dim">· ' + esc(meta[2]) + " · " + rows.length + (big ? " of " + all + " worth $2 billion or more" : " stocks") + "</span></div>" +
      '<div class="ws-chartwrap">' + barsSvg(rows, 15) + "</div>" + tableHtml(rows, key);
  }

  function statusHtml(doc) {
    if (!doc) return '<span class="ws-warn">The movers document could not be read just now.</span>';
    var g = doc.generated_at ? new Date(doc.generated_at) : null;
    var age = g ? (Date.now() - g.getTime()) / 36e5 : null;
    return "<b>Last refreshed</b> " + (g ? esc(g.toISOString().slice(0, 16).replace("T", " ")) + " UTC" : "–") + (age != null && age > 80 ? ' <span class="ws-warn">(older than three days)</span>' : "") +
      " · lists come from Finviz screens of every US-listed stock after the close, breadth from the share of stocks above their moving averages.";
  }

  function mount(el, opts) {
    if (!el) return;
    opts = opts || {};
    var st = { key: "most_active", big: true, doc: null };
    var q = function (s) { return el.querySelector(s); };
    function paint() {
      var d = st.doc;
      if (q("#mv-status")) q("#mv-status").innerHTML = statusHtml(d);
      if (!d) return;
      q("#mv-tiles").innerHTML = tilesHtml(d);
      q("#mv-list").innerHTML = listHtml(d, st.key, st.big);
      q("#mv-hist").innerHTML = historySvg(d.breadth && d.breadth.history);
      q("#mv-sectors").innerHTML = sectorsSvg(d.breadth && d.breadth.sectors);
      [].forEach.call(el.querySelectorAll("[data-mv-key]"), function (b) { b.setAttribute("aria-pressed", String(b.getAttribute("data-mv-key") === st.key)); });
      [].forEach.call(el.querySelectorAll("[data-mv-big]"), function (b) { b.setAttribute("aria-pressed", String((b.getAttribute("data-mv-big") === "1") === st.big)); });
    }
    el.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("[data-mv-key],[data-mv-big]");
      if (!b) return;
      if (b.hasAttribute("data-mv-key")) st.key = b.getAttribute("data-mv-key");
      else st.big = b.getAttribute("data-mv-big") === "1";
      paint();
    });
    var get = opts.fetch || function (p) { return fetch("/" + p + "?t=" + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); };
    return get(DOC).then(function (d) { st.doc = d; paint(); return d; }, function () { st.doc = null; paint(); });
  }

  return { LISTS: LISTS, BIG: BIG, pick: pick, relVol: relVol, barsSvg: barsSvg, tableHtml: tableHtml, tilesHtml: tilesHtml, historySvg: historySvg, sectorsSvg: sectorsSvg, listHtml: listHtml, statusHtml: statusHtml, mount: mount };
}));
