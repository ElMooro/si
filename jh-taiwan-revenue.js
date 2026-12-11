/* Taiwan monthly sales - taiwan-revenue.html.
   Reads data/taiwan-revenue.json (justhodl-taiwan-revenue): every Taiwan-listed company's monthly revenue as filed, read
   for the whole market, each industry, and the chip and server hardware chain. Revenue is in thousands of New Taiwan
   dollars in the document and shown here in billions. Every function that turns the document into markup is pure, so
   the page's tests run them on a document made by the engine's own code.
   The month-by-month charts are drawn by jh-month-charts.js, the way the world chip sales page draws its own. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"));
  else root.JHTaiwanRevenue = factory(root.JHMonthCharts);
})(typeof self !== "undefined" ? self : this, function (MC) {
  "use strict";
  var KEY = "data/taiwan-revenue.json";
  var UP = "#f0b429", DOWN = "#e07a6a";     // the site's accent for growth, its red for a fall; the figure stands beside every bar
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  // [key, heading, what it is, text column]
  var COMPANY = [
    ["code", "Code", "the exchange's company code", 1], ["name", "Company", "", 1], ["role", "Makes", "", 1], ["month", "Month", "the newest month it has filed", 1],
    ["revenue", "Revenue, NT$ bn", "revenue of that month as filed"], ["yoy", "On the year", "against the same month a year before, the company's own comparison"],
    ["yoy_3m", "Three months", "the last three months against the same three a year before"], ["mom", "On the month", "against the month before"],
    ["quickening", "Quickening", "the three-month change less the same measure three months earlier, in points"], ["record", "Record", "its highest month in the bank's history"]
  ];
  var INDUSTRY = [["industry", "Industry", "", 1], ["companies", "Companies", "that filed both months"], ["revenue", "Revenue, NT$ bn", ""], ["yoy", "On the year", ""], ["yoy_3m", "Three months", ""],
    ["quickening", "Quickening", "points"], ["growing_pct", "Growing", "share of its companies above a year ago"]];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fmtInt(v) { return isNum(v) ? String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ",") : "–"; }
  function bn(v) {                                   // thousands of NT$ -> NT$ billions
    if (!isNum(v)) return "–";
    var b = v / 1e6;
    return b >= 100 ? fmtInt(b) : b >= 10 ? b.toFixed(1) : b.toFixed(2);
  }
  function pct(v) { return !isNum(v) ? "–" : (v > 0 ? "+" : v < 0 ? "−" : "") + (Math.abs(v) >= 1000 ? fmtInt(Math.abs(v)) : Math.abs(v).toFixed(1)) + "%"; }
  function pts(v) { return !isNum(v) ? "–" : (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1); }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1] : "–"; }
  function day(s) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return x ? Number(x[3]) + " " + MONTHS[Number(x[2]) - 1].slice(0, 3) : "–"; }

  function sortRows(rows, col, dir) {
    if (!col) return rows.slice();
    var sign = dir === "asc" ? 1 : -1, at = rows.map(function (r, i) { return [r, i]; });
    at.sort(function (a, b) {
      var x = a[0][col], y = b[0][col], nx = x == null || x === "", ny = y == null || y === "";
      if (nx || ny) return nx && ny ? a[1] - b[1] : nx ? 1 : -1;               // a missing figure sorts last both ways
      if (typeof x === "boolean") { x = x ? 1 : 0; y = y ? 1 : 0; }
      if (typeof x === "string" || typeof y === "string") return sign * String(x).localeCompare(String(y)) || a[1] - b[1];
      return sign * (x - y) || a[1] - b[1];
    });
    return at.map(function (p) { return p[0]; });
  }

  function tiles(doc) {
    var ch = doc.chain || {}, all = ch.all || {}, p = ch.pulse || {}, now = (doc.market || {}).now || {}, ip = doc.in_progress;
    return [
      ["Hardware chain, on the year", pct(all.yoy), "three months " + pct(all.yoy_3m) + ", quickening " + pts(all.quickening) + " points"],
      ["Chain companies growing", fmtInt(p.growing) + " of " + fmtInt(p.companies), fmtInt(p.at_record) + " at their highest month on record"],
      ["Median chain company", pct(p.median_yoy), "three months ago it was " + pct(p.median_yoy_3_months_ago)],
      ["Whole market, on the year", pct(now.yoy), (isNum(now.growing_pct) ? now.growing_pct.toFixed(0) + "% of " : "") + fmtInt(now.companies) + " companies above a year ago"],
      ["Month being filed", ip ? monthShort(ip.month) : "none", ip ? fmtInt(ip.filed) + " of about " + fmtInt(ip.expected) + " filed, " + fmtInt(ip.chain_filed) + " of the chain" : "the last month is whole"],
      ["History held", monthShort(doc.history_from) + " on", fmtInt(doc.companies_held) + " companies"]
    ];
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) { return '<div class="tw-tile"><div class="tw-tl">' + esc(t[0]) + '</div><div class="tw-tv">' + esc(t[1]) + '</div><div class="tw-ts">' + esc(t[2]) + "</div></div>"; }).join("");
  }

  function groupsSvg(groups) {
    groups = (groups || []).filter(function (g) { return isNum(g.yoy); });
    if (!groups.length) return "";
    var hi = 0, lo = 0;
    groups.forEach(function (g) { hi = Math.max(hi, g.yoy); lo = Math.min(lo, g.yoy); });
    var w = 1000, rowH = 30, x0 = 215, span = 470, range = (hi - lo) || 1, zero = x0 + span * (0 - lo) / range;
    var out = ['<svg class="tw-chart" viewBox="0 0 ' + w + " " + (groups.length * rowH + 6) + '" role="img" aria-label="Revenue on the year for each part of the hardware chain">'];
    out.push('<line x1="' + zero.toFixed(1) + '" x2="' + zero.toFixed(1) + '" y1="2" y2="' + (groups.length * rowH + 2) + '" stroke="#3A3628" stroke-width="1"/>');
    groups.forEach(function (g, i) {
      var y = i * rowH + 5, len = Math.max(2, span * Math.abs(g.yoy) / range), x = g.yoy >= 0 ? zero : zero - len;
      var tip = g.role + ": " + pct(g.yoy) + " on the year, three months " + pct(g.yoy_3m) + ", quickening " + pts(g.quickening) + " points; " + g.companies + " companies, NT$" + bn(g.revenue) + "bn";
      out.push('<text class="tw-ax" x="' + (x0 - 12) + '" y="' + (y + 15) + '" text-anchor="end">' + esc(g.role) + "</text>");
      out.push('<rect x="' + x.toFixed(1) + '" y="' + y + '" width="' + len.toFixed(1) + '" height="20" rx="4" fill="' + (g.yoy >= 0 ? UP : DOWN) + '"><title>' + esc(tip) + "</title></rect>");
      out.push('<text class="tw-val" x="' + (Math.max(zero, x + len) + 8).toFixed(1) + '" y="' + (y + 15) + '">' + esc(pct(g.yoy)) + " · " + g.companies + (g.companies === 1 ? " company" : " companies") + " · NT$" + esc(bn(g.revenue)) + "bn</text>");
    });
    return out.join("") + "</svg>";
  }

  function spark(c) {
    var s = (c.series || []).filter(isNum);
    if (s.length < 2) return "";
    var lo = Math.min.apply(null, s), hi = Math.max.apply(null, s), w = 120, h = 26, span = (hi - lo) || 1;
    var pts_ = s.map(function (v, i) { return (2 + (w - 6) * i / (s.length - 1)).toFixed(1) + "," + (3 + (h - 6) * (1 - (v - lo) / span)).toFixed(1); });
    var last = pts_[pts_.length - 1].split(",");
    return '<svg class="tw-spark" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(c.name) + ' monthly revenue"><title>' + esc(s.length + " months from " + monthShort(c.series_from) + ": lowest NT$" + bn(lo) + "bn, highest NT$" + bn(hi) + "bn, newest NT$" + bn(s[s.length - 1]) + "bn") +
      '</title><polyline fill="none" stroke="' + UP + '" stroke-width="2" stroke-linejoin="round" points="' + pts_.join(" ") + '"/><circle cx="' + last[0] + '" cy="' + last[1] + '" r="3" fill="' + UP + '"/></svg>';
  }
  function companyRows(doc, role) {
    return ((doc.chain || {}).companies || []).filter(function (c) { return !role || role === "All" || c.role === role; });
  }
  function companiesHtml(rows, state) {
    state = state || {};
    var head = "<tr>" + COMPANY.map(function (h) {
      var on = state.sort === h[0];
      return "<th" + (h[3] ? ' class="l' + (on ? " on" : "") + '"' : on ? ' class="on"' : "") + ' data-sort="' + h[0] + '" title="' + esc(h[2]) + '">' + esc(h[1]) + (on ? (state.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
    }).join("") + '<th class="l" title="monthly revenue, up to 36 months">36 months</th><th class="l" title="its receipt listed in the United States">US</th></tr>';
    var body = rows.map(function (c) {
      return "<tr><td class=\"l\">" + esc(c.code) + '</td><td class="l"><b>' + esc(c.name) + '</b><span class="tw-zh">' + esc(c.name_zh) + '</span></td><td class="l">' + esc(c.role) + '</td><td class="l">' + esc(monthShort(c.month)) +
        "</td><td>" + bn(c.revenue) + "</td><td>" + pct(c.yoy) + "</td><td>" + pct(c.yoy_3m) + "</td><td>" + pct(c.mom) + "</td><td>" + pts(c.quickening) + "</td><td>" + (c.record ? '<span class="tw-flag">record</span>' : "") +
        '</td><td class="l">' + spark(c) + '</td><td class="l">' + (c.us_listed ? '<a class="tw-link" href="/chart.html?s=' + encodeURIComponent(c.us_listed) + '" data-chart="' + esc(c.us_listed) + '">' + esc(c.us_listed) + "</a>" : "") + "</td></tr>";
    }).join("");
    return '<table class="tw-table"><thead>' + head + "</thead><tbody>" + (body || '<tr><td class="l" colspan="12">No company to show.</td></tr>') + "</tbody></table>";
  }

  function filingHtml(doc) {
    var ip = doc.in_progress;
    if (!ip) return '<p class="tw-note">No month is being filed: ' + esc(monthName(doc.month)) + " is whole. The next month opens on the 1st and fills until the 10th.</p>";
    var share = ip.expected ? Math.min(1, ip.filed / ip.expected) : 0, so = ip.all_filed_so_far || {};
    var bar = '<svg class="tw-progress" viewBox="0 0 1000 14" preserveAspectRatio="none" role="img" aria-label="Share of companies that have filed"><rect x="0" y="0" width="1000" height="14" rx="4" fill="#17150E"/><rect x="0" y="0" width="' +
      Math.max(4, 1000 * share).toFixed(1) + '" height="14" rx="4" fill="' + UP + '"><title>' + esc(fmtInt(ip.filed) + " of about " + fmtInt(ip.expected) + " companies") + "</title></rect></svg>";
    var rows = (ip.chain || []).map(function (c) {
      return '<tr><td class="l">' + esc(c.code) + '</td><td class="l"><b>' + esc(c.name) + '</b></td><td class="l">' + esc(c.role) + "</td><td>" + bn(c.revenue) + "</td><td>" + pct(c.yoy) + '</td><td class="l">' +
        (c.first_seen ? (c.seen_on_or_before ? "on or before " : "") + esc(day(c.first_seen)) : "–") + "</td></tr>";
    }).join("");
    return '<p class="tw-note"><b>' + fmtInt(ip.filed) + "</b> of about " + fmtInt(ip.expected) + " companies have filed <b>" + esc(monthName(ip.month)) + "</b>. Those that have are " + pct(so.yoy) + " on the year together (" +
      fmtInt(so.companies) + " companies; this moves as the large ones file). " + fmtInt(ip.chain_filed) + " of the hardware chain so far:</p>" + bar +
      '<div class="tw-scroll"><table class="tw-table"><thead><tr><th class="l">Code</th><th class="l">Company</th><th class="l">Makes</th><th>Revenue, NT$ bn</th><th>On the year</th><th class="l" title="the day the bank first saw the filing">First seen</th></tr></thead><tbody>' +
      (rows || '<tr><td class="l" colspan="6">None of the chain has filed yet.</td></tr>') + "</tbody></table></div>";
  }

  // ------------------------------------------------------------------------------------------- month by month
  // Every month since the bank can compare with a year before (doc.history, from 2014): the whole market, the
  // semiconductor and computer industries as the exchanges class them, and the hardware chain. Revenue is shown in
  // NT$ billions; the three-month average is of the month's revenue of the companies that filed it and the year before.
  var GROUPS = [["market", "Whole market"], ["semiconductors", "Semiconductors"], ["computers", "Computers and servers"], ["chain", "Hardware chain"]];
  function avg3(list, k) {
    var a = list[k], b = list[k - 1], c = list[k - 2];
    return isNum(a) && isNum(b) && isNum(c) ? (a + b + c) / 3 : null;
  }
  function historyRows(doc) {
    var h = (doc || {}).history, out = [];
    if (h && h.months && h.groups) {
      var bnOf = {};
      GROUPS.forEach(function (g) { bnOf[g[0]] = ((h.groups[g[0]] || {}).revenue || []).map(function (v) { return isNum(v) ? v / 1e6 : null; }); });
      h.months.forEach(function (m, k) {
        var r = { m: m };
        GROUPS.forEach(function (g) {
          var src = h.groups[g[0]] || {};
          r[g[0]] = bnOf[g[0]][k]; r[g[0] + "_3mma"] = avg3(bnOf[g[0]], k);
          r[g[0] + "_yoy"] = isNum((src.yoy || [])[k]) ? src.yoy[k] : null;
          r[g[0] + "_yoy_3m"] = isNum((src.yoy_3m || [])[k]) ? src.yoy_3m[k] : null;
          r[g[0] + "_growing"] = isNum((src.growing_pct || [])[k]) ? src.growing_pct[k] : null;
          r[g[0] + "_companies"] = isNum((src.companies || [])[k]) ? src.companies[k] : null;
        });
        out.push(r);
      });
      return out;
    }
    var mk = (doc || {}).market || {}, rev = (mk.revenue || []).map(function (v) { return isNum(v) ? v / 1e6 : null; });   // an older document: the market alone, five years
    (mk.months || []).forEach(function (m, k) {
      out.push({ m: m, market: rev[k], market_3mma: avg3(rev, k), market_yoy: isNum((mk.yoy || [])[k]) ? mk.yoy[k] : null, market_growing: isNum((mk.growing_pct || [])[k]) ? mk.growing_pct[k] : null,
        market_companies: isNum((mk.companies || [])[k]) ? mk.companies[k] : null });
    });
    return out;
  }
  function nt(v, digits) {
    if (!isNum(v)) return "–";
    var neg = v < 0 ? "−" : "", a = Math.abs(v);
    return a >= 1000 ? neg + "NT$" + (a / 1000).toFixed(digits == null ? 2 : Math.max(2, digits)) + "tn" : neg + "NT$" + fmtInt(a) + "bn";
  }
  function ntAxis(v) { var a = Math.abs(v); return a >= 1000 ? "NT$" + (a / 1000).toFixed(a % 1000 ? 1 : 0) + "tn" : "NT$" + fmtInt(a) + "bn"; }
  var CHARTS = {
    sales: { title: "Taiwan's monthly sales", unit: "nt", value: nt, axis: ntAxis, digits: 2, zero: true, thin: true, series: [["market", "Each month"], ["market_3mma", "Three-month average"]],
      note: "Revenue of every listed and over-the-counter company that filed the month and the same month a year before, in New Taiwan dollars." },
    cycle: { title: "The cycle: growth on the year", unit: "%", digits: 1, zero: true, bands: true,
      series: [["market_yoy_3m", "Whole market"], ["semiconductors_yoy_3m", "Semiconductors"], ["computers_yoy_3m", "Computers and servers"], ["chain_yoy_3m", "Hardware chain"]],
      note: "The last three months on the same three a year before. Shaded stretches are downturns: months when the whole market's three months were below a year before." },
    mix: { title: "Chips, computers and the chain", unit: "nt", value: nt, axis: ntAxis, digits: 2, zero: true,
      series: [["chain_3mma", "Hardware chain"], ["computers_3mma", "Computers and servers"], ["semiconductors_3mma", "Semiconductors"]],
      note: "Three-month averages of monthly revenue. Semiconductors and computers are the exchanges' own industries; the hardware chain is the companies this page follows below, as they are today, carried back. A company can be in the chain and in an industry." },
    breadth: { title: "How many companies are growing", unit: "pc", digits: 1, zero: false, ref: 50, series: [["market_growing", "Every company"], ["chain_growing", "Hardware chain"]],
      note: "Share of companies whose month was above the same month a year before. Above the dotted line, more than half are growing." }
  };
  function downturns(rows) {
    var out = [], run = null;
    rows.forEach(function (r) {
      var down = isNum(r.market_yoy_3m) && r.market_yoy_3m < 0;
      if (down) { if (!run) run = { start: r.m, end: r.m }; else run.end = r.m; }
      else if (run) { out.push(run); run = null; }
    });
    if (run) out.push(run);
    return out;
  }
  function credit(doc) {
    var src = (doc || {}).source || {};
    return '<p class="mc-credit">Source: ' + esc(src.name || "Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System") + (src.licence ? " (" + esc(src.licence) + ")" : "") + "</p>";
  }
  function chartHtml(doc, id, span, width) {
    var rows = historyRows(doc), spec = CHARTS[id];
    var svg = MC ? MC.lineSvg(id, rows, spec, span, width, spec.bands ? downturns(rows) : null) : "";
    return (svg || '<p class="mc-note">Not in this reading.</p>') + '<p class="mc-fine">' + esc(spec.note) + "</p>" + credit(doc);
  }
  function spanList(doc) {
    var rows = historyRows(doc), first = rows.length ? rows[0].m.slice(0, 4) : "";
    return [["5", "5 years"], ["10", "10 years"], ["all", first ? "Since " + first : "All"]];
  }
  function figuresHtml(doc, most) {
    var rows = historyRows(doc).slice().reverse(), shown = rows.slice(0, most || rows.length);
    if (!rows.length) return '<p class="tw-note">No month is in this reading.</p>';
    return '<table class="tw-table"><thead><tr><th class="l">Month</th><th>Whole market</th><th>On the year</th><th>Three months</th><th>Growing</th><th>Semiconductors</th><th>On the year</th>' +
      "<th>Computers and servers</th><th>On the year</th><th>Hardware chain</th><th>On the year</th></tr></thead><tbody>" +
      shown.map(function (r) {
        return '<tr><td class="l">' + esc(monthName(r.m)) + "</td><td>" + esc(nt(r.market)) + "</td><td>" + esc(pct(r.market_yoy)) + "</td><td>" + esc(pct(r.market_yoy_3m)) + "</td><td>" +
          esc(isNum(r.market_growing) ? r.market_growing.toFixed(0) + "%" : "–") + "</td><td>" + esc(nt(r.semiconductors)) + "</td><td>" + esc(pct(r.semiconductors_yoy)) + "</td><td>" +
          esc(nt(r.computers)) + "</td><td>" + esc(pct(r.computers_yoy)) + "</td><td>" + esc(nt(r.chain)) + "</td><td>" + esc(pct(r.chain_yoy)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function industriesHtml(rows, state) {
    state = state || {};
    var head = "<tr>" + INDUSTRY.map(function (h) {
      var on = state.sort === h[0];
      return "<th" + (h[3] ? ' class="l' + (on ? " on" : "") + '"' : on ? ' class="on"' : "") + ' data-isort="' + h[0] + '" title="' + esc(h[2]) + '">' + esc(h[1]) + (on ? (state.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
    }).join("") + "</tr>";
    var body = rows.map(function (g) {
      return '<tr><td class="l"><b title="' + esc(g.industry_zh) + '">' + esc(g.industry) + "</b></td><td>" + fmtInt(g.companies) + "</td><td>" + bn(g.revenue) + "</td><td>" + pct(g.yoy) + "</td><td>" + pct(g.yoy_3m) + "</td><td>" + pts(g.quickening) +
        "</td><td>" + (isNum(g.growing_pct) ? g.growing_pct.toFixed(0) + "%" : "–") + "</td></tr>";
    }).join("");
    return '<table class="tw-table"><thead>' + head + "</thead><tbody>" + body + "</tbody></table>";
  }

  function moversHtml(movers) {
    movers = movers || {};
    function side(title, rows) {
      return '<div><p class="tw-h4">' + esc(title) + '</p><div class="tw-scroll"><table class="tw-table"><thead><tr><th class="l">Code</th><th class="l">Company</th><th class="l">Industry</th><th>Revenue, NT$ bn</th><th>On the year</th></tr></thead><tbody>' +
        (rows || []).map(function (r) { return '<tr><td class="l">' + esc(r.code) + '</td><td class="l">' + esc(r.name_zh) + '</td><td class="l">' + esc(r.industry) + "</td><td>" + bn(r.revenue) + "</td><td>" + pct(r.yoy) + "</td></tr>"; }).join("") +
        "</tbody></table></div></div>";
    }
    return side("Largest rises · " + (movers.up || []).length, movers.up) + side("Largest falls · " + (movers.down || []).length, movers.down);
  }

  function statusHtml(doc) {
    var src = doc.source || {}, differs = ((doc.checks || {}).name_differs || []).length;
    return "<b>" + esc(monthName(doc.month)) + "</b> is the last whole month: <b>" + fmtInt(doc.companies_held) + " companies</b>, history from " + esc(monthName(doc.history_from)) +
      ". Revenue as each company filed it, in New Taiwan dollars. Source: " + esc(src.name || "") + " (" + esc(src.licence || "") + "). Built " + esc(String(doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC." +
      (differs ? " <b>" + differs + " chain code" + (differs === 1 ? " is" : "s are") + " filed under another name and left out.</b>" : "");
  }
  function notesHtml(doc) {
    var n = ((doc.chain || {}).companies || []).length;
    return '<ul class="tw-rules">' + [
      "<b>What it is.</b> Every company listed in Taiwan must file last month's revenue by the 10th. This page reads those filings: the last whole month, and the month still being filed as it fills.",
      "<b>Why it matters.</b> The chips, boards, servers and cooling of the AI build-out are made here. These months arrive weeks before the US companies that buy them report a quarter.",
      "<b>On the year.</b> A month against the same month a year before, for the companies that filed both. A company's own row uses the year-ago figure it filed itself.",
      "<b>Three months and quickening.</b> The last three months against the same three a year before; quickening is that figure less the same measure three months earlier, in points.",
      "<b>The hardware chain.</b> " + fmtInt(n) + " companies chosen by what they make. Each code is checked on every run against the name the exchange files it under; a mismatch is left out and said above.",
      "<b>What it is not.</b> Revenue only - no profit, no orders, no guidance. A month can move on the calendar (the Lunar New Year shifts between January and February) or on one customer. In New Taiwan dollars, so the currency is in it.",
      "<b>First seen.</b> The exchange's file does not say when a company filed. The bank records the day it first saw each one; “on or before” means it was already there when the bank first looked.",
      "No score and no advice: these are readings."
    ].map(function (t) { return "<li>" + t + "</li>"; }).join("") + "</ul>";
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { d: null, role: "All", sort: null, dir: "desc", isort: null, idir: "desc", span: "10", shown: 24 };
    if (MC) {
      MC.style(doc);
      MC.wire(win, function (id) { return S.d ? MC.chartData(historyRows(S.d), CHARTS[id], S.span) : null; }, function (span) { S.span = span; if (S.d) charts(); });
    }
    var again = null;
    win.addEventListener("resize", function () { if (!S.d) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function drawCompanies() {
      var roles = ["All"].concat((S.d.chain || {}).roles || []);
      $("tw-roles").innerHTML = roles.map(function (r) { return '<button type="button" data-role="' + esc(r) + '"' + (S.role === r ? ' class="on"' : "") + ">" + esc(r) + "</button>"; }).join("");
      var rows = sortRows(companyRows(S.d, S.role), S.sort, S.dir);
      $("tw-count").textContent = rows.length + " of " + ((S.d.chain || {}).companies || []).length + " shown";
      $("tw-companies").innerHTML = companiesHtml(rows, S);
    }
    function drawIndustries() { $("tw-industries").innerHTML = industriesHtml(sortRows(S.d.industries || [], S.isort, S.idir), { sort: S.isort, dir: S.idir }); }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function charts() {
      Object.keys(CHARTS).forEach(function (id) { var el = $("tw-" + id); if (el) el.innerHTML = chartHtml(S.d, id, S.span, wide(el)); });
    }
    function figures() {
      var n = historyRows(S.d).length;
      $("tw-figures").innerHTML = figuresHtml(S.d, S.shown) + credit(S.d);
      $("tw-figures-count").textContent = Math.min(S.shown, n) + " of " + n + " months";
      $("tw-figures-open").hidden = S.shown >= n;
    }
    function draw() {
      $("tw-status").innerHTML = statusHtml(S.d);
      $("tw-tiles").innerHTML = tilesHtml(S.d);
      $("tw-groups").innerHTML = groupsSvg((S.d.chain || {}).groups);
      drawCompanies();
      $("tw-filing").innerHTML = filingHtml(S.d);
      charts();
      $("tw-spans").innerHTML = MC ? MC.spansHtml(spanList(S.d), S.span) : "";
      figures();
      drawIndustries();
      $("tw-movers").innerHTML = moversHtml(S.d.movers);
      $("tw-notes").innerHTML = notesHtml(S.d);
    }
    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("[data-role],[data-sort],[data-isort],[data-chart],#tw-figures-open") : null;
      if (!t || !S.d) return;
      if (t.id === "tw-figures-open") { S.shown = 100000; figures(); return; }
      if (t.hasAttribute("data-chart")) {
        try { if (win.top && win.top !== win && typeof win.top.jhOpenSymbol === "function") { ev.preventDefault(); win.top.jhOpenSymbol(t.getAttribute("data-chart")); } } catch (e) {}
        return;
      }
      if (t.hasAttribute("data-role")) { S.role = t.getAttribute("data-role"); drawCompanies(); return; }
      var text = { code: 1, name: 1, role: 1, month: 1, industry: 1 };
      if (t.hasAttribute("data-isort")) {
        var ic = t.getAttribute("data-isort");
        if (S.isort === ic) S.idir = S.idir === "desc" ? "asc" : "desc"; else { S.isort = ic; S.idir = text[ic] ? "asc" : "desc"; }
        drawIndustries(); return;
      }
      var col = t.getAttribute("data-sort");
      if (S.sort === col) S.dir = S.dir === "desc" ? "asc" : "desc"; else { S.sort = col; S.dir = text[col] ? "asc" : "desc"; }
      drawCompanies();
    });
    return get(KEY).then(function (d) {
      if (!d || d.ok !== true) throw new Error(d && d.why ? d.why : "the document is not whole");
      S.d = d; win.jhTaiwanRevenue = d; draw(); return d;
    }).catch(function (e) { $("tw-status").innerHTML = "The bank's document could not be read (" + esc(e && e.message) + "). It is written daily at 10:30 UTC."; });
  }

  return { KEY: KEY, COMPANY: COMPANY, INDUSTRY: INDUSTRY, esc: esc, fmtInt: fmtInt, bn: bn, pct: pct, pts: pts, monthName: monthName, monthShort: monthShort, day: day, sortRows: sortRows, tiles: tiles,
    tilesHtml: tilesHtml, groupsSvg: groupsSvg, spark: spark, companyRows: companyRows, companiesHtml: companiesHtml, filingHtml: filingHtml, industriesHtml: industriesHtml,
    CHARTS: CHARTS, GROUPS: GROUPS, historyRows: historyRows, downturns: downturns, chartHtml: chartHtml, spanList: spanList, figuresHtml: figuresHtml, credit: credit, nt: nt,
    moversHtml: moversHtml, statusHtml: statusHtml, notesHtml: notesHtml, mount: mount };
});
