/* jh-rents-housing.js - Rents and housing (rents-housing.html).   jh-reskin-skip
 *
 * The figures are data/rents-housing.json, written once a day by justhodl-rents-housing: rent in the price index
 * (Bureau of Labor Statistics), the bureau's research rent indexes, rental vacancy (Census Bureau), the for-sale
 * market (Realtor.com Economic Research), home values (Zillow, the Federal Housing Finance Agency, S&P Cotality
 * Case-Shiller) and the mortgage rate (Freddie Mac). Growth is percent on the year; a pace is three months at an
 * annual rate. Each publisher is named under the figures, Realtor.com with a link to its data library.
 * jh-reskin-skip: on this page a colour is a series - within a chart the first is always the amber, the second the
 * blue, the third the orange; rent is the amber wherever it is drawn. The three were checked together on this page's
 * surface for colour-blind separation and contrast. The site's build recolours every other file; they live here.
 * Every function that turns the document into markup is pure, so tests read the same markup the page shows.
 * Khalid 2026-12-06: "Continue with these: What I'd add, in order" - 4. rents and housing.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHRentsHousing = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEY = "data/rents-housing.json";
  var INK = ["#c98500", "#3987e5", "#d95926"], GRID = "#2B2820", ZERO = "#4a463a", SURFACE = "#12110C";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  // id: where its rows are (months or quarters), its series as [field, name], its unit
  var CHARTS = {
    rent: { title: "On the year", rows: "history", unit: "%", digits: 2, zero: true, series: [["rent", "Rent of primary residence"], ["oer", "Owners' equivalent rent"]],
      note: "Percent on the year, seasonally adjusted, from the price index. Owners' equivalent rent is what owners would pay to rent their own homes: with rent it is about a third of the whole index." },
    pace: { title: "Three-month pace", rows: "history", unit: "%", digits: 2, zero: true, series: [["rent3", "Rent, three months at an annual rate"], ["oer3", "Owners' equivalent rent, the same"]],
      note: "The change over three months at an annual rate. It turns before the twelve-month figure does: above it, rent growth is picking up; below it, cooling." },
    leases: { title: "New leases against all leases", rows: "quarters", unit: "%", digits: 2, zero: true, series: [["rent", "Rent in the price index"], ["ntr", "New-tenant rent (research index)"], ["atr", "All-tenant rent (research index)"]],
      note: "Quarterly, percent on the year. New-tenant rent is what a renter signing a lease today pays; it has led the price index's rent by about a year. The bureau paused these research indexes in April 2026: the lines end where it stopped." },
    vacancy: { title: "Rental vacancy rate", rows: "quarters", unit: "pc", digits: 1, zero: false, series: [["vac", "Rental homes standing vacant"]],
      note: "Percent of rental homes vacant and for rent, quarterly, Census Bureau. More vacant homes come before softer rents." },
    listings: { title: "Homes for sale, on the year", rows: "history", unit: "%", digits: 1, zero: true, series: [["active", "Homes for sale"], ["new", "New listings"], ["pending", "Pending sales"]],
      note: "Realtor.com's counts, percent on the year (they are not seasonally adjusted, so the year is the honest comparison). Homes for sale rising while pending sales fall is supply building against weak demand." },
    cuts: { title: "Listings with a price cut", rows: "history", unit: "pc", digits: 1, zero: false, series: [["cuts", "Share of homes for sale whose price was cut in the month"]],
      note: "Realtor.com's price-reduced count as a share of homes for sale. It has a season - highest in autumn - so compare a month with the same month of other years." },
    values: { title: "Home values, on the year", rows: "history", unit: "%", digits: 2, zero: true, series: [["zillow", "Zillow Home Value Index"], ["fhfa", "Housing agency index (purchase only)"], ["cs", "Case-Shiller national"]],
      note: "Three measures of the same thing, percent on the year. Zillow's is the timeliest; Case-Shiller is a three-month average and arrives about two months later." },
    mortgage: { title: "30-year mortgage rate", rows: "history", unit: "pc", digits: 2, zero: false, series: [["mort", "30-year fixed rate, monthly average"]],
      note: "Freddie Mac's weekly survey, averaged by month, percent. The last point is the current month's weeks so far." }
  };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sign(v) { return !isNum(v) ? "" : v > 0 ? "+" : v < 0 ? "−" : ""; }
  function pct(v, n) { return isNum(v) ? sign(v) + fix(v, n) + "%" : "–"; }
  function share(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) + "%" : "–"; }
  function pts(v, n) { return isNum(v) ? sign(v) + fix(v, n == null ? 2 : n) : "–"; }
  function count(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }
  function monthShort(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1] : "–"; }
  function quarterName(q) { var x = /^(\d{4})Q([1-4])$/.exec(String(q || "")); return x ? x[1] + " Q" + x[2] : "–"; }
  function label(key) { return /^\d{4}Q[1-4]$/.test(String(key)) ? quarterName(key) : monthName(key); }
  function labelEnd(key) { var x = /^(\d{4})-(\d{2})/.exec(String(key || "")); return x ? MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1].slice(2) : /^\d{4}Q[1-4]$/.test(String(key)) ? "Q" + String(key).slice(5) + " " + String(key).slice(2, 4) : ""; }
  function day(s) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return x ? Number(x[3]) + " " + MONTHS[Number(x[2]) - 1] + " " + x[1] : null; }
  function trendWord(t) { return t === "quickening" || t === "slowing" || t === "steady" ? t : null; }
  function ordinal(n) { var s = ["th", "st", "nd", "rd"], v = n % 100; return n + (s[(v - 20) % 10] || s[v] || s[0]); }
  function join(parts) { return parts.filter(function (p) { return p; }).join(" · "); }
  function rank(b, monthKey) {
    if (!b || !isNum(b.rank_among_same_months) || !isNum(b.same_months)) return null;
    var name = MONTHS[Number(String(monthKey || "").slice(5, 7)) - 1];
    return (b.rank_among_same_months === 1 ? "highest" : ordinal(b.rank_among_same_months) + " highest") + " " + (name || "same month") + " of " + b.same_months;
  }

  // [label, figure, line under it, where it stands 0-100 or null, what the standing is measured in]
  function tiles(doc) {
    var r = (doc.rents || {}).price_index || {}, rent = r.rent || {}, oer = r.oer || {}, shelter = r.shelter || {}, all = r.all_items || {};
    var vac = (doc.rents || {}).vacancy || {}, h = doc.housing || {}, l = h.listings || {}, v = h.values || {}, m = h.mortgage_rate || {};
    var active = l.active || {}, cuts = l.price_cuts || {}, z = v.zillow || {}, f = v.fhfa || {}, cs = v.case_shiller || {};
    function since(b, unit) { return isNum(b.standing_pct) && b.standing_since ? [b.standing_pct, "higher than " + Math.round(b.standing_pct) + "% of " + unit + " since " + String(b.standing_since).slice(0, 4)] : [null, null]; }
    var sr = since(rent, "months"), so = since(oer, "months"), sv = since(vac, "quarters"), sm = since(m, "weeks");
    return [
      ["Rent, on the year", pct(rent.yoy_pct, 1), join(["three-month pace " + pct(rent.pace_3m_pct, 1), "a year ago " + pct(rent.yoy_pct_12m_ago, 1), trendWord(rent.trend)]), sr[0], sr[1]],
      ["Owners' equivalent rent", pct(oer.yoy_pct, 1), join(["three-month pace " + pct(oer.pace_3m_pct, 1), "a year ago " + pct(oer.yoy_pct_12m_ago, 1), trendWord(oer.trend)]), so[0], so[1]],
      ["Shelter less all prices", isNum((doc.rents || {}).shelter_less_all_items_pp) ? pts(doc.rents.shelter_less_all_items_pp) + " pts" : "–", "shelter " + pct(shelter.yoy_pct, 1) + " against all items " + pct(all.yoy_pct, 1), null, null],
      ["Rental vacancy", isNum(vac.rental_pct) ? fix(vac.rental_pct, 1) + "%" : "–", join([quarterName(vac.quarter), isNum(vac.rental_pct_year_ago) ? "a year before " + fix(vac.rental_pct_year_ago, 1) + "%" : null]), sv[0], sv[1]],
      ["Homes for sale, on the year", pct(active.yoy_pct, 1), join([count(active.count) + " listed", "new listings " + pct((l.new || {}).yoy_pct, 1), "pending " + pct((l.pending || {}).yoy_pct, 1)]), null, null],
      ["Listings with a price cut", share(cuts.share_pct, 1), join([isNum(cuts.share_pct_year_ago) ? "a year ago " + share(cuts.share_pct_year_ago, 1) : null, rank(cuts, cuts.month)]), null, null],
      ["Home values, on the year", pct(z.yoy_pct, 1), join(["Zillow's index", isNum(f.yoy_pct) ? "housing agency " + pct(f.yoy_pct, 1) : null, isNum(cs.yoy_pct) ? "Case-Shiller " + pct(cs.yoy_pct, 1) : null]), null, null],
      ["30-year mortgage rate", isNum(m.pct) ? fix(m.pct, 2) + "%" : "–", join([isNum(m.pct_52w_ago) ? "a year ago " + fix(m.pct_52w_ago, 2) + "%" : null, m.week ? "week of " + day(m.week) : null]), sm[0], sm[1]]
    ];
  }
  function meterHtml(at, text) {
    if (!isNum(at)) return "";
    var x = Math.max(0, Math.min(100, at));
    return '<div class="rh-meter" role="img" aria-label="' + esc(text) + '"><i style="left:' + x.toFixed(1) + '%"></i></div><div class="rh-ml">' + esc(text) + "</div>";
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) {
      return '<div class="rh-tile"><div class="rh-tl">' + esc(t[0]) + '</div><div class="rh-tv">' + esc(t[1]) + '</div><div class="rh-ts">' + esc(t[2]) + "</div>" + meterHtml(t[3], t[4]) + "</div>";
    }).join("");
  }

  function statusHtml(doc) {
    if (!doc || !doc.ok) return "<b>No reading yet.</b> " + esc((doc && doc.why) || "The engine has not written its first document.");
    var rent = ((doc.rents || {}).price_index || {}).rent || {}, out = "<b>" + esc(monthName(doc.month)) + "</b> is the newest month of the price index. " +
      esc(String(doc.headline || "").replace(/^US rents, \d{4}-\d{2}: /, "").replace(/^[a-z]/, function (c) { return c.toUpperCase(); }));
    if (rent.bridged) out += " The bureau published no index for " + esc((rent.bridged_months || []).map(monthName).join(", ")) + ", so the twelve-month figures stand on a bridged base.";
    if (doc.stale) out += ' <b class="rh-warn">Stale: the newest month is ' + esc(doc.months_behind) + " months old.</b>";
    if ((doc.problems || []).length) out += ' <span class="rh-warn">At the last run: ' + esc(doc.problems[0]) + "</span>";
    return out;
  }

  // ---- charts: one axis, thin lines, a legend when there is more than one series, the last figure at the line's end
  function scale(values, zero) {
    var lo = Infinity, hi = -Infinity;
    values.forEach(function (v) { if (isNum(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
    if (lo === Infinity) return null;
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    var pad = ((hi - lo) || 1) * 0.08;
    return [lo - pad, hi + pad];
  }
  function ticks(lo, hi) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log(span / 4) / Math.LN10)), out = [];
    [5, 2, 1].forEach(function (k) { if (span / (step * k) >= 3 && !out.length) step = step * k; });
    for (var v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(Math.round(v / step) * step);
    return out;
  }
  // what a chart draws: its keys (months or quarters) from the first one any of its series has, and each series' figures
  function chartData(doc, id) {
    var spec = CHARTS[id], rows = spec ? (doc || {})[spec.rows] || [] : [];
    if (!spec || rows.length < 2) return null;
    var keyOf = spec.rows === "quarters" ? "q" : "m", first = rows.length, last = -1;
    rows.forEach(function (row, i) { spec.series.forEach(function (s) { if (isNum(row[s[0]])) { if (i < first) first = i; if (i > last) last = i; } }); });
    if (last - first < 1) return null;
    var cut = rows.slice(first, last + 1);
    return { id: id, keys: cut.map(function (row) { return row[keyOf]; }), unit: spec.unit, digits: spec.digits, quarterly: spec.rows === "quarters",
      series: spec.series.map(function (s, k) { return { field: s[0], name: s[1], ink: INK[k], values: cut.map(function (row) { return isNum(row[s[0]]) ? row[s[0]] : null; }) }; }) };
  }
  function value(v, unit, digits) { return !isNum(v) ? "not published" : unit === "%" ? pct(v, digits) : share(v, digits); }
  // the drawing is as wide, in its own units, as the box it sits in on the screen: a figure is the same size on a desk and on a phone
  function lineSvg(doc, id, width) {
    var spec = CHARTS[id], cd = chartData(doc, id);
    if (!cd) return "";
    var all = [].concat.apply([], cd.series.map(function (s) { return s.values; })), sc = scale(all, spec.zero);
    if (!sc) return "";
    var w = Math.max(300, Math.min(1000, Math.round(width || 640))), narrow = w < 480, h = narrow ? 230 : 250, l = 46, r = 116, t = 14, b = 28, n = cd.keys.length, lo = sc[0], hi = sc[1];   // r: room for "−10.7% Oct 26" and a dot
    function X(i) { return l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    var perYear = (w - l - r) * (cd.quarterly ? 4 : 12) / Math.max(1, n - 1), every = perYear >= 36 ? 1 : perYear >= 18 ? 2 : perYear >= 9 ? 5 : 10;
    var out = ['<svg class="rh-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(spec.title + (cd.quarterly ? ", quarter by quarter" : ", month by month")) + '" data-rh-chart="' + esc(id) +
      '" data-w="' + w + '" data-l="' + l + '" data-r="' + r + '" data-n="' + n + '">'];
    ticks(lo, hi).forEach(function (v) {
      out.push('<line x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (v === 0 ? ZERO : GRID) + '" stroke-width="1"/>');
      out.push('<text class="rh-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(spec.unit === "%" ? pct(v, 0) : fix(v, 0) + "%") + "</text>");
    });
    cd.keys.forEach(function (k, i) { if ((/-01$/.test(k) || /Q1$/.test(k)) && Number(k.slice(0, 4)) % every === 0) out.push('<text class="rh-ax" x="' + X(i).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle">' + k.slice(0, 4) + "</text>"); });
    var ends = [];
    cd.series.forEach(function (s, k) {
      var runs = [], run = [];
      s.values.forEach(function (v, i) { if (isNum(v)) run.push(X(i).toFixed(1) + "," + Y(v).toFixed(1)); else if (run.length) { runs.push(run); run = []; } });
      if (run.length) runs.push(run);
      runs.forEach(function (p) { out.push('<polyline fill="none" stroke="' + s.ink + '" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" points="' + p.join(" ") + '"/>'); });
      for (var i = s.values.length - 1; i >= 0; i--) if (isNum(s.values[i])) { ends.push([k, i, s.values[i]]); break; }
    });
    ends.sort(function (a, b2) { return Y(a[2]) - Y(b2[2]); });
    var lastY = -99;
    // every end figure is written in the right-hand margin, one under another; with several series each carries its
    // series' dot, so a line that stops early (a paused index) still reads against the others
    ends.forEach(function (e) {
      var y = Math.max(Y(e[2]) + 4, lastY + 14), dot = cd.series.length > 1; lastY = y;
      out.push('<circle cx="' + X(e[1]).toFixed(1) + '" cy="' + Y(e[2]).toFixed(1) + '" r="4" fill="' + cd.series[e[0]].ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
      if (dot) out.push('<circle class="rh-key" cx="' + (w - r + 12) + '" cy="' + (y - 4).toFixed(1) + '" r="3" fill="' + cd.series[e[0]].ink + '"/>');
      out.push('<text class="rh-val" x="' + (w - r + (dot ? 20 : 9)) + '" y="' + y.toFixed(1) + '">' + esc((spec.unit === "%" ? pct(e[2], 1) : share(e[2], spec.digits > 1 ? 2 : 1)) + " " + labelEnd(cd.keys[e[1]])) + "</text>");
    });
    out.push('<line class="rh-cross" x1="0" x2="0" y1="' + t + '" y2="' + (h - b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    var legend = cd.series.length > 1 ? '<div class="rh-legend">' + cd.series.map(function (s) { return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + "</span>"; }).join("") + "</div>" : "";
    return legend + out.join("") + "</svg>" + '<div class="rh-tip" data-rh-tip="' + esc(id) + '">Move over the chart, or touch it, for one ' + (cd.quarterly ? "quarter" : "month") + "'s figures.</div>";
  }
  function tipText(data, i) {
    if (!data || i < 0 || i >= data.keys.length) return "";
    return "<b>" + esc(label(data.keys[i])) + "</b> " + data.series.map(function (s) {
      return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + " " + esc(value(s.values[i], data.unit, data.digits)) + "</span>";
    }).join("");
  }

  var COLUMNS = [["rent", "Rent", 2, "%"], ["oer", "Owners' equiv.", 2, "%"], ["shelter", "Shelter", 2, "%"], ["rent3", "Rent, 3-mo pace", 2, "%"], ["active", "For sale", 1, "%"], ["new", "New listings", 1, "%"],
    ["cuts", "Price cuts", 1, "pc"], ["dom", "Days", 0, "n"], ["zillow", "Zillow", 2, "%"], ["fhfa", "Agency", 2, "%"], ["cs", "Case-Shiller", 2, "%"], ["mort", "Mortgage", 2, "pc"]];
  function figuresHtml(doc, most) {
    var rows = doc.history || [], n = rows.length, from = Math.max(0, n - (most || n)), body = [], marked = false;
    var head = '<tr><th class="l">Month</th>' + COLUMNS.map(function (c) { return "<th>" + esc(c[1]) + "</th>"; }).join("") + "</tr>";
    for (var i = n - 1; i >= from; i--) {
      var row = rows[i];
      if (row.b) marked = true;
      body.push('<tr><td class="l">' + esc(monthShort(row.m)) + (row.b ? " *" : "") + "</td>" + COLUMNS.map(function (c) {
        var v = row[c[0]];
        return "<td>" + esc(!isNum(v) ? "–" : c[3] === "%" ? pct(v, c[2]) : c[3] === "pc" ? share(v, c[2]) : String(Math.round(v))) + "</td>";
      }).join("") + "</tr>");
    }
    return '<table class="rh-table"><thead>' + head + "</thead><tbody>" + body.join("") + "</tbody></table>" +
      (marked ? '<p class="rh-fine">* a rent figure in this row is measured from, or is, a month the bureau did not publish: it stands on a bridged base.</p>' : "");
  }
  var LINKS = /^https:\/\/www\.(bls\.gov|census\.gov|realtor\.com|zillow\.com|fhfa\.gov|spglobal\.com|freddiemac\.com)\//;
  function sourcesHtml(doc) {
    var rows = (doc.sources || []).map(function (s) {
      var link = LINKS.test(String(s.link || "")) ? ' <a href="' + esc(s.link) + '" target="_blank" rel="noopener">' + esc(s.key === "realtor" ? "its data library" : "source") + "</a>" : "";
      return "<li><b>" + esc(s.credit || s.name) + "</b> - " + esc(s.what || "") + "." + link + ' <span class="rh-ids">' + esc((s.series || []).join(", ")) + "</span></li>";
    }).join("");
    return '<ul class="rh-rules rh-credits">' + rows + '</ul><ul class="rh-rules">' + (doc.notes || []).map(function (t) { return "<li>" + esc(t) + "</li>"; }).join("") +
      "<li>The words on this page describe what these publishers reported. They are not advice.</li></ul>";
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, shown = 24;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function figures() {
      var n = (D.history || []).length;
      $("rh-figures").innerHTML = figuresHtml(D, shown);
      $("rh-figures-count").textContent = Math.min(shown, n) + " of " + n + " months";
      $("rh-figures-open").hidden = shown >= n;
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function charts() {
      Object.keys(CHARTS).forEach(function (id) {
        var el = $("rh-" + id);
        if (el) el.innerHTML = (lineSvg(D, id, wide(el)) || '<p class="rh-note">Not in this reading.</p>') + '<p class="rh-fine">' + esc(CHARTS[id].note) + "</p>";
        try {
          var cd = el && chartData(D, id);
          if (cd && el.querySelector("svg")) (win.__jhcmQ = win.__jhcmQ || []).push([el, { svg: el.querySelector("svg.rh-chart") || undefined, x: cd.keys, series: cd.series.map(function (s) { return s.values; }), names: cd.series.map(function (s) { return s.name; }), colors: cd.series.map(function (s) { return s.ink; }), label: CHARTS[id].title }]);
        } catch (e) {}
      });
    }
    function draw() {
      $("rh-status").innerHTML = statusHtml(D);
      if (!D.ok) return;
      $("rh-tiles").innerHTML = tilesHtml(D);
      charts();
      figures();
      $("rh-sources").innerHTML = sourcesHtml(D);
    }
    function hover(ev) {
      var svg = ev.target.closest ? ev.target.closest("svg[data-rh-chart]") : null;
      if (!svg) return;
      var id = svg.getAttribute("data-rh-chart"), box = svg.getBoundingClientRect(), holder = svg.parentNode;
      var data = D ? chartData(D, id) : null, tip = holder.querySelector('[data-rh-tip="' + id + '"]'), cross = svg.querySelector(".rh-cross");
      if (!data || !tip || !box.width) return;
      var l = Number(svg.getAttribute("data-l")), r = Number(svg.getAttribute("data-r")), n = data.keys.length;
      var w = Number(svg.getAttribute("data-w")), x = (ev.clientX - box.left) / box.width * w, i = Math.max(0, Math.min(n - 1, Math.round((x - l) / (w - l - r) * (n - 1))));
      var cx = l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5);
      if (cross) { cross.setAttribute("x1", cx.toFixed(1)); cross.setAttribute("x2", cx.toFixed(1)); cross.setAttribute("visibility", "visible"); }
      tip.innerHTML = tipText(data, i);
    }
    doc.addEventListener("mousemove", hover);
    doc.addEventListener("touchstart", function (ev) { if (ev.touches && ev.touches[0]) hover({ target: ev.target, clientX: ev.touches[0].clientX }); }, { passive: true });
    var again = null;
    win.addEventListener("resize", function () { if (!D || !D.ok) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("#rh-figures-open") : null;
      if (t && D) { shown = 100000; figures(); }
    });
    return get(KEY).then(function (d) { D = d; draw(); return d; }).catch(function (e) {
      $("rh-status").innerHTML = "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.";
    });
  }

  return { KEY: KEY, INK: INK, CHARTS: CHARTS, COLUMNS: COLUMNS, chartData: chartData, tiles: tiles, tilesHtml: tilesHtml, meterHtml: meterHtml, statusHtml: statusHtml, lineSvg: lineSvg, tipText: tipText,
    figuresHtml: figuresHtml, sourcesHtml: sourcesHtml, mount: mount, pct: pct, share: share, pts: pts, monthName: monthName, quarterName: quarterName };
});
