/* jh-smart-money-reads.js - "What smart money is telling us" on smart-money-footprints.html.
 *
 * Khalid, 2026-12-16: "Smart money footprints need heatmaps to help digest all this data easily also focus on what kind
 * of info this data would help us for ex: risk on, risk off. Panic, capitulation, extreme fear. Extreme bullish, extreme
 * bearish, caution ... to help guide us not only in the present but also in the future".
 *
 * Reads justhodl-smart-money-reads' data/smart-money-reads.json and draws: the mood gauge and the weeks-ahead read, every
 * read with its record since 1996 (S&P 500 first, then the other markets), the closest past weeks, and three heat
 * maps: the reads week by week for three years, the mood month by month since 1996 (with a change-vs-last-year view)
 * and the reads year by year. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHSmartMoneyReads = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOC = "data/smart-money-reads.json";
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var FAMILY = { regime: "Market regime", stress: "Stress", extreme: "Extremes", smart: "What smart money did" };
  // colour of each read in the week-by-week map: [r, g, b]
  var TINT = { risk_on: [22, 163, 110], risk_off: [205, 64, 52], caution: [230, 170, 40], panic: [235, 70, 70], capitulation: [170, 60, 200],
    extreme_fear: [215, 95, 50], extreme_bullish: [60, 200, 140], extreme_bearish: [120, 110, 230], sm_buying_dip: [0, 180, 230], sm_selling_rip: [240, 130, 60] };
  var EDGE = { tailwind: ["Tailwind", "up", "The S&P 500 did better than usual in the 13 weeks after"],
    headwind: ["Headwind", "dn", "The S&P 500 did worse than usual in the 13 weeks after"],
    rougher: ["Rougher ride", "dn", "Usual gains, but a 10% fall within 13 weeks came far more often"],
    "no edge": ["No edge", "", "About as usual"], "too few": ["Too few cases", "", "Fewer than three spells since 1996"] };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function pct(v, d) { return isNum(v) ? (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) + "%" : "–"; }
  function num(v, d) { return isNum(v) ? v.toFixed(d == null ? 0 : d) : "–"; }
  function day(s) {
    if (!s) return "–";
    var p = String(s).slice(0, 10).split("-");
    return p.length < 3 ? String(s) : MONTHS[+p[1] - 1] + " " + (+p[2]) + ", " + p[0];
  }
  function month(s) { var p = String(s || "").split("-"); return p.length < 2 ? "–" : MONTHS[+p[1] - 1] + " " + p[0]; }

  // mood 0 (extreme fear, red) .. 50 (dark) .. 100 (extreme greed, green)
  function moodColor(v) {
    if (!isNum(v)) return "transparent";
    var t = Math.max(-1, Math.min(1, (v - 50) / 45)), base = [36, 33, 26], to = t >= 0 ? [22, 163, 110] : [205, 64, 52], a = Math.abs(t);
    return "rgb(" + base.map(function (b, i) { return Math.round(b + (to[i] - b) * a); }).join(",") + ")";
  }
  function divColor(v, span) {
    if (!isNum(v)) return "transparent";
    var t = Math.max(-1, Math.min(1, v / (span || 10))), base = [36, 33, 26], to = t >= 0 ? [22, 163, 110] : [205, 64, 52], a = Math.abs(t);
    return "rgb(" + base.map(function (b, i) { return Math.round(b + (to[i] - b) * a); }).join(",") + ")";
  }
  function moodWord(v) {
    if (!isNum(v)) return "–";
    return v <= 15 ? "Extreme fear" : v <= 35 ? "Fear" : v < 65 ? "Neutral" : v < 85 ? "Greed" : "Extreme greed";
  }
  function verdictWord(v) {
    return { TAILWIND: "History leans up", HEADWIND: "History leans down", "NO CLEAR EDGE": "No clear edge", "NOT ENOUGH HISTORY": "Not enough history" }[v] || v || "–";
  }

  function tiles(doc) {
    var n = doc.now || {}, o = doc.outlook || {}, reads = doc.reads || [];
    var on = reads.filter(function (r) { return r.on; });
    var chg = isNum(n.mood) && isNum(n.mood_4w_ago) ? n.mood - n.mood_4w_ago : null;
    var cls = o.verdict === "TAILWIND" ? "up" : o.verdict === "HEADWIND" ? "dn" : "";
    var t = [];
    var mcls = isNum(n.mood) ? (n.mood >= 65 ? "up" : n.mood <= 35 ? "dn" : "") : "";
    t.push('<div class="fp-tile"><div class="fp-lbl">Smart money mood</div><div class="fp-big ' + mcls + '">' + num(n.mood) + ' <span class="fp-sub">' + esc(moodWord(n.mood)) + '</span></div>' +
      '<div class="fp-sub">0 extreme fear, 100 extreme greed. ' + (isNum(chg) ? (chg >= 0 ? "Up " : "Down ") + Math.abs(chg).toFixed(0) + " points in four weeks." : "") + '</div></div>');
    t.push('<div class="fp-tile"><div class="fp-lbl">The weeks ahead (13 weeks)</div><div class="fp-big ' + cls + '">' + esc(verdictWord(o.verdict)) + '</div>' +
      '<div class="fp-sub">The 30 most similar past weeks: S&amp;P 500 ' + pct(o.analog13) + ' after 13 weeks on average, up ' + num(o.analog_up13) + '% of the time, against ' + pct(o.baseline13) + ' and ' + num(o.baseline_up13) + '% in all weeks since 1996.' +
      (isNum(o.drop_odds) ? ' Odds of a 10% drop within 13 weeks: ' + num(o.drop_odds) + '% (usually ' + num(o.base_drop_odds) + '%).' : "") + '</div></div>');
    t.push('<div class="fp-tile"><div class="fp-lbl">Reads on this week</div><div class="fp-big">' + (on.length ? on.map(function (r) { return esc(r.name); }).join(", ") : "None") + '</div>' +
      '<div class="fp-sub">' + ((n.warnings || []).length ? "Warnings: " + esc(n.warnings.join(", ")) + "." : "No caution warnings.") + ' Week of ' + esc(day(n.week)) + '.</div></div>');
    t.push('<div class="fp-tile"><div class="fp-lbl">S&amp;P 500</div><div class="fp-big ' + (isNum(n.spx_dd_pct) && n.spx_dd_pct > -5 ? "up" : "dn") + '">' + pct(n.spx_dd_pct) + ' <span class="fp-sub">from its 52-week high</span></div>' +
      '<div class="fp-sub">' + pct(n.spx_trend_pct) + ' against its 40-week average. Futures crowd gauge ' + num(n.crowd) + ' of 100' + (isNum(n.margin_yoy_pct) ? ", margin debt " + pct(n.margin_yoy_pct) + " on a year" : "") + '.</div></div>');
    return t.join("");
  }

  function cell(v, base, span, unit) {
    if (!isNum(v)) return '<td class="r">–</td>';
    var bg = isNum(base) ? divColor(v - base, span) : "transparent";
    return '<td class="r smr-c" style="background:' + bg + '">' + (unit === "%" ? pct(v) : unit === "share" ? num(v) + "%" : num(v) + (unit || "")) + "</td>";
  }

  // odds of a 10% fall: red when higher than in all weeks
  function oddsCell(v, base) {
    if (!isNum(v)) return '<td class="r">–</td>';
    return '<td class="r smr-c" style="background:' + (isNum(base) ? divColor(base - v, 25) : "transparent") + '">' + num(v) + "%</td>";
  }

  function readsTable(doc) {
    var b = ((doc.baseline || {})["S&P 500"]) || {};
    var w = function (k, f) { return ((b[k] || {})[f]); };
    var rows = (doc.reads || []).map(function (r) {
      var s = ((r.test || {}).assets || {})["S&P 500"] || {}, e = EDGE[r.edge] || [r.edge, ""];
      var st = r.on ? '<span class="smr-on" style="background:rgb(' + (TINT[r.id] || [90, 90, 90]).join(",") + ')">ON' + (isNum(r.strength) ? " " + r.strength : "") + "</span>" : (r.judged ? '<span class="smr-off">off</span>' : '<span class="smr-off">no data</span>');
      return '<tr data-smr-read="' + esc(r.id) + '" tabindex="0" title="' + esc((FAMILY[r.family] || "") + ": " + r.means) + '"><td class="l"><b>' + esc(r.name) + "</b></td><td>" + st + "</td>" +
        '<td class="r">' + num(r.weeks_on_last_12) + "</td>" +
        '<td class="r">' + num((r.test || {}).episodes) + "</td>" +
        cell((s.w4 || {}).avg, w("w4", "avg"), 4, "%") + cell((s.w13 || {}).avg, w("w13", "avg"), 6, "%") + cell((s.w13 || {}).up, w("w13", "up"), 25, "share") +
        cell((s.w26 || {}).avg, w("w26", "avg"), 8, "%") + cell((s.drop13 || {}).avg, w("drop13", "avg"), 4, "%") +
        oddsCell((s.drop13 || {}).odds10, w("drop13", "odds10")) +
        '<td class="l ' + e[1] + '" title="' + esc(e[2] || "") + '">' + esc(e[0]) + "</td></tr>";
    });
    return '<table class="fp-t smr-reads"><thead><tr><th class="l">Read</th><th>This week</th><th class="r" title="Weeks the read was on in the last 12">On, last 12 wks</th><th class="r">Spells since 1996</th>' +
      '<th class="r">S&amp;P 4 wks after</th><th class="r">13 wks</th><th class="r">Up after 13</th><th class="r">26 wks</th><th class="r" title="Average worst fall within 13 weeks">Worst fall</th><th class="r" title="Share of weeks followed by a 10% fall within 13 weeks">10% fall odds</th><th class="l">What it meant</th></tr>' +
      '<tr class="smr-base"><td class="l">All weeks since ' + esc(String((doc.baseline || {}).from || "").slice(0, 4)) + '</td><td></td><td></td><td class="r">' + num((doc.baseline || {}).weeks) + ' weeks</td>' +
      '<td class="r">' + pct(w("w4", "avg")) + '</td><td class="r">' + pct(w("w13", "avg")) + '</td><td class="r">' + num(w("w13", "up")) + '%</td><td class="r">' + pct(w("w26", "avg")) + '</td><td class="r">' + pct(w("drop13", "avg")) + '</td><td class="r">' + num(w("drop13", "odds10")) + '%</td><td class="l">the yardstick</td></tr></thead><tbody>' +
      rows.join("") + "</tbody></table>";
  }

  function readDetail(doc, id) {
    var r = (doc.reads || []).filter(function (x) { return x.id === id; })[0];
    if (!r) return "";
    var t = r.test || {}, assets = doc.assets || Object.keys(t.assets || {}), base = (doc.baseline || {})["S&P 500"] || {};
    var arows = assets.filter(function (a) { return (t.assets || {})[a]; }).map(function (a) {
      var s = t.assets[a];
      return '<tr><td class="l">' + esc(a) + '</td><td class="r">' + pct((s.w1 || {}).avg) + '</td><td class="r">' + pct((s.w4 || {}).avg) + '</td><td class="r">' + pct((s.w13 || {}).avg) +
        '</td><td class="r">' + num((s.w13 || {}).up) + '%</td><td class="r">' + pct((s.w26 || {}).avg) + '</td><td class="r">' + pct((s.w52 || {}).avg) + '</td><td class="r">' + num((s.w13 || {}).n) + "</td></tr>";
    });
    var h = t.halves || {}, hb = h.before || {}, ha = h.after || {};
    var eps = (t.recent || []).map(function (e) {
      return "<li>" + esc(day(e.from)) + (e.weeks > 1 ? " to " + esc(day(e.to)) + " (" + e.weeks + " weeks)" : "") + ": S&amp;P 500 " + pct(e.spx13) + " in the next 13 weeks" + (isNum(e.spx26) ? ", " + pct(e.spx26) + " in 26" : "") + "</li>";
    });
    return '<div class="fp-card smr-detail"><h3>' + esc(r.name) + ' <span class="fp-sub">' + esc(r.means) + "</span></h3>" +
      '<p class="fp-note">On in ' + num(t.weeks) + " of " + num(t.judged_weeks) + " weeks it could be judged since " + esc(day(t.first_judged)) + " (" + num(t.share, 1) + "%), in " + num(t.episodes) +
      " separate spells. Counting only the first week of each spell, the S&amp;P 500 moved " + pct(((t.starts || {}).w13 || {}).avg) + " in the next 13 weeks on average (all weeks: " + pct((base.w13 || {}).avg) + ").</p>" +
      '<p class="fp-note">Does it hold up? ' + esc(hb.years || "") + ": " + pct(hb.avg13) + " after 13 weeks, up " + num(hb.up13) + "% of " + num(hb.n) + " weeks. " + esc(ha.years || "") + ": " + pct(ha.avg13) + ", up " + num(ha.up13) + "% of " + num(ha.n) + " weeks.</p>" +
      '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">After this read</th><th class="r">1 week</th><th class="r">4 weeks</th><th class="r">13 weeks</th><th class="r">Up after 13</th><th class="r">26 weeks</th><th class="r">52 weeks</th><th class="r">Weeks counted</th></tr></thead><tbody>' +
      arows.join("") + "</tbody></table></div>" +
      (eps.length ? '<h3 class="fp-part">The latest spells</h3><ul class="fp-list">' + eps.join("") + "</ul>" : "") + "</div>";
  }

  function analogsHtml(doc) {
    var a = doc.analogs;
    if (!a) return '<p class="fp-none">Not enough history to find similar weeks.</p>';
    var s = a.stats || {}, b = (doc.baseline || {})["S&P 500"] || {};
    var row = function (k, label) {
      return '<tr><td class="l">' + label + '</td><td class="r">' + pct((s[k] || {}).avg) + '</td><td class="r">' + pct((s[k] || {}).med) + '</td><td class="r">' + num((s[k] || {}).up) + '%</td><td class="r">' + pct((b[k] || {}).avg) + '</td><td class="r">' + num((b[k] || {}).up) + "%</td></tr>";
    };
    var close = (a.closest || []).map(function (c) {
      return "<li>Week of " + esc(day(c.week)) + ": mood " + num(c.mood) + ", then S&amp;P 500 " + pct(c.spx13) + " in 13 weeks, " + pct(c.spx26) + " in 26</li>";
    });
    return '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">S&amp;P 500 after the ' + num(a.n) + ' most similar weeks</th><th class="r">Average</th><th class="r">Middle</th><th class="r">Up</th><th class="r">All weeks</th><th class="r">All weeks up</th></tr></thead><tbody>' +
      row("w4", "4 weeks") + row("w13", "13 weeks") + row("w26", "26 weeks") + row("w52", "52 weeks") + "</tbody></table></div>" +
      '<p class="fp-note">Similar means close on mood, distance from the high, the last four weeks, trend, credit, VIX, the futures crowd and money fund growth; no two picked weeks within a month of each other, nothing from the last year.</p>' +
      '<h3 class="fp-part">The closest past weeks</h3><ul class="fp-list">' + close.join("") + "</ul>";
  }

  // reads week by week (rows = reads, columns = weeks), drawn as an SVG heat strip
  function stripSvg(doc) {
    var st = doc.strip || {}, weeks = st.weeks || [], reads = doc.reads || [];
    if (!weeks.length) return '<p class="fp-none">No weeks yet.</p>';
    var cw = 6, rh = 18, lw = 190, W = lw + weeks.length * cw + 4, H = reads.length * rh + 22;
    var out = ['<svg class="smr-strip" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Smart money reads week by week">'];
    reads.forEach(function (r, ri) {
      var y = ri * rh, vals = (st.reads || {})[r.id] || [], c = TINT[r.id] || [120, 120, 120];
      out.push('<text x="0" y="' + (y + 13) + '" class="smr-ax">' + esc(r.name) + "</text>");
      out.push('<rect x="' + lw + '" y="' + (y + 2) + '" width="' + (weeks.length * cw) + '" height="' + (rh - 4) + '" class="smr-bg"/>');
      vals.forEach(function (v, i) {
        if (!isNum(v)) return;
        var a = 0.35 + 0.65 * Math.min(1, Math.max(0, v) / 100);
        out.push('<rect x="' + (lw + i * cw) + '" y="' + (y + 2) + '" width="' + (cw - 1) + '" height="' + (rh - 4) + '" fill="rgba(' + c.join(",") + "," + a.toFixed(2) + ')" data-smr-tip="' + esc(r.name + ", week of " + day(weeks[i]) + ", strength " + v) + '"/>');
      });
    });
    var yAx = reads.length * rh + 14, last = "";
    weeks.forEach(function (wk, i) {
      var yr = wk.slice(0, 4);
      if (yr !== last && wk.slice(5, 7) === "01") { out.push('<text x="' + (lw + i * cw) + '" y="' + yAx + '" class="smr-ax">' + yr + "</text>"); last = yr; }
    });
    out.push("</svg>");
    return out.join("");
  }

  function stripKey(doc) {
    return (doc.reads || []).map(function (r) {
      return '<span><i style="background:rgb(' + (TINT[r.id] || [120, 120, 120]).join(",") + ')"></i>' + esc(r.name) + "</span>";
    }).join("");
  }

  function moodYears(doc, mode) {
    var ys = (doc.mood_years || []).slice().reverse();
    var head = '<tr><th class="l smr-stick">Year</th>' + MONTHS.map(function (m) { return "<th>" + m + "</th>"; }).join("") + '<th class="r">Year</th><th class="r">vs year before</th></tr>';
    var rows = ys.map(function (y) {
      var prev = (doc.mood_years || []).filter(function (x) { return x.y === y.y - 1; })[0];
      var cells = y.m.map(function (v, i) {
        if (mode === "yoy") {
          var pv = prev ? prev.m[i] : null, d = isNum(v) && isNum(pv) ? v - pv : null;
          return '<td class="smr-c" style="background:' + divColor(d, 40) + '" data-smr-tip="' + esc(MONTHS[i] + " " + y.y + ": mood " + num(v) + (isNum(d) ? ", " + (d >= 0 ? "+" : "") + d.toFixed(0) + " on a year" : "")) + '">' + (isNum(d) ? (d >= 0 ? "+" : "") + d.toFixed(0) : "") + "</td>";
        }
        return '<td class="smr-c" style="background:' + moodColor(v) + '" data-smr-tip="' + esc(MONTHS[i] + " " + y.y + ": mood " + num(v) + " (" + moodWord(v) + ")") + '">' + num(v) + "</td>";
      });
      return '<tr><td class="l smr-stick"><b>' + y.y + "</b></td>" + cells.join("") + '<td class="r smr-c" style="background:' + moodColor(y.avg) + '">' + num(y.avg) + '</td><td class="r smr-c" style="background:' + divColor(y.yoy, 30) + '">' + (isNum(y.yoy) ? (y.yoy >= 0 ? "+" : "") + y.yoy.toFixed(0) : "–") + "</td></tr>";
    });
    return '<table class="fp-t smr-grid"><thead>' + head + "</thead><tbody>" + rows.join("") + "</tbody></table>";
  }

  function readYears(doc) {
    var reads = doc.reads || [], ys = (doc.read_years || []).slice().reverse();
    var head = '<tr><th class="l smr-stick">Year</th>' + reads.map(function (r) { return '<th title="' + esc(r.means) + '">' + esc(r.name) + "</th>"; }).join("") + "</tr>";
    var rows = ys.map(function (y) {
      return '<tr><td class="l smr-stick"><b>' + y.y + "</b></td>" + reads.map(function (r) {
        var v = y[r.id], c = TINT[r.id] || [120, 120, 120];
        if (!isNum(v)) return '<td class="smr-c smr-na">·</td>';
        var a = v <= 0 ? 0 : 0.18 + 0.82 * Math.min(1, v / 60);
        return '<td class="smr-c" style="background:rgba(' + c.join(",") + "," + a.toFixed(2) + ')" data-smr-tip="' + esc(r.name + " in " + y.y + ": on " + v + "% of the weeks") + '">' + (v > 0 ? v : "") + "</td>";
      }).join("") + "</tr>";
    });
    return '<table class="fp-t smr-grid"><thead>' + head + "</thead><tbody>" + rows.join("") + "</tbody></table>";
  }

  function gaugesHtml(doc) {
    var g = (doc.now || {}).gauges || [];
    return '<table class="fp-t"><thead><tr><th class="l">Part of the fear gauge</th><th class="r">Now</th><th class="r">Rank in 5 years</th><th class="r">Fear it adds</th></tr></thead><tbody>' +
      g.map(function (x) {
        return '<tr><td class="l">' + esc(x.label) + '</td><td class="r">' + (x.unit === "%" ? pct(x.value) : num(x.value, 2)) + '</td><td class="r">' + num(x.pct) + '</td><td class="r smr-c" style="background:' + moodColor(isNum(x.fear) ? 100 - x.fear : null) + '">' + num(x.fear) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function tellsHtml(doc) {
    var t = (doc.today || {}).tells || [];
    if (!t.length) return '<p class="fp-none">Today\'s footprints were not read.</p>';
    return '<ul class="fp-list">' + t.map(function (x) {
      var c = /on|buying/.test(x.lean) ? "up" : /off|selling/.test(x.lean) ? "dn" : "";
      return "<li>" + esc(x.label) + ': <b class="' + c + '">' + esc(x.value) + "</b> (" + esc(x.lean) + ")</li>";
    }).join("") + '</ul><p class="fp-note">' + esc((doc.today || {}).note || "") + "</p>";
  }

  function sourcesHtml(doc) {
    var s = doc.sources || {}, out = [];
    Object.keys(s.prices || {}).forEach(function (k) { var v = s.prices[k]; out.push("<li>" + esc(k === "vix" ? "VIX" : k === "vix3m" ? "3-month VIX" : k) + ": " + esc(v.source) + ", " + esc(day(v.first)) + " to " + esc(day(v.last)) + "</li>"); });
    var names = { credit: "Moody's Baa corporate spread over 10-year Treasuries", nfci: "Chicago Fed financial conditions (NFCI)", mmf: "Retail money market funds (Fed H.6)", vix_fred: "VIX (FRED copy)", vix3m_fred: "3-month VIX (FRED copy)" };
    Object.keys(s.fred || {}).forEach(function (k) { var v = s.fred[k]; out.push("<li>" + esc(names[k] || k) + ": " + esc(v.source) + ", " + esc(day(v.first)) + " to " + esc(day(v.last)) + "</li>"); });
    if (s.margin && s.margin.first) out.push("<li>Margin debt: " + esc(s.margin.source) + ", " + esc(month(s.margin.first)) + " to " + esc(month(s.margin.last)) + "</li>");
    var c = s.cftc || {};
    if ((c.legacy || {}).first) out.push("<li>S&amp;P 500 futures, large speculators (CFTC): " + esc(day(c.legacy.first)) + " to " + esc(day(c.legacy.last)) + "</li>");
    if ((c.tff || {}).first) out.push("<li>S&amp;P 500 futures, leveraged funds and asset managers (CFTC): " + esc(day(c.tff.first)) + " to " + esc(day(c.tff.last)) + "</li>");
    return '<ul class="fp-list">' + out.join("") + '</ul><p class="fp-note">' + esc((doc.method || {}).note || "") + "</p>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    if (!$("smr-host")) return;
    var S = { doc: null, read: null, years: "mood" };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function draw() {
      var doc = S.doc;
      if (!doc) return;
      $("smr-tiles").innerHTML = tiles(doc);
      $("smr-reads").innerHTML = readsTable(doc);
      if (!S.read) {
        var on = (doc.reads || []).filter(function (r) { return r.on; })[0];
        S.read = on ? on.id : "risk_off";
      }
      Array.prototype.forEach.call(d.querySelectorAll("[data-smr-read]"), function (tr) { tr.classList.toggle("sel", tr.getAttribute("data-smr-read") === S.read); });
      $("smr-detail").innerHTML = readDetail(doc, S.read);
      $("smr-analogs").innerHTML = analogsHtml(doc);
      $("smr-strip").innerHTML = stripSvg(doc);
      if ($("smr-strip-key")) $("smr-strip-key").innerHTML = stripKey(doc);
      Array.prototype.forEach.call(d.querySelectorAll("[data-smr-years]"), function (b) { b.setAttribute("aria-pressed", String(b.getAttribute("data-smr-years") === S.years)); });
      $("smr-years").innerHTML = moodYears(doc, S.years);
      $("smr-ryears").innerHTML = readYears(doc);
      $("smr-gauges").innerHTML = gaugesHtml(doc);
      $("smr-tells").innerHTML = tellsHtml(doc);
      $("smr-sources").innerHTML = sourcesHtml(doc);
    }
    $("smr-host").addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-smr-read],[data-smr-years]") : null;
      if (!t) return;
      if (t.hasAttribute("data-smr-read")) S.read = t.getAttribute("data-smr-read");
      if (t.hasAttribute("data-smr-years")) S.years = t.getAttribute("data-smr-years");
      draw();
    });
    $("smr-host").addEventListener("keydown", function (e) {
      if (e.key === "Enter" && e.target.hasAttribute && e.target.hasAttribute("data-smr-read")) { S.read = e.target.getAttribute("data-smr-read"); draw(); }
    });
    $("smr-host").addEventListener("mouseover", function (e) {
      var t = e.target.closest ? e.target.closest("[data-smr-tip]") : null, tip = $("smr-tip");
      if (t && tip) tip.textContent = t.getAttribute("data-smr-tip");
    });
    get(DOC).then(function (doc) {
      S.doc = doc;
      $("smr-status").innerHTML = "Week of <b>" + esc(day((doc.now || {}).week)) + "</b>, S&amp;P 500 close of " + esc(day(doc.spx_last_close)) + ". Every read is tested on the S&amp;P 500 since " + esc(String((doc.baseline || {}).from || "1996").slice(0, 4)) + ", then on the other markets. Updated " + esc(day((doc.generated_at || "").slice(0, 10))) + ".";
      draw();
    }).catch(function () { $("smr-status").innerHTML = '<span class="dn">The market reads did not load. They are rebuilt every day after the close.</span>'; });
  }

  return { mount: mount, tiles: tiles, readsTable: readsTable, readDetail: readDetail, analogsHtml: analogsHtml, stripSvg: stripSvg,
           moodYears: moodYears, stripKey: stripKey, readYears: readYears, gaugesHtml: gaugesHtml, tellsHtml: tellsHtml, sourcesHtml: sourcesHtml,
           moodColor: moodColor, moodWord: moodWord, TINT: TINT };
});
