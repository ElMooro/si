/* jh-crisis-score.js 1.0.0: the crisis score page (crisis-score.html) over justhodl-crisis-scorecard's
 * data/crisis-score.json, data/crisis-scorecard.json and data/crisis-scorecard-history.json.
 *
 * Khalid, 2026-12-13: "The areas that are starting to show sogns of stress should show under watch in red flashing
 * under stress and stress should also be in red flashing".
 *
 * The page shows:
 *   - the crisis score today and its band, flashing red at WATCH or above;
 *   - the six areas the score is built from (volatility, funding and dollar, early warning, official conditions,
 *     euro area, credit), most stressed first; every area at WATCH or above flashes red, faster as it climbs
 *     (WATCH, ELEVATED, STRESSED, CRISIS); a click draws that area since 2001;
 *   - the score every week since 2001 with the bands, the alarm line and the dated episodes, or its change from a
 *     year earlier;
 *   - the record: each episode caught or missed, with the episode itself held out of the choices;
 *   - every engine and outside index tested, best record first.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHCrisisScore = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var RANK = { CALM: 0, WATCH: 1, ELEVATED: 2, STRESSED: 3, CRISIS: 4 };
  var DEFAULT_BANDS = [{ from: 0, band: 'CALM' }, { from: 60, band: 'WATCH' }, { from: 75, band: 'ELEVATED' }, { from: 85, band: 'STRESSED' }, { from: 95, band: 'CRISIS' }];
  var BAND_FILL = { CALM: 'rgba(0,0,0,0)', WATCH: 'rgba(224,64,64,0.06)', ELEVATED: 'rgba(224,64,64,0.11)', STRESSED: 'rgba(224,64,64,0.18)', CRISIS: 'rgba(224,64,64,0.28)' };
  var GROUP = { gfc_2008: '2008', euro_2011: '2011 euro crisis', china_2015: '2015-16', oil_2016: '2015-16', q4_2018: 'late 2018',
    covid_2020: 'March 2020', gilt_2022: '2022 UK gilt', banks_2023: 'March 2023 banks' };
  var SHORT = { gfc_2008: 'Lehman', euro_2011: 'Euro 2011', china_2015: 'China 2015', oil_2016: 'Oil 2016', q4_2018: 'Late 2018',
    covid_2020: 'Mar 2020', gilt_2022: 'Gilts 2022', banks_2023: 'SVB 2023' };
  var VERDICT_RANK = { leads: 0, 'catches stress as it happens': 1, 'catches stress, but alarms too often': 2, 'misses too often': 3, 'no edge': 4 };
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function cap(s) { s = String(s || ''); return s.charAt(0).toUpperCase() + s.slice(1); }
  function day(d) { return d && d.length >= 10 ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : (d || '–'); }
  function ord(n) { n = Math.round(n); var s = ['th', 'st', 'nd', 'rd'], v = n % 100; return n + (s[(v - 20) % 10] || s[v] || s[0]); }
  function f1(v) { return isNum(v) ? v.toFixed(1) : '–'; }
  function sgn(v, d) { return isNum(v) ? (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(d == null ? 1 : d) : '–'; }

  /* ---------- bands and the red flash ---------- */
  function bandsOf(D) { return (D && Array.isArray(D.bands) && D.bands.length) ? D.bands.slice().sort(function (a, b) { return a.from - b.from; }) : DEFAULT_BANDS; }
  function band(x, bands) {
    if (!isNum(x)) return null;
    var b = bands || DEFAULT_BANDS, out = b[0].band;
    for (var i = 0; i < b.length; i++) if (x >= b[i].from) out = b[i].band;
    return out;
  }
  function rank(name) { return RANK[name] == null ? 0 : RANK[name]; }
  function stressed(name) { return rank(name) >= 1; }
  /* WATCH and above flash red; the flash quickens with each band (cr-f1 slowest, cr-f4 fastest). */
  function flashClass(name) { var r = rank(name); return r >= 1 ? 'cr-flash cr-f' + r : 'cr-calm'; }
  function chip(name) { return '<span class="cr-chip ' + flashClass(name) + '">' + esc(name || 'NO READING') + '</span>'; }

  /* Each value's percentile (at or below) among its own last `window` readings, itself included; None until
   * min_n readings exist. The same rule the engine uses (cs_series.rolling_pct). */
  function rollingPct(values, window, minN) {
    window = window || 520; minN = minN || 104;
    var out = [], seen = [], order = [];
    function lo(a, v) { var l = 0, h = a.length; while (l < h) { var m = (l + h) >> 1; if (a[m] < v) l = m + 1; else h = m; } return l; }
    function hi(a, v) { var l = 0, h = a.length; while (l < h) { var m = (l + h) >> 1; if (a[m] <= v) l = m + 1; else h = m; } return l; }
    for (var i = 0; i < values.length; i++) {
      var v = values[i];
      if (!isNum(v)) { out.push(null); continue; }
      seen.splice(lo(seen, v), 0, v);
      order.push(v);
      if (order.length > window) { var old = order[order.length - window - 1]; seen.splice(lo(seen, old), 1); }
      var k = hi(seen, v);
      out.push(seen.length >= minN ? 100 * k / seen.length : null);
    }
    return out;
  }

  /* The six areas, most stressed first, each with its band and whether it counts in today's score. */
  function areas(D) {
    var B = bandsOf(D);
    return (D && D.parts || []).map(function (p) {
      var b = band(p.pct, B);
      return { channel: p.channel, reading: p.reading, label: p.label, pct: p.pct, value: p.value, asOf: p.as_of, counts: !!p.counts_today,
        band: b, stressed: stressed(b), skill: p.skill };
    }).sort(function (a, b) { return (isNum(b.pct) ? b.pct : -1) - (isNum(a.pct) ? a.pct : -1); });
  }

  /* ---------- the header: score today ---------- */
  function statusHtml(D) {
    if (!D || !isNum(D.score)) return '<span class="ws-warn">The crisis score is not readable right now.</span>';
    var B = bandsOf(D), b = band(D.score, B), A = areas(D), n = A.filter(function (a) { return a.stressed; }).length;
    var next = B.filter(function (x) { return x.from > D.score; })[0];
    return '<div class="cr-head ' + flashClass(b) + '"><div class="cr-score">' + f1(D.score) + '<span class="cr-of">/100</span></div>' +
      '<div class="cr-hb">' + chip(b) + '<div class="cr-hs"><b>' + n + ' of ' + A.length + '</b> areas at WATCH or above' +
      (next ? ' · ' + f1(next.from - D.score) + ' points under ' + esc(next.band) : '') + '</div>' +
      (D.without_lists && isNum(D.without_lists.score) ? '<div class="cr-hs">With your watchlists in it. Without them: <b>' + f1(D.without_lists.score) + '</b>, ' + esc(D.without_lists.band) + '</div>' : '') +
      '<div class="cr-hs">Alarm line ' + esc(D.alarm_at) + ' (STRESSED) · readings as of ' + esc(day(D.as_of)) + '</div></div></div>' +
      '<p class="ws-fine">The score is the average of the three most stressed areas, each ranked against its own last ten years of Fridays (0 calmest, 100 most stressed). ' +
      (D.without_lists ? 'That average has two thirds of the say. Your watchlists\' crash reading has the other third, for as long as it keeps making the score better at seeing falls of 10%. In the test, the score with them caught the same 7 of 7 episodes and usually warned 27 days ahead instead of 17, with 5 false alarms since 2000 instead of 1. The chart, the areas and the record below are the score without them. ' : '') +
      'Every area and score at WATCH (60) or above flashes red, faster at ELEVATED (75), STRESSED (85) and CRISIS (95). ' + esc(D.note || '') + '</p>';
  }

  /* ---------- the six areas ---------- */
  function sparkSvg(series, B) {
    var pts = series.filter(function (x) { return isNum(x[1]); });
    if (pts.length < 2) return '';
    var W = 240, H = 44, n = pts.length;
    var X = function (i) { return (W * i / (n - 1)).toFixed(1); }, Y = function (v) { return (H - 2 - (H - 4) * v / 100).toFixed(1); };
    var o = '<svg class="cr-spark" viewBox="0 0 ' + W + ' ' + H + '" aria-hidden="true">';
    var watch = B.filter(function (b) { return b.band === 'WATCH'; })[0];
    if (watch) o += '<line x1="0" x2="' + W + '" y1="' + Y(watch.from) + '" y2="' + Y(watch.from) + '" stroke="#e04040" stroke-opacity=".45" stroke-dasharray="3 3"/>';
    o += '<polyline fill="none" stroke="#e8e2d4" stroke-width="1.4" points="' + pts.map(function (p, i) { return X(i) + ',' + Y(p[1]); }).join(' ') + '"/>';
    var last = pts[n - 1][1];
    o += '<circle cx="' + X(n - 1) + '" cy="' + Y(last) + '" r="3" fill="' + (last >= (watch ? watch.from : 60) ? '#ff4d4d' : '#5cc8a8') + '"/>';
    return o + '</svg>';
  }
  function areaSeries(H, reading) {
    if (!H || !H.readings || !H.readings[reading]) return [];
    var p = rollingPct(H.readings[reading]);
    return H.weeks.map(function (w, i) { return [w, p[i]]; });
  }
  function areasHtml(D, H) {
    var B = bandsOf(D);
    return areas(D).map(function (a) {
      var s = areaSeries(H, a.reading).slice(-104);
      return '<button type="button" class="cr-area ' + flashClass(a.band) + '" data-cr-area="' + esc(a.reading) + '" title="Click to draw this area since 2001">' +
        '<div class="cr-at"><span>' + esc(cap(a.channel)) + '</span>' + chip(a.band) + '</div>' +
        '<div class="cr-av">' + (isNum(a.pct) ? ord(a.pct) : '–') + ' <span class="cr-of">percentile of its last 10 years</span></div>' +
        '<div class="cr-al">' + esc(a.label) + ' · reading ' + esc(f1(a.value)) + ' · ' + esc(day(a.asOf)) + '</div>' +
        sparkSvg(s, B) +
        '<div class="cr-al">' + (a.counts ? '<b class="cr-in">In today\'s score</b> (one of the three most stressed)' : 'Not in today\'s score (outside the top three)') + ' · last two years</div>' +
        '</button>';
    }).join('');
  }

  /* ---------- the score through time ---------- */
  function scoreSeries(H) { return (H && H.weeks || []).map(function (w, i) { return [w, H.crisis_score[i]]; }).filter(function (x) { return isNum(x[1]); }); }
  function yearChange(series) {
    var byIdx = {}, out = [];
    series.forEach(function (p, i) { byIdx[p[0]] = i; });
    for (var i = 0; i < series.length; i++) {
      var t = Date.parse(series[i][0] + 'T00:00:00Z') - 364 * 86400000;
      var w = new Date(t).toISOString().slice(0, 10);
      var j = byIdx[w];
      if (j != null) out.push([series[i][0], series[i][1] - series[j][1]]);
    }
    return out;
  }
  /* opts: { from: 'YYYY-MM-DD', mode: 'level' | 'year', title, episodes, alarm } */
  function chartSvg(series, D, opts) {
    opts = opts || {};
    var B = bandsOf(D), from = opts.from || '0000', mode = opts.mode || 'level';
    var src = mode === 'year' ? yearChange(series) : series;
    var pts = src.filter(function (p) { return p[0] >= from && isNum(p[1]); });
    if (pts.length < 4) return '<p class="ws-fine">Not enough history for this span.</p>';
    var W = 1100, H = 300, L = 44, R = 12, T = 14, Bt = 30, iw = W - L - R, ih = H - T - Bt;
    var t0 = Date.parse(pts[0][0]), t1 = Date.parse(pts[pts.length - 1][0]);
    var X = function (d) { return L + iw * (Date.parse(d) - t0) / ((t1 - t0) || 1); };
    var lo, hi;
    if (mode === 'year') { var m = Math.max.apply(null, pts.map(function (p) { return Math.abs(p[1]); }).concat([10])); lo = -m; hi = m; }
    else { lo = 0; hi = 100; }
    var Y = function (v) { return T + ih * (1 - (v - lo) / (hi - lo)); };
    var o = '<svg class="cr-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(opts.title || 'Crisis score') + '" data-cr-t0="' + t0 + '" data-cr-t1="' + t1 + '" data-cr-l="' + L + '" data-cr-w="' + iw + '" data-cr-vw="' + W + '">';
    if (mode === 'level') {
      for (var i = 0; i < B.length; i++) {
        var top = i + 1 < B.length ? B[i + 1].from : 100;
        o += '<rect x="' + L + '" y="' + Y(top).toFixed(1) + '" width="' + iw + '" height="' + (Y(B[i].from) - Y(top)).toFixed(1) + '" fill="' + (BAND_FILL[B[i].band] || 'none') + '"/>';
        if (B[i].from > 0) o += '<text x="' + (L + iw - 4) + '" y="' + (Y(B[i].from) - 3).toFixed(1) + '" class="cr-bl" text-anchor="end">' + esc(B[i].band) + ' ' + B[i].from + '</text>';
      }
      [0, 25, 50, 75, 100].forEach(function (v) { o += '<text x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" class="ws-ax" text-anchor="end">' + v + '</text>'; });
      if (isNum(opts.alarm)) o += '<line x1="' + L + '" x2="' + (L + iw) + '" y1="' + Y(opts.alarm).toFixed(1) + '" y2="' + Y(opts.alarm).toFixed(1) + '" stroke="#ff4d4d" stroke-dasharray="5 4"/>';
    } else {
      o += '<line x1="' + L + '" x2="' + (L + iw) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#6a6455"/>';
      [lo, lo / 2, 0, hi / 2, hi].forEach(function (v) { o += '<text x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" class="ws-ax" text-anchor="end">' + sgn(v, 0) + '</text>'; });
    }
    /* year ticks */
    var y0 = +pts[0][0].slice(0, 4), y1 = +pts[pts.length - 1][0].slice(0, 4), step = y1 - y0 > 14 ? 2 : 1;
    for (var y = y0 + 1; y <= y1; y += step) {
      var xx = X(y + '-01-01');
      o += '<line x1="' + xx.toFixed(1) + '" x2="' + xx.toFixed(1) + '" y1="' + T + '" y2="' + (T + ih) + '" stroke="#2B2820"/>';
      o += '<text x="' + xx.toFixed(1) + '" y="' + (H - 10) + '" class="ws-ax" text-anchor="middle">' + y + '</text>';
    }
    (opts.episodes || []).forEach(function (e, k) {
      if (e.day < pts[0][0] || e.day > pts[pts.length - 1][0]) return;
      var ex = X(e.day).toFixed(1);
      o += '<line x1="' + ex + '" x2="' + ex + '" y1="' + T + '" y2="' + (T + ih) + '" stroke="#F0B429" stroke-opacity=".7" stroke-dasharray="2 3"/>';
      o += '<text x="' + ex + '" y="' + (T + 10 + (k % 3) * 12) + '" class="cr-ep" text-anchor="middle">' + esc(SHORT[e.id] || e.name) + '</text>';
    });
    if (mode === 'year') {
      var bw = Math.max(1, iw / pts.length * 0.9);
      pts.forEach(function (p) {
        var y = Y(Math.max(0, p[1])), h = Math.abs(Y(p[1]) - Y(0));
        o += '<rect x="' + (X(p[0]) - bw / 2).toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + bw.toFixed(2) + '" height="' + h.toFixed(1) + '" fill="' + (p[1] > 0 ? '#e07a6a' : '#5cc8a8') + '"/>';
      });
    } else {
      var B2 = B;
      /* the line, red where it sits at WATCH or above */
      var seg = [], segBand = null;
      var flush = function () { if (seg.length > 1) o += '<polyline fill="none" stroke-width="1.6" stroke="' + (stressed(segBand) ? '#ff4d4d' : '#e8e2d4') + '" points="' + seg.join(' ') + '"/>'; };
      pts.forEach(function (p) {
        var b = stressed(band(p[1], B2)) ? 'WATCH' : 'CALM', xy = X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1);
        if (segBand !== null && b !== segBand) { seg.push(xy); flush(); seg = [xy]; } else seg.push(xy);
        segBand = b;
      });
      flush();
      var lp = pts[pts.length - 1];
      o += '<circle cx="' + X(lp[0]).toFixed(1) + '" cy="' + Y(lp[1]).toFixed(1) + '" r="4" class="' + (stressed(band(lp[1], B)) ? 'cr-dot' : '') + '" fill="' + (stressed(band(lp[1], B)) ? '#ff4d4d' : '#5cc8a8') + '"/>';
    }
    return o + '</svg>';
  }
  function tipAt(series, D, week, mode) {
    var src = mode === 'year' ? yearChange(series) : series, best = null;
    for (var i = 0; i < src.length; i++) if (src[i][0] <= week) best = src[i];
    if (!best) return '';
    if (mode === 'year') return '<span><b>' + esc(day(best[0])) + '</b></span><span>change from a year before <b>' + sgn(best[1]) + '</b></span>';
    var b = band(best[1], bandsOf(D));
    return '<span><b>' + esc(day(best[0])) + '</b></span><span>score <b>' + f1(best[1]) + '</b></span><span>' + chip(b) + '</span>';
  }

  /* ---------- the record ---------- */
  function recordTable(D, SC) {
    var ev = (SC && SC.episodes) || [], own = ((D && D.own_line) || {}).per_event || {}, loo = (D && D.leave_one_out) || {};
    var rows = ev.map(function (e) {
      var r = own[e.id] || {}, g = loo[GROUP[e.id]] || {};
      var cell = function (hit, lead) { return hit ? '<span class="ro-good">caught</span>' + (isNum(lead) ? ', ' + (lead === 0 ? 'on the day' : Math.abs(lead) + (Math.abs(lead) === 1 ? ' day ' : ' days ') + (lead > 0 ? 'before' : 'after')) : '') : (hit === false ? '<span class="ro-bad">missed</span>' : '–'); };
      return '<tr><td class="l">' + esc(cap(e.name)) + '</td><td class="l">' + esc(day(e.day)) + '</td><td>' + cell(r.hit, r.lead_days) + '</td><td>' + f1(r.peak) + '</td>' +
        '<td class="l">' + esc(GROUP[e.id] || '') + '</td><td>' + cell(g.hit, g.lead_days) + '</td><td>' + f1(g.peak) + '</td></tr>';
    }).join('');
    var lines = ((D && D.alarm_lines) || []).map(function (l) {
      return '<tr' + (l.at === D.alarm_at ? ' class="ws-total"' : '') + '><td>' + l.at + (l.at === D.alarm_at ? ' (chosen)' : '') + '</td><td>' + l.episodes_hit + ' of ' + l.episodes_covered + '</td><td>' + esc(l.median_lead_days) + ' days</td><td>' + esc(l.false_alarms_per_year) + '</td><td>' + esc(l.time_in_alarm_pct) + '%</td></tr>';
    }).join('');
    var rec = (D && D.record) || {};
    return '<p class="ws-note">An episode counts as caught when the score crosses the alarm line (' + esc(D && D.alarm_at) + ') in the 90 days before the episode or the 30 days after it. ' +
      'The held-out columns rebuild the whole score with that episode left out of every choice, so the record is not fitted to it. ' +
      'Over all weeks since ' + esc(day(rec.start)) + ' the score ranks episode weeks above calm weeks ' + (isNum(rec.auc_episode) ? Math.round(rec.auc_episode * 100) + '%' : '–') + ' of the time.</p>' +
      '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Episode</th><th class="l">Day</th><th>Caught at the line</th><th>Peak score</th><th class="l">Held out as</th><th>Caught with it held out</th><th>Peak held out</th></tr></thead><tbody>' + rows + '</tbody></table></div>' +
      '<h3 class="ws-h4" style="margin-top:16px">Each alarm line tried</h3>' +
      '<div class="ws-scroll"><table class="ws-table"><thead><tr><th>Line</th><th>Episodes caught</th><th>Usual warning</th><th>False alarms a year</th><th>Share of weeks in alarm</th></tr></thead><tbody>' + lines + '</tbody></table></div>';
  }

  /* ---------- every engine and index tested ---------- */
  function engineRows(SC) {
    var list = [];
    ((SC && SC.engines) || []).forEach(function (e) { list.push({ kind: 'JustHodl engine', e: e }); });
    ((SC && SC.benchmarks) || []).forEach(function (e) { list.push({ kind: 'Outside index', e: e }); });
    list.sort(function (a, b) {
      var ra = VERDICT_RANK[a.e.verdict], rb = VERDICT_RANK[b.e.verdict];
      ra = ra == null ? 9 : ra; rb = rb == null ? 9 : rb;
      return (ra - rb) || ((b.e.auc_episode || 0) - (a.e.auc_episode || 0));
    });
    return list;
  }
  function engineTable(SC, D) {
    var B = bandsOf(D);
    var rows = engineRows(SC).map(function (x) {
      var e = x.e, c = e.common_line || {}, l = e.latest || {}, b = band(l.pct, B);
      return '<tr><td class="l">' + esc(e.label || e.id) + '<div class="ro-sub">' + esc(x.kind) + (e.engine ? ' · ' + esc(e.engine) : '') + '</div></td>' +
        '<td class="l">' + esc(cap(e.verdict || '')) + '</td><td>' + (isNum(c.episodes_hit) ? c.episodes_hit + ' of ' + c.episodes_covered : '–') + '</td>' +
        '<td>' + (isNum(e.auc_episode) ? e.auc_episode.toFixed(2) : '–') + '</td><td>' + (isNum(e.auc_early) ? e.auc_early.toFixed(2) : '–') + '</td>' +
        '<td>' + (isNum(l.pct) ? ord(l.pct) : '–') + '</td><td>' + (b ? chip(b) : '–') + '</td></tr>';
    }).join('');
    return '<p class="ws-note">Each reading replayed every Friday since 2000 and scored at one common line: episodes caught, how well it ranks episode weeks (1.00 perfect, 0.50 a coin toss) and how well it ranks the weeks before S&amp;P 500 falls of 10% or more from near a high. Today\'s place is against its own last ten years.</p>' +
      '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Reading</th><th class="l">Verdict</th><th>Episodes caught</th><th>Episode skill</th><th>Early skill</th><th>Today</th><th>Band</th></tr></thead><tbody>' + rows + '</tbody></table></div>';
  }

  function sourcesHtml(D, SC) {
    var inp = (SC && SC.inputs) || {};
    var lines = Object.keys(inp).filter(function (k) { return Array.isArray(inp[k]) && inp[k].length; }).map(function (k) { return '<li><b>' + esc(k.toUpperCase()) + '</b>: ' + esc(inp[k].join(', ')) + '</li>'; }).join('');
    return '<p class="ws-note">' + esc((D && D.method) || '') + '</p>' +
      '<details class="ws-fine"><summary>Inputs</summary><ul>' + lines + '</ul></details>' +
      '<p class="ws-credit">Engine justhodl-crisis-scorecard ' + esc(D && D.version) + ', runs once a day. Built ' + esc(D && D.generated_at ? D.generated_at.slice(0, 16).replace('T', ' ') + ' UTC' : '–') + '. A record-based reading, not a forecast or advice.</p>';
  }

  /* ---------- mount ---------- */
  function mount(host, opts) {
    opts = opts || {};
    var doc = host.ownerDocument || document;
    var $ = function (id) { return doc.getElementById(id); };
    var base = opts.base || '/data/';
    var get = function (p) { return fetch(base + p + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error(p + ' ' + r.status); return r.json(); }); };
    var st = { from: '2001-01-01', mode: 'level', area: null };
    Promise.all([get('crisis-score.json'), get('crisis-scorecard-history.json').catch(function () { return null; }), get('crisis-scorecard.json').catch(function () { return null; })]).then(function (r) {
      var D = r[0], H = r[1], SC = r[2];
      var eps = (SC && SC.episodes) || [];
      var score = scoreSeries(H);
      $('cr-status').innerHTML = statusHtml(D);
      $('cr-areas').innerHTML = areasHtml(D, H);
      var draw = function () {
        var series = score, title = 'Crisis score', alarm = D.alarm_at;
        if (st.area) {
          var a = areas(D).filter(function (x) { return x.reading === st.area; })[0];
          series = areaSeries(H, st.area).filter(function (x) { return isNum(x[1]); });
          title = a ? cap(a.channel) + ': ' + a.label + ', percentile of its last ten years' : st.area;
          alarm = null;
        }
        $('cr-ctitle').innerHTML = esc(title) + (st.area ? ' <button type="button" class="ws-btn" data-cr-back="1">Back to the score</button>' : '');
        $('cr-chart').innerHTML = chartSvg(series, D, { from: st.from, mode: st.mode, title: title, episodes: eps, alarm: alarm });
        $('cr-tip').innerHTML = tipAt(series, D, series.length ? series[series.length - 1][0] : '', st.mode);
        var svg = $('cr-chart').querySelector('svg');
        if (svg) svg.addEventListener('mousemove', function (ev) {
          var rc = svg.getBoundingClientRect(), vw = +svg.getAttribute('data-cr-vw');
          var x = (ev.clientX - rc.left) * vw / rc.width, l = +svg.getAttribute('data-cr-l'), w = +svg.getAttribute('data-cr-w');
          var t = +svg.getAttribute('data-cr-t0') + (+svg.getAttribute('data-cr-t1') - +svg.getAttribute('data-cr-t0')) * Math.max(0, Math.min(1, (x - l) / w));
          $('cr-tip').innerHTML = tipAt(series, D, new Date(t).toISOString().slice(0, 10), st.mode);
        });
      };
      draw();
      host.addEventListener('click', function (ev) {
        var t = ev.target.closest ? ev.target.closest('[data-cr-span],[data-cr-mode],[data-cr-area],[data-cr-back]') : null;
        if (!t) return;
        if (t.hasAttribute('data-cr-span')) { st.from = t.getAttribute('data-cr-span'); host.querySelectorAll('[data-cr-span]').forEach(function (b) { b.setAttribute('aria-pressed', b === t ? 'true' : 'false'); }); }
        if (t.hasAttribute('data-cr-mode')) { st.mode = t.getAttribute('data-cr-mode'); host.querySelectorAll('[data-cr-mode]').forEach(function (b) { b.setAttribute('aria-pressed', b === t ? 'true' : 'false'); }); }
        if (t.hasAttribute('data-cr-area')) { st.area = t.getAttribute('data-cr-area'); var s = $('s-history'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
        if (t.hasAttribute('data-cr-back')) st.area = null;
        draw();
      });
      $('cr-record').innerHTML = recordTable(D, SC);
      $('cr-engines').innerHTML = SC ? engineTable(SC, D) : '<p class="ws-fine">The scorecard is not readable right now.</p>';
      $('cr-sources').innerHTML = sourcesHtml(D, SC);
    }).catch(function (e) {
      $('cr-status').innerHTML = '<span class="ws-warn">The crisis score could not be read (' + esc(e && e.message) + ').</span>';
    });
  }

  return { VERSION: VERSION, DEFAULT_BANDS: DEFAULT_BANDS, band: band, bandsOf: bandsOf, rank: rank, stressed: stressed, flashClass: flashClass, rollingPct: rollingPct,
    areas: areas, statusHtml: statusHtml, areasHtml: areasHtml, areaSeries: areaSeries, scoreSeries: scoreSeries, yearChange: yearChange, chartSvg: chartSvg,
    tipAt: tipAt, recordTable: recordTable, engineRows: engineRows, engineTable: engineTable, sourcesHtml: sourcesHtml, mount: mount };
});
