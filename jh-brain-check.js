/* jh-brain-check.js 1.0.0: the brain check page (brain-check.html) over justhodl-brain-check's data/brain-check.json.
 *
 * Khalid, 2026-12-12: use the brain notes to improve the system, after reading them and checking them "against history
 * before implementing". Each recurring market idea from the notes is a rule here, tested on 1996-2009 and 2010-2025
 * separately. The page shows which ideas held up, which failed, which are firing now, and how many new notes wait for
 * the next review. The S&P 500 sits on top; ideas that held up come first, strongest first.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHBrainCheck = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var DOC_URL = 'https://justhodl-dashboard-live.s3.amazonaws.com/data/brain-check.json';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var C = { good: '#5cc8a8', bad: '#e07a6a', mid: '#d9a14a', line: '#e8e2d4', spx: '#8fb3e8', dim: '#8a836f', grid: '#2B2820',
    rec: 'rgba(138,131,111,0.16)', on: 'rgba(240,180,41,0.22)', acc: '#F0B429' };
  var VERDICT = {
    held: { t: 'Held up', c: 'good', s: 'right way and big enough in both 1996-2009 and 2010-2025' },
    held_thin: { t: 'Held, short record', c: 'good', s: 'right way on the whole record, too short to split in two' },
    partly: { t: 'Partly', c: 'mid', s: 'right in one era, not the other' },
    failed: { t: 'Did not hold', c: 'bad', s: 'wrong way, or too small to matter' },
    too_few: { t: 'Too few events', c: 'dim', s: 'fewer than 4 separate events since 1996' },
    no_data: { t: 'No free data', c: 'dim', s: 'the history could not be read today' }
  };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function label(m) { return m ? MONTHS[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4) : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function num(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) : '–'; }
  function unitText(v, u) {
    if (!isNum(v)) return '–';
    if (u === 'share') return Math.abs(v).toFixed(0) + '%';
    if (u === 'pts') return num(v, 2) + ' pts';
    return num(v, 1) + '%';
  }
  function diffText(v, u) {
    if (!isNum(v)) return '–';
    if (u === 'share') return num(v, 0) + ' pts';
    if (u === 'pts') return num(v, 2) + ' pts';
    return num(v, 1) + ' pts';
  }
  function chip(v) { var x = VERDICT[v] || VERDICT.no_data; return '<span class="bc-chip bc-' + x.c + '" title="' + esc(x.s) + '">' + esc(x.t) + '</span>'; }
  function claimText(r) {
    var worse = r.dir < 0;
    var name = /^S&P/.test(r.target_name) ? r.target_name : r.target_name.charAt(0).toLowerCase() + r.target_name.slice(1);
    if (r.target_unit === 'share') return name.replace(/^recession/, 'a recession') + (worse ? ', less often' : ', more often');
    if (r.target === 'spx_dd12') return 'deeper falls in the S&P 500 within 12 months';
    if (r.target === 'unrate_12m') return 'unemployment rising over the next 12 months';
    if (r.target === 'spx_vs_eem_6m') return 'the S&P 500 beating emerging market stocks over the next 6 months';
    return (worse ? 'weaker ' : 'stronger ') + name.replace(/, next/, ' over the next');
  }

  function half(h, r) {
    if (!h || !isNum(h.fire_mean)) return '<span class="tt-dim">' + (h && h.events != null ? h.events + ' events' : 'no data') + '</span>';
    var good = (h.diff || 0) * r.dir > 0;
    return '<span class="' + (good ? 'tt-good' : 'tt-bad') + '">' + diffText(h.diff, r.target_unit) + '</span>' +
      ' <span class="tt-dim">(' + unitText(h.fire_mean, r.target_unit) + ' vs ' + unitText(h.base_mean, r.target_unit) + ', ' + h.events + ' ev)</span>';
  }

  function tiles(doc) {
    var c = doc.counts || {}, s = doc.spx || {}, it = doc.intake || {};
    var t = [];
    t.push(['S&P 500', isNum(s.level) ? s.level.toLocaleString('en-US', { maximumFractionDigits: 0 }) : '–',
      (isNum(s.yoy) ? num(s.yoy, 1) + '% from a year earlier' : '') + ' · month-end ' + label(s.month)]);
    t.push(['Held up', String((c.held || 0) + (c.held_thin || 0)), (c.held || 0) + ' in both eras, ' + (c.held_thin || 0) + ' on a shorter record']);
    t.push(['Partly', String(c.partly || 0), 'right in one era only']);
    t.push(['Did not hold', String(c.failed || 0), (c.too_few || 0) + ' more had too few events to judge']);
    t.push(['Firing now', String((doc.firing_now || []).length), 'ideas that held up at least partly and are switched on']);
    t.push(['New notes', it.ok ? String(it.new_since_review || 0) : '–', it.ok ? 'added since the review of ' + (doc.reviewed || {}).date + ', waiting for the next one' : 'brain store not read today']);
    return t.map(function (x) { return '<div class="ws-tile"><div class="ws-tl">' + esc(x[0]) + '</div><div class="ws-tv">' + esc(x[1]) + '</div><div class="ws-ts">' + esc(x[2]) + '</div></div>'; }).join('');
  }

  function firing(doc) {
    var f = (doc.rules || []).filter(function (r) { return r.on_now; });
    if (!f.length) return '<p class="ws-note">None of the tested ideas is switched on in the latest month.</p>';
    f.sort(function (a, b) { return (a.target.indexOf('spx') === 0 ? 0 : 1) - (b.target.indexOf('spx') === 0 ? 0 : 1); });
    return '<table class="ws-table"><thead><tr><th class="l">Idea switched on now</th><th class="l">Record</th><th class="l">It points to</th><th>Since</th><th>Reading</th></tr></thead><tbody>' +
      f.map(function (r) {
        return '<tr><td class="l bc-idea"><button type="button" class="tt-name" data-bc-open="' + esc(r.key) + '">' + esc(r.idea) + '</button></td><td class="l">' + chip(r.verdict) + '</td><td class="l bc-idea">' + esc(claimText(r)) + '</td><td>' + label((r.onsets || []).slice(-1)[0]) + '</td><td>' + esc(fmtMeasure(r.measure_now, r.unit)) + '</td></tr>';
      }).join('') + '</tbody></table>';
  }

  function fmtMeasure(v, u) {
    if (!isNum(v)) return '–';
    if (u === 'on/off') return v > 0.5 ? 'on' : 'off';
    if (u === 'level') return v.toFixed(1);
    if (/^%/.test(u || '')) return num(v, 1) + '%';
    return num(v, 2) + ' pts';
  }

  function board(doc, theme) {
    var s = doc.spx || {};
    var rows = (doc.rules || []).filter(function (r) { return theme === 'all' || r.theme === theme || (theme === 'now' && r.on_now); });
    var head = '<tr class="tt-pin"><td class="l"><b>S&amp;P 500</b></td><td class="l">' + (isNum(s.level) ? s.level.toLocaleString('en-US', { maximumFractionDigits: 0 }) : '') + '</td><td class="l bc-idea">the market every idea is measured against</td><td colspan="2">' + (isNum(s.yoy) ? num(s.yoy, 1) + '% from a year earlier' : '') + '</td><td></td><td>' + label(s.month) + '</td></tr>';
    return '<table class="ws-table"><thead><tr><th class="l">Idea from the notes, in our words</th><th class="l">Record</th><th class="l">It points to</th><th>1996 to 2009: when on vs other months</th><th>2010 to 2025</th><th>Events</th><th>Now</th></tr></thead><tbody>' + head +
      rows.map(function (r) {
        var h = r.halves || [];
        return '<tr' + (r.on_now ? ' class="bc-on"' : '') + '><td class="l bc-idea"><button type="button" class="tt-name" data-bc-open="' + esc(r.key) + '">' + esc(r.idea) + '</button><div class="ws-ids">' + esc(r.theme) + (r.first ? ' · data from ' + label(r.first) : '') + '</div></td><td class="l">' + chip(r.verdict) + '</td><td class="l bc-idea">' + esc(claimText(r)) + '</td><td>' + half(h[0], r) + '</td><td>' + half(h[1], r) + '</td><td>' + (r.events != null ? r.events : '–') + '</td><td>' + (r.on_now ? '<b class="tt-good">on</b>' : '<span class="tt-dim">off</span>') + '</td></tr>';
      }).join('') + '</tbody></table>';
  }

  function chart(doc, r, from) {
    var pts = (r.chart || []).filter(function (p) { return p[0] >= from; });
    var spx = (doc.spx_chart || []).filter(function (p) { return p[0] >= from; });
    if (pts.length < 6) return '<p class="ws-note">Not enough history to draw.</p>';
    var W = 1100, H = 300, H2 = 140, L = 56, R = 16, T = 14;
    var months = []; var m0 = pts[0][0], m1 = pts[pts.length - 1][0];
    if (spx.length && spx[spx.length - 1][0] > m1) m1 = spx[spx.length - 1][0];
    var idx = function (m) { return (+m.slice(0, 4) - +m0.slice(0, 4)) * 12 + (+m.slice(5, 7) - +m0.slice(5, 7)); };
    var n = Math.max(1, idx(m1));
    var x = function (m) { return L + (W - L - R) * idx(m) / n; };
    var vals = pts.map(function (p) { return p[1]; }).filter(isNum);
    if (isNum(r.line)) vals.push(r.line);
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    if (hi === lo) { hi += 1; lo -= 1; }
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    var y = function (v) { return T + (H - T - 24) * (1 - (v - lo) / (hi - lo)); };
    var s = '<svg class="tt-chart" viewBox="0 0 ' + W + ' ' + (H + H2) + '" role="img" aria-label="' + esc(r.idea) + ' since ' + label(m0) + '">';
    var recs = (doc.recessions || []).filter(function (m) { return m >= m0; });
    recs.forEach(function (m) { s += '<rect x="' + x(m).toFixed(1) + '" y="' + T + '" width="' + Math.max(1, (W - L - R) / n).toFixed(1) + '" height="' + (H + H2 - T - 24) + '" fill="' + C.rec + '"/>'; });
    pts.forEach(function (p) { if (p[2]) s += '<rect x="' + x(p[0]).toFixed(1) + '" y="' + T + '" width="' + Math.max(1, (W - L - R) / n).toFixed(1) + '" height="' + (H - T - 24) + '" fill="' + C.on + '"/>'; });
    for (var k = 0; k <= 4; k++) {
      var v = lo + (hi - lo) * k / 4;
      s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(v).toFixed(1) + '" y2="' + y(v).toFixed(1) + '" stroke="' + C.grid + '"/><text class="tt-ax" x="' + (L - 6) + '" y="' + (y(v) + 4).toFixed(1) + '" text-anchor="end">' + (Math.abs(hi - lo) < 5 ? v.toFixed(2) : v.toFixed(0)) + '</text>';
    }
    if (isNum(r.line)) s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(r.line).toFixed(1) + '" y2="' + y(r.line).toFixed(1) + '" stroke="' + C.acc + '" stroke-dasharray="5 4"/>';
    var d = ''; pts.forEach(function (p, i) { if (isNum(p[1])) d += (d ? 'L' : 'M') + x(p[0]).toFixed(1) + ' ' + y(p[1]).toFixed(1); });
    s += '<path d="' + d + '" fill="none" stroke="' + C.line + '" stroke-width="1.6"/>';
    // the S&P 500's change from a year earlier, as bars under the measure
    var map = {}; (doc.spx_chart || []).forEach(function (p) { map[p[0]] = p[1]; });
    var yy = spx.map(function (p) { var mm = (+p[0].slice(0, 4) - 1) + p[0].slice(4); return [p[0], isNum(map[mm]) ? (p[1] / map[mm] - 1) * 100 : null]; }).filter(function (p) { return isNum(p[1]); });
    if (yy.length) {
      var ylo = Math.min(-40, Math.min.apply(null, yy.map(function (p) { return p[1]; }))), yhi = Math.max(40, Math.max.apply(null, yy.map(function (p) { return p[1]; })));
      var top = H + 6, bot = H + H2 - 24;
      var y2 = function (v) { return top + (bot - top) * (1 - (v - ylo) / (yhi - ylo)); };
      var bw = Math.max(1, (W - L - R) / n - 0.3);
      yy.forEach(function (p) { s += '<rect x="' + x(p[0]).toFixed(1) + '" y="' + Math.min(y2(0), y2(p[1])).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.abs(y2(p[1]) - y2(0)).toFixed(1) + '" fill="' + (p[1] >= 0 ? C.good : C.bad) + '" opacity="0.8"/>'; });
      s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y2(0).toFixed(1) + '" y2="' + y2(0).toFixed(1) + '" stroke="' + C.grid + '"/>';
      s += '<text class="tt-ax" x="' + (L - 6) + '" y="' + (y2(0) + 4).toFixed(1) + '" text-anchor="end">0%</text><text class="tt-ax" x="' + (L + 4) + '" y="' + (top + 12) + '">S&amp;P 500, change from a year earlier</text>';
    }
    for (var yr = +m0.slice(0, 4) + 1; yr <= +m1.slice(0, 4); yr++) {
      if ((yr % (n > 240 ? 4 : n > 120 ? 2 : 1))) continue;
      s += '<text class="tt-ax" x="' + x(yr + '-01').toFixed(1) + '" y="' + (H + H2 - 6) + '" text-anchor="middle">' + yr + '</text>';
    }
    return s + '</svg>';
  }

  function detail(doc, r, from) {
    var h = r.halves || [], f = r.full || {};
    var v = VERDICT[r.verdict] || VERDICT.no_data;
    var out = '<div class="ws-verdict"><div class="ws-tl">' + esc(r.theme) + '</div><div class="ws-vv">' + esc(r.idea) + '</div><div class="ws-ts">' + chip(r.verdict) + ' ' + esc(v.s) + '. It points to ' + esc(claimText(r)) + '. ' +
      (isNum(f.fire_mean) ? 'Over the whole record, months when it was on saw ' + unitText(f.fire_mean, r.target_unit) + ' against ' + unitText(f.base_mean, r.target_unit) + ' in other months (' + (r.events || 0) + ' separate events). ' : '') +
      (r.lag ? 'Read ' + r.lag + ' month' + (r.lag > 1 ? 's' : '') + ' late, when the figure was out. ' : '') +
      (r.window ? 'Counts the first ' + r.window + ' months after it switches on. ' : '') + '</div></div>';
    out += '<div class="ws-legend"><span><i style="background:' + C.line + '"></i>' + esc(r.unit || 'measure') + '</span>' + (isNum(r.line) ? '<span><i style="background:' + C.acc + '"></i>trigger</span>' : '') + '<span><i style="background:' + C.on + ';height:10px"></i>switched on</span><span><i style="background:' + C.rec + ';height:10px"></i>US recession</span></div>';
    out += chart(doc, r, from);
    if ((r.onsets || []).length) out += '<p class="ws-fine">Latest times it switched on: ' + r.onsets.slice(-8).map(label).join(', ') + '.</p>';
    return out;
  }

  function intake(doc) {
    var it = doc.intake || {}, rv = doc.reviewed || {};
    var p = '<p class="ws-note">The notes were read in full on ' + esc(rv.date) + ': ' + (rv.notes || 0).toLocaleString('en-US') + ' notes, ' + (rv.market_notes || 0).toLocaleString('en-US') + ' of them about markets, newest from ' + esc(rv.newest_note) + '. Their recurring ideas became the rules above. The notes stay private; only counts show here.</p>';
    if (!it.ok) return p + '<p class="ws-note">The brain store could not be read today, so new notes are not counted.</p>';
    p += '<div class="ws-tiles"><div class="ws-tile"><div class="ws-tl">Notes in the brain now</div><div class="ws-tv">' + (it.notes_now || 0).toLocaleString('en-US') + '</div><div class="ws-ts">newest from ' + esc(it.newest_note || '–') + '</div></div>' +
      '<div class="ws-tile"><div class="ws-tl">Added since the review</div><div class="ws-tv">' + (it.new_since_review || 0) + '</div><div class="ws-ts">' + (it.new_since_last_run || 0) + ' since yesterday\'s check</div></div></div>';
    var th = it.tested_themes || {}, un = it.untested_topics || {};
    var rows = Object.keys(th).map(function (k) { return [k, th[k], 'tested']; }).concat(Object.keys(un).map(function (k) { return [k, un[k], 'not tested yet']; }));
    if (rows.length) p += '<div class="ws-scroll" style="margin-top:10px"><table class="ws-table"><thead><tr><th class="l">Theme the new notes touch</th><th>New notes</th><th class="l">Status</th></tr></thead><tbody>' + rows.map(function (x) { return '<tr><td class="l">' + esc(x[0]) + '</td><td>' + x[1] + '</td><td class="l ' + (x[2] === 'tested' ? 'tt-good' : 'tt-dim') + '">' + x[2] + '</td></tr>'; }).join('') + '</tbody></table></div>';
    return p + '<p class="ws-fine">' + esc(it.how || '') + '</p>';
  }

  function mount(win) {
    var doc0 = win.document, $ = function (id) { return doc0.getElementById(id); };
    var state = { theme: 'all', open: null, from: '1996-01' };
    fetch(DOC_URL + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { return r.json(); }).then(function (doc) {
      var themes = ['all', 'now'];
      (doc.rules || []).forEach(function (r) { if (themes.indexOf(r.theme) < 0) themes.push(r.theme); });
      $('bc-status').innerHTML = '<b>' + ((doc.counts || {}).held || 0) + '</b> ideas held up in both eras, <b>' + ((doc.counts || {}).held_thin || 0) + '</b> on a shorter record, <b>' + ((doc.counts || {}).partly || 0) + '</b> partly, <b>' + ((doc.counts || {}).failed || 0) + '</b> did not hold. Checked ' + esc(String(doc.generated || '').slice(0, 10)) + ' over ' + doc.series_read + ' free monthly series.' + ((doc.missing || []).length ? ' <span class="ws-warn">' + doc.missing.length + ' series could not be read today.</span>' : '');
      $('bc-tiles').innerHTML = tiles(doc);
      $('bc-firing').innerHTML = firing(doc);
      $('bc-themes').innerHTML = themes.map(function (t) { return '<button type="button" class="ws-btn" data-bc-theme="' + esc(t) + '" aria-pressed="' + (t === 'all') + '">' + esc(t === 'all' ? 'All' : t === 'now' ? 'On now' : t) + '</button>'; }).join('');
      var draw = function () {
        $('bc-board').innerHTML = board(doc, state.theme);
        var r = (doc.rules || []).filter(function (x) { return x.key === state.open; })[0];
        $('bc-detail').hidden = !r;
        if (r) $('bc-detail').innerHTML = '<div class="ws-spans">' + [['1996-01', 'Since 1996'], ['2006-01', '20 years'], ['2016-01', '10 years']].map(function (b) { return '<button type="button" class="ws-btn" data-bc-from="' + b[0] + '" aria-pressed="' + (state.from === b[0]) + '">' + b[1] + '</button>'; }).join('') + '<button type="button" class="ws-btn" data-bc-close="1">Close</button></div><div class="ws-chartwrap">' + detail(doc, r, state.from) + '</div>';
      };
      draw();
      $('bc-intake').innerHTML = intake(doc);
      $('bc-method').innerHTML = '<p class="ws-note" style="white-space:pre-line">' + esc(doc.method || '') + '</p>';
      $('bc-sources').innerHTML = '<p class="ws-note">' + esc(doc.source || '') + '. US recessions: NBER dates via FRED (USREC).</p>';
      doc0.addEventListener('click', function (e) {
        var b = e.target.closest && e.target.closest('[data-bc-open],[data-bc-theme],[data-bc-from],[data-bc-close]');
        if (!b) return;
        if (b.dataset.bcOpen) { state.open = b.dataset.bcOpen; draw(); $('bc-detail').scrollIntoView({ behavior: 'smooth', block: 'start' }); }
        else if (b.dataset.bcTheme) { state.theme = b.dataset.bcTheme; [].forEach.call(doc0.querySelectorAll('[data-bc-theme]'), function (x) { x.setAttribute('aria-pressed', String(x === b)); }); draw(); }
        else if (b.dataset.bcFrom) { state.from = b.dataset.bcFrom; draw(); }
        else if (b.dataset.bcClose) { state.open = null; draw(); }
      });
      win.__jhBrainCheck = { version: VERSION, rules: (doc.rules || []).length };
    }).catch(function (e) { $('bc-status').innerHTML = '<span class="ws-warn">The brain check document could not be read (' + esc(e && e.message) + ').</span>'; });
  }

  return { VERSION: VERSION, mount: mount, claimText: claimText, chart: chart, board: board };
});
