/* jh-brain-check2.js 1.0.0: round 2 of the brain check page (brain-check.html), over justhodl-brain-check 2.0.0.
 *
 * Khalid, 2026-12-21: "My brain has thousands and thousands of wisdom. Gathered from famous invetors. Its a lot more
 * than 36. You have to read the context and understand where to apply it". Every brain note and TradingView note was
 * read in context; the distinct ideas were placed where they fit, and each one with a market-level condition was
 * tested on history since 1996 like round 1, plus two luck checks. This module draws:
 *   - what was read and where it went (coverage),
 *   - every tested idea from the whole brain (held up first, strongest first; S&P 500 ideas pinned first in a tie),
 *   - what each Final decisions topic can take from the brain,
 *   - the ideas placed without a history test (buy checklist, sell rules, risk checks, weightings, discipline).
 * Ideas are in our own words; the notes stay private. Charts load from data/brain-check/charts.json on demand.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHBrainCheck2 = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var BASE = 'https://justhodl-dashboard-live.s3.amazonaws.com/data/';
  var DOC_URL = BASE + 'brain-check.json', CHARTS_URL = BASE + 'brain-check/charts.json';
  var VERDICT = {
    held: { t: 'Held up', c: 'good', s: 'right way and big enough in 1996-2009 and in 2010-2025, beat 9 in 10 random shifts, and still held with its thresholds a quarter looser and tighter' },
    held_thin: { t: 'Held, short record', c: 'good', s: 'right way on the whole record (too short to split in two), passed both luck checks' },
    chance: { t: 'Could be chance', c: 'mid', s: 'looked right on history but failed a luck check (random shifts or looser/tighter thresholds)' },
    partly: { t: 'Partly', c: 'mid', s: 'right in one era, not the other' },
    failed: { t: 'Did not hold', c: 'bad', s: 'wrong way, or too small to matter' },
    too_few: { t: 'Too few events', c: 'dim', s: 'fewer than 4 separate events since 1996' },
    no_data: { t: 'No free data', c: 'dim', s: 'a series it needs could not be read' },
    error: { t: 'Not run', c: 'dim', s: 'the test could not run' }
  };
  var PLACES = [
    ['checklist', 'Buy checklist and sell rules', 'conditions to require before buying, or reasons to sell'],
    ['risk_check', 'Risk checks', 'warning signs to watch, without a monthly history test yet'],
    ['weighting', 'Which signals matter more', 'what leads what, and which signals to weigh first'],
    ['behavior', 'Discipline', 'how to act: sizing, patience, survival first'],
    ['tested_rule', 'Waiting for data', 'testable ideas whose data the system does not have for free yet']
  ];
  var TOPIC_ORDER = ['US stocks', 'Nasdaq 100', 'Developed ex-US stocks', 'Emerging market stocks', 'Long Treasuries', 'Gold',
    'Oil', 'Copper', 'Bitcoin', 'Growth', 'Credit', 'Rates', 'Dollar', 'Other'];

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function fmtInt(v) { return isNum(v) ? Math.round(v).toLocaleString('en-US') : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function num(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) : '–'; }
  function chip(v) { var x = VERDICT[v] || VERDICT.no_data; return '<span class="bc-chip bc-' + x.c + '" title="' + esc(x.s) + '">' + esc(x.t) + '</span>'; }
  function diffText(v, u) { return !isNum(v) ? '–' : u === 'share' ? num(v, 0) + ' pts' : u === 'pts' ? num(v, 2) + ' pts' : num(v, 1) + ' pts'; }
  function unitText(v, u) { return !isNum(v) ? '–' : u === 'share' ? Math.abs(v).toFixed(0) + '%' : u === 'pts' ? num(v, 2) : num(v, 1) + '%'; }

  function claim(r) {
    var w = r.dir < 0, t = r.target;
    var asset = (r.target_name || '').split(',')[0];
    if (/_dd(6|12)$/.test(t)) return (w ? 'deeper falls in ' : 'shallower falls in ') + asset + ' within ' + (/6$/.test(t) ? '6' : '12') + ' months';
    if (t === 'rec12' || t === 'rec18') return 'a recession starting within ' + t.slice(3) + ' months, ' + (w ? 'less' : 'more') + ' often';
    if (t === 'unrate_12m') return 'unemployment ' + (w ? 'falling' : 'rising') + ' over the next 12 months';
    if (t === 'hy_chg6') return 'high-yield spreads ' + (w ? 'narrowing' : 'widening') + ' over the next 6 months';
    if (t === 'dgs10_chg6') return 'the 10-year yield ' + (w ? 'falling' : 'rising') + ' over the next 6 months';
    if (t === 'spx_vs_eem_6m') return 'the S&P 500 ' + (w ? 'trailing' : 'beating') + ' emerging market stocks over the next 6 months';
    var h = (r.target_name || '').split(', next ')[1] || '';
    return (w ? 'weaker ' : 'stronger ') + asset + (h ? ' over the next ' + h : '');
  }
  function half(h, r) {
    if (!h || !isNum(h.fire_mean)) return '<span class="tt-dim">' + (h && h.events != null ? h.events + ' events' : 'no data') + '</span>';
    var good = (h.diff || 0) * r.dir > 0;
    return '<span class="' + (good ? 'tt-good' : 'tt-bad') + '">' + diffText(h.diff, r.target_unit) + '</span> <span class="tt-dim">(' +
      unitText(h.fire_mean, r.target_unit) + ' vs ' + unitText(h.base_mean, r.target_unit) + ', ' + h.events + ' ev)</span>';
  }
  function luck(r) {
    if (r.p_shift == null) return '<span class="tt-dim">–</span>';
    var rob = (r.robust || []).map(function (x) { return x.verdict === 'held' || x.verdict === 'held_thin'; });
    var robTxt = !rob.length ? 'no threshold' : rob.every(Boolean) ? 'holds ±25%' : 'breaks ±25%';
    return '<span class="' + (r.p_shift <= 0.1 ? 'tt-good' : r.p_shift <= 0.2 ? 'tt-dim' : 'tt-bad') + '">' + Math.round(r.p_shift * 100) + '% of shifts</span> <span class="tt-dim">· ' + robTxt + '</span>';
  }
  function spxFirst(a, b) { return (b.target.indexOf('spx') === 0) - (a.target.indexOf('spx') === 0); }

  function coverage(doc) {
    var c = doc.review2 || {}, n = doc.counts2 || {}, p = c.placed || {};
    if (!c.distinct_ideas) return '<p class="ws-note">Round 2 has not been published yet.</p>';
    var aside = c.set_aside_while_reading || {}, before = c.set_aside_before_reading || {};
    var tile = function (l, v, s) { return '<div class="ws-tile"><div class="ws-tl">' + esc(l) + '</div><div class="ws-tv">' + v + '</div><div class="ws-ts">' + s + '</div></div>'; };
    var held = (n.held || 0) + (n.held_thin || 0);
    return '<div class="ws-tiles" id="bc2-cov">' +
      tile('Notes read in context', fmtInt(c.read_in_context), fmtInt(c.brain_notes) + ' brain notes and ' + fmtInt(c.tradingview_notes) + ' TradingView notes (' + fmtInt(c.tradingview_also_in_brain) + ' of them also in the brain); ' +
        fmtInt((before.code || 0) + (before.app_setup_text || 0) + (before.one_placeholder_note_repeated || 0) + (before.exact_repeats || 0)) + ' code, app setup text and exact repeats set aside first') +
      tile('Distinct ideas', fmtInt(c.distinct_ideas), fmtInt(c.ideas_found) + ' ideas found, merged where they say the same thing; ' + fmtInt((aside.chat_or_setup_text || 0) + (aside.code || 0)) + ' notes were chat or setup text, ' +
        fmtInt(aside.company_profile) + ' company profiles, ' + fmtInt((aside.fact_without_rule || 0) + (aside.too_vague || 0)) + ' facts with no rule') +
      tile('Tested on history', fmtInt(c.with_history_test), 'ideas with a market-level condition, tested on 1996-2009 and 2010-2025 with the notes\' own thresholds') +
      tile('Held up', '<span class="tt-good">' + held + '</span> <span class="tt-of">of ' + fmtInt(c.with_history_test) + '</span>', (n.held || 0) + ' in both eras, ' + (n.held_thin || 0) + ' on a short record; ' + (n.chance || 0) + ' more looked right but could be chance') +
      tile('Placed without a test', fmtInt(placedUntested(doc)),
        'buy checklist, sell rules, risk checks, weightings and discipline below; ' + fmtInt((p.context || 0) + (p.watchlist_note || 0)) + ' explanations and single-ticker views stay private') +
      '</div>';
  }
  function placedUntested(doc) {
    var w = doc.wisdom || {}, t = 0;
    Object.keys(w).forEach(function (k) { t += (w[k] || []).length; });
    return t;
  }

  function board(doc, filter) {
    var rows = (doc.rules2 || []).slice();
    var ord = {}; (doc.verdict_order2 || []).forEach(function (v, i) { ord[v] = i; });
    rows.sort(function (a, b) { return (ord[a.verdict] - ord[b.verdict]) || ((b.strength || 0) - (a.strength || 0)) || spxFirst(a, b); });
    if (filter && filter !== 'all') rows = rows.filter(function (r) { return filter === 'good' ? (r.verdict === 'held' || r.verdict === 'held_thin') : filter === 'on' ? r.on_now : r.theme === filter; });
    var h = '<table class="ws-table" id="bc2-table"><thead><tr><th class="l">Idea (our words)</th><th class="l">What it says comes next</th><th>Verdict</th><th>1996-2009</th><th>2010-2025</th><th>Luck check</th><th>Now</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      var on = r.on_now ? '<span class="bc-chip bc-mid">on</span>' : '<span class="tt-dim">off</span>';
      h += '<tr' + (r.on_now ? ' class="bc-on"' : '') + '><td class="l bc-idea"><button type="button" class="tt-name" data-bc2-open="' + esc(r.key) + '">' + esc(r.idea) + '</button>' +
        (r.investor ? ' <span class="tt-dim">(' + esc(r.investor) + ')</span>' : '') + '<div class="ws-ids">' + esc(r.theme) + ' · ' + fmtInt(r.stated) + ' notes · test: ' + esc(r.expr) + '</div></td>' +
        '<td class="l bc-idea">' + esc(claim(r)) + '</td><td>' + chip(r.verdict) + '</td><td>' + half((r.halves || [])[0], r) + '</td><td>' + half((r.halves || [])[1], r) + '</td><td>' + luck(r) + '</td><td>' + on + '</td></tr>';
    });
    return h + '</tbody></table>';
  }

  function topics(doc) {
    var bt = doc.by_topic || {};
    var keys = Object.keys(bt).sort(function (a, b) { return TOPIC_ORDER.indexOf(a) - TOPIC_ORDER.indexOf(b); });
    if (!keys.length) return '<p class="ws-note">No idea has held up yet.</p>';
    var h = '<table class="ws-table" id="bc2-topics"><thead><tr><th class="l">Final decisions topic</th><th class="l">Ideas from the brain that held up</th><th>On now</th><th class="l">Leaning now</th></tr></thead><tbody>';
    keys.forEach(function (k) {
      var xs = bt[k] || [], on = xs.filter(function (x) { return x.on_now; });
      var up = on.filter(function (x) { return x.dir > 0 && !/_dd|rec|unrate|hy_chg/.test(x.target); }).length;
      var dn = on.length - up;
      var lean = !on.length ? '<span class="tt-dim">none switched on</span>' : up > dn ? '<span class="tt-good">supportive</span>' : dn > up ? '<span class="tt-bad">warning</span>' : '<span class="tt-dim">mixed</span>';
      h += '<tr><td class="l">' + esc(k) + '</td><td class="l bc-idea">' + xs.map(function (x) { return esc(x.idea) + (x.on_now ? ' <span class="bc-chip bc-mid">on</span>' : ''); }).join('<br>') + '</td><td>' + on.length + ' of ' + xs.length + '</td><td class="l">' + lean + '</td></tr>';
    });
    return h + '</tbody></table>';
  }

  function wisdom(doc) {
    var w = doc.wisdom || {}, h = '';
    PLACES.forEach(function (p) {
      var xs = (w[p[0]] || []).slice().sort(function (a, b) { return (b.stated || 0) - (a.stated || 0); });
      if (!xs.length) return;
      h += '<details class="ws-fine bc2-place" data-bc2-place="' + p[0] + '"' + (p[0] === 'checklist' ? ' open' : '') + '><summary><b>' + esc(p[1]) + '</b> · ' + xs.length + ' · ' + esc(p[2]) + '</summary><ul>';
      xs.forEach(function (x) {
        h += '<li>' + esc(x.idea) + (x.investor ? ' <span class="tt-dim">(' + esc(x.investor) + ')</span>' : '') +
          ' <span class="ws-ids">' + esc((x.engines || []).join(', ')) + (x.needs ? ' · needs: ' + esc(x.needs) : '') + '</span></li>';
      });
      h += '</ul></details>';
    });
    return h || '<p class="ws-note">Nothing placed yet.</p>';
  }

  function filters(doc) {
    var th = {}; (doc.rules2 || []).forEach(function (r) { th[r.theme] = (th[r.theme] || 0) + 1; });
    var b = function (k, t) { return '<button type="button" class="ws-btn" data-bc2-f="' + esc(k) + '" aria-pressed="' + (k === 'good' ? 'true' : 'false') + '">' + esc(t) + '</button>'; };
    return b('good', 'Held up') + b('on', 'On now') + b('all', 'All ' + (doc.rules2 || []).length) +
      Object.keys(th).sort().map(function (k) { return b(k, k + ' ' + th[k]); }).join('');
  }

  function mount(win) {
    var d = win.document, host = d.getElementById('bc2-board');
    if (!host) return;
    var state = { doc: null, charts: null, f: 'good' };
    var draw = function () {
      host.innerHTML = board(state.doc, state.f);
      d.getElementById('bc2-filters').querySelectorAll('[data-bc2-f]').forEach(function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-bc2-f') === state.f)); });
    };
    win.fetch(DOC_URL, { cache: 'no-cache' }).then(function (r) { return r.json(); }).then(function (doc) {
      state.doc = doc;
      d.getElementById('bc2-coverage').innerHTML = coverage(doc);
      d.getElementById('bc2-filters').innerHTML = filters(doc);
      d.getElementById('bc2-topics-host').innerHTML = topics(doc);
      d.getElementById('bc2-wisdom').innerHTML = wisdom(doc);
      draw();
      host.setAttribute('data-bc2-ready', '1');
      d.getElementById('bc2-filters').addEventListener('click', function (e) {
        var b = e.target.closest('[data-bc2-f]'); if (!b) return; state.f = b.getAttribute('data-bc2-f'); draw();
      });
      host.addEventListener('click', function (e) {
        var b = e.target.closest('[data-bc2-open]'); if (!b) return;
        var r = (doc.rules2 || []).filter(function (x) { return x.key === b.getAttribute('data-bc2-open'); })[0];
        var box = d.getElementById('bc2-detail');
        var show = function () {
          var c = (state.charts || {})[r.key];
          var B = win.JHBrainCheck;
          box.hidden = false;
          box.innerHTML = '<div class="ws-chartwrap"><div class="ws-h4">' + esc(r.idea) + '</div><p class="ws-note">Says: ' + esc(claim(r)) + '. ' + chip(r.verdict) + ' Test: <code>' + esc(r.expr) + '</code></p>' +
            (c && B ? B.chart(doc, Object.assign({}, r, { chart: c }), '1996-01') : '<p class="ws-note">No chart: the idea did not come close to holding up, so its history is not kept.</p>') + '</div>';
          box.scrollIntoView({ block: 'nearest' });
        };
        if (state.charts) show();
        else win.fetch(CHARTS_URL, { cache: 'no-cache' }).then(function (x) { return x.json(); }).then(function (j) { state.charts = j.charts || {}; show(); }).catch(function () { state.charts = {}; show(); });
      });
    }).catch(function () { host.innerHTML = '<p class="ws-note">The brain check document could not be read just now.</p>'; });
  }

  return { VERSION: VERSION, mount: mount, coverage: coverage, board: board, topics: topics, wisdom: wisdom, claim: claim, filters: filters };
});
