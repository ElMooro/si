/* Alarm board page (Khalid, 2026-12-13): Treasury auctions, liquidity, black swan and stress.
   Reads data/alarm-board.json (today) and data/alarm-board-history.json (every Friday since 1996), both written daily
   by the justhodl-alarm-board engine. Each block flashes red from WATCH up, says why against past crises, lists its
   parts with how each read in the crises people remember, and draws its score every week since 1996 with the crisis
   episodes shaded. Nothing is worked out here beyond drawing. */
(function () {
  'use strict';
  var BASE = 'https://justhodl-dashboard-live.s3.amazonaws.com/';
  var ORDER = ['auctions', 'liquidity', 'black_swan', 'stress'];
  var BANDS = ['CALM', 'WATCH', 'ELEVATED', 'STRESSED', 'CRISIS'];
  var COLORS = ['#22c55e', '#facc15', '#fb923c', '#ff4d4d', '#ff1f1f'];
  var SHOW_EP = ['lehman2008', 'mar2020', 'gilt2022', 'mar2023'];
  var SHORT = { ltcm1998: 'LTCM 1998', sep2001: 'Sep 2001', aug2007: 'Aug 2007', bear2008: 'Bear 2008', lehman2008: 'Lehman 2008', aug2011: 'Aug 2011',
    taper2013: 'Taper 2013', repo2019: 'Repo 2019', mar2020: 'Mar 2020', gilt2022: 'Gilt 2022', mar2023: 'Banks 2023', aug2024: 'Yen 2024', apr2025: 'Tariffs 2025' };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function num(v) { return typeof v === 'number' && isFinite(v) ? v : null; }
  function lvl(x) { var l = num(x && x.level); if (l == null) { var i = BANDS.indexOf(String(x && x.band || '').toUpperCase()); l = i < 0 ? 0 : i; } return Math.max(0, Math.min(4, Math.round(l))); }
  function fmt(v, unit, places) {
    v = num(v); if (v == null) return '–';
    var p = typeof places === 'number' ? places : 2, t = v.toFixed(p), u = unit || '';
    if (u === '%') return t + '%';
    if (u === '%chg') return (v > 0 ? '+' : '') + t + '%';
    if (u === 'pp' || u === 'pt') return (v > 0 ? '+' : '') + t + ' pt';
    if (u === 'x') return t + 'x';
    if (u.charAt(0) === '$') return (v < 0 ? '-$' : '$') + Math.abs(v).toFixed(p) + u.slice(1);
    return u ? t + ' ' + u : t;
  }
  function get(path) {
    return fetch(BASE + path + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
  }
  function badge(l) { return '<span class="ab-band ab-l' + l + (l ? ' ab-flash ab-f' + l : '') + '">' + BANDS[l] + '</span>'; }

  // Weekly block score since 1996 with crisis episodes shaded and the WATCH, ELEVATED and STRESSED lines.
  function chart(hist, bid, title) {
    var b = hist && hist.blocks && hist.blocks[bid];
    var weeks = (hist && hist.weeks) || [];
    var key = bid === 'black_swan' && b && Array.isArray(b.signs_on) ? 'signs_on' : 'score';
    var ys = b && Array.isArray(b[key]) ? b[key] : [];
    var pts = [];
    for (var i = 0; i < weeks.length && i < ys.length; i++) if (num(ys[i]) != null) pts.push([Date.parse(weeks[i] + 'T00:00:00Z'), ys[i]]);
    if (pts.length < 10) return '<div class="ab-empty">Not enough history yet to draw.</div>';
    var W = 1000, H = 230, L = 42, R = 12, T = 12, B = 26, iw = W - L - R, ih = H - T - B;
    var t0 = Date.parse(weeks[0] + 'T00:00:00Z'), t1 = pts[pts.length - 1][0];
    var ymax = key === 'signs_on' ? Math.max(6, Math.max.apply(null, pts.map(function (p) { return p[1]; }))) : 100;
    var X = function (t) { return L + iw * (t - t0) / ((t1 - t0) || 1); }, Y = function (v) { return T + ih * (1 - v / ymax); };
    var o = '<svg class="ab-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(title) + '">';
    (hist.episodes || []).forEach(function (e) {
      var a = Date.parse(e.from + 'T00:00:00Z'), z = Date.parse(e.to + 'T00:00:00Z') + 7 * 864e5;
      if (z < t0 || a > t1) return;
      var x0 = X(Math.max(a, t0)), x1 = Math.max(x0 + 3, X(Math.min(z, t1)));
      o += '<rect x="' + x0.toFixed(1) + '" y="' + T + '" width="' + (x1 - x0).toFixed(1) + '" height="' + ih + '" class="ab-ep"><title>' + esc(e.name + ' (' + e.from + ' to ' + e.to + ')') + '</title></rect>';
    });
    var lines = key === 'signs_on' ? [[2, 'WATCH'], [3, 'ELEVATED'], [5, 'STRESSED']] : [[85, 'WATCH'], [92, 'ELEVATED'], [97, 'STRESSED']];
    lines.forEach(function (ln, k) { if (ln[0] <= ymax) o += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(ln[0]).toFixed(1) + '" y2="' + Y(ln[0]).toFixed(1) + '" stroke="' + COLORS[k + 1] + '" stroke-dasharray="3 4" stroke-width="1" opacity=".7"/>' +
      '<text x="' + (W - R - 2) + '" y="' + (Y(ln[0]) - 3).toFixed(1) + '" text-anchor="end" class="ab-tx" fill="' + COLORS[k + 1] + '">' + ln[1] + '</text>'; });
    for (var yr = new Date(t0).getUTCFullYear(); yr <= new Date(t1).getUTCFullYear(); yr += 2) {
      var tx = Date.UTC(yr, 0, 1); if (tx < t0) continue;
      o += '<text x="' + X(tx).toFixed(1) + '" y="' + (H - 8) + '" text-anchor="middle" class="ab-tx">' + yr + '</text>';
    }
    [0, ymax / 2, ymax].forEach(function (v) { o += '<text x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end" class="ab-tx">' + Math.round(v) + '</text>'; });
    var d = '', prev = null;
    pts.forEach(function (p) { var gap = prev && p[0] - prev > 40 * 864e5; d += (d && !gap ? 'L' : 'M') + X(p[0]).toFixed(1) + ' ' + Y(p[1]).toFixed(1); prev = p[0]; });
    o += '<path d="' + d + '" fill="none" stroke="#F0B429" stroke-width="1.4"/>';
    var last = pts[pts.length - 1];
    o += '<circle cx="' + X(last[0]).toFixed(1) + '" cy="' + Y(last[1]).toFixed(1) + '" r="3.5" fill="#F0B429"/>';
    return o + '</svg><div class="ab-cap">' + (key === 'signs_on' ? 'Early signs on together, every Friday since 1996.' : 'Block score every Friday since 1996: its two most stressed parts, each ranked against its own record up to that week (no hindsight).') + ' Shaded: past crises.</div>';
  }

  function measuresTable(b) {
    var ms = (b.measures || []).slice().sort(function (a, c) { return (lvl(c) - lvl(a)) || ((num(c.rank) || -1) - (num(a.rank) || -1)); });
    if (!ms.length) return '';
    var h = '<table class="ab-t"><thead><tr><th>Part</th><th>Now</th><th>Date</th><th>Rank</th><th>Band</th>' + SHOW_EP.map(function (e) { return '<th>' + SHORT[e] + '</th>'; }).join('') + '<th>Worst</th></tr></thead><tbody>';
    ms.forEach(function (m) {
      var l = lvl(m);
      h += '<tr class="ab-r' + l + '" title="' + esc((m.what || '') + (m.source ? '\nSource: ' + m.source : '') + (m.why ? '\n' + m.why : '')) + '"><td>' + esc(m.name) + '</td><td class="n">' + esc(fmt(m.value, m.unit, m.places)) + '</td><td>' + esc(m.date || '') + '</td>' +
        '<td class="n">' + (num(m.rank) == null ? '–' : Math.round(m.rank)) + '</td><td>' + badge(l) + '</td>' +
        SHOW_EP.map(function (e) { var x = m.episodes && m.episodes[e]; return '<td class="n">' + (x ? esc(fmt(x.value, m.unit, m.places)) : '–') + '</td>'; }).join('') +
        '<td class="n">' + (m.worst ? esc(fmt(m.worst.value, m.unit, m.places)) + '<em>' + esc(String(m.worst.date || '').slice(0, 7)) + '</em>' : '–') + '</td></tr>';
    });
    return h + '</tbody></table><div class="ab-cap">Rank: share of the part\'s own record, since it started, that sat below today (100 = the most stressed ever). Hover a row for what it measures and its source.</div>';
  }

  function extras(b) {
    var h = '';
    if (b.id === 'auctions' && Array.isArray(b.recent) && b.recent.length) {
      h += '<h4>Latest note and bond auctions</h4><table class="ab-t"><thead><tr><th>Date</th><th>Auction</th><th>Bid to cover</th><th>Dealers kept</th><th>Foreign and funds</th><th>Tail</th><th>Read</th></tr></thead><tbody>' +
        b.recent.map(function (r) { return '<tr class="' + (r.word === 'weak' ? 'ab-r2' : '') + '"><td>' + esc(r.date) + '</td><td>' + esc(r.tenor) + '</td><td class="n">' + esc(fmt(r.btc, '', 2)) + '</td><td class="n">' + esc(fmt(r.dealers, '%', 1)) + '</td><td class="n">' + esc(fmt(r.indirect, '%', 1)) + '</td><td class="n">' + esc(fmt(r.tail_bp, 'bp', 1)) + '</td><td>' + esc(r.word || '') + '</td></tr>'; }).join('') + '</tbody></table>';
      if (Array.isArray(b.alerts) && b.alerts.length) h += '<div class="ab-why">' + b.alerts.slice(0, 6).map(function (a) { return '<div>Auction desk, ' + esc(a.date) + ': ' + esc(a.text) + '</div>'; }).join('') + '</div>';
    }
    if (b.id === 'stress' && Array.isArray(b.countries) && b.countries.length) {
      h += '<h4>ECB sovereign stress (CISS) by country</h4><table class="ab-t"><thead><tr><th>Country</th><th>Now</th><th>Date</th><th>Rank</th><th>Band</th><th>Worst</th></tr></thead><tbody>' +
        b.countries.slice().sort(function (a, c) { return (num(c.rank) || -1) - (num(a.rank) || -1); }).map(function (c) { var l = lvl(c); return '<tr class="ab-r' + l + '"><td>' + esc(c.country) + '</td><td class="n">' + esc(fmt(c.value, '', 3)) + '</td><td>' + esc(c.date || '') + '</td><td class="n">' + (num(c.rank) == null ? '–' : Math.round(c.rank)) + '</td><td>' + badge(l) + '</td><td class="n">' + (c.worst ? esc(fmt(c.worst.value, '', 3)) + '<em>' + esc(String(c.worst.date || '').slice(0, 7)) + '</em>' : '–') + '</td></tr>'; }).join('') + '</tbody></table>';
    }
    if (b.id === 'black_swan') {
      if (Array.isArray(b.fleet) && b.fleet.length) h += '<h4>What the rest of the platform says</h4><div class="ab-why">' + b.fleet.map(function (f) { return '<div>' + badge(lvl(f)) + ' <a href="' + esc(f.href || '#') + '">' + esc(f.name) + '</a>: ' + esc(f.why || '') + '</div>'; }).join('') + '</div>';
      var fr = b.follow_rate;
      if (fr && fr.two_or_more) h += '<div class="ab-cap">Honest record: of ' + fr.two_or_more.weeks + ' weeks since 1996 with two or more signs on, ' + fr.two_or_more.followed + ' (' + fr.two_or_more.share + '%) were followed by a dated crisis within six months' +
        (fr.three_or_more ? '; with three or more on, ' + fr.three_or_more.followed + ' of ' + fr.three_or_more.weeks + '.' : '.') + ' Most warnings pass without a crisis.</div>';
    }
    return h;
  }

  function panel(b, hist) {
    var l = lvl(b);
    return '<section class="ab-p ab-pl' + l + (l ? ' ab-flash ab-f' + l : '') + '" id="' + esc(b.id) + '">' +
      '<div class="ab-ph"><h2>' + esc(b.title) + '</h2>' + badge(l) + (num(b.score) != null ? '<span class="ab-sc">score ' + Math.round(b.score) + ' of 100</span>' : '') + '</div>' +
      '<div class="ab-why">' + (b.why || []).map(function (w) { return '<div>' + esc(w) + '</div>'; }).join('') + '</div>' +
      chart(hist, b.id, b.title) + measuresTable(b) + extras(b) + '</section>';
  }

  function mount(host) {
    if (!host) return;
    host.innerHTML = '<div class="ab-empty">Reading the alarm board…</div>';
    Promise.all([get('data/alarm-board.json'), get('data/alarm-board-history.json')]).then(function (r) {
      var doc = r[0], hist = r[1];
      if (!doc || !Array.isArray(doc.blocks)) { host.innerHTML = '<div class="ab-empty">The alarm board has not published yet.</div>'; return; }
      var by = {}; doc.blocks.forEach(function (b) { by[b.id] = b; });
      var tiles = ORDER.filter(function (id) { return by[id]; }).map(function (id) { var b = by[id], l = lvl(b);
        return '<a class="ab-tile ab-pl' + l + (l ? ' ab-flash ab-f' + l : '') + '" href="#' + id + '"><span>' + esc(b.title) + '</span>' + badge(l) + '<em>' + esc((b.why || [''])[0]) + '</em></a>'; }).join('');
      host.innerHTML = '<div class="ab-head">' + esc(doc.headline || '') + ' <span>Inputs to ' + esc(doc.as_of || '') + ', built ' + esc(String(doc.generated_at || '').slice(0, 16).replace('T', ' ')) + ' UTC.</span></div>' +
        '<div class="ab-tiles">' + tiles + '</div>' + ORDER.filter(function (id) { return by[id]; }).map(function (id) { return panel(by[id], hist); }).join('') +
        '<section class="ab-p"><h2>Method and sources</h2><div class="ab-why"><div>' + esc(doc.method || '') + '</div><div>' + esc(doc.investment_advice || '') + '</div></div></section>';
      if (location.hash) { var t = document.getElementById(location.hash.slice(1)); if (t) t.scrollIntoView(); }
    });
  }
  window.JHAlarmBoard = { mount: mount, fmt: fmt };
})();
