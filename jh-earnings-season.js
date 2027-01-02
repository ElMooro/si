/* jh-earnings-season.js 1.0.0 — S&P 500 earnings season scorecard (earnings-season.html).
   Khalid, 2026-12-16: "add whatever popular features from hedge fund and institutional systems to my system".
   Reads data/earnings-season.json (justhodl-earnings-season): every season since 1996, the running season, sectors,
   price reaction, the S&P 500's members leaders first and the reports coming next. The S&P 500 is the first row of every
   table; leaders (largest companies) come next. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var METRICS = {
    eps_beat: { n: 'Beat on earnings', u: '%', pct: true, help: 'share of reporting companies whose earnings per share came in above the estimate' },
    rev_beat: { n: 'Beat on revenue', u: '%', pct: true, help: 'share whose revenue came in above the estimate' },
    eps_surp_med: { n: 'Earnings surprise (median)', u: '%', sign: true, help: 'the middle company\'s earnings surprise' },
    eps_surp_avg: { n: 'Earnings surprise (average)', u: '%', sign: true, help: 'average surprise, each capped at plus or minus 100%' },
    rev_surp: { n: 'Revenue surprise', u: '%', sign: true, help: 'all reported revenue against all estimated revenue, in dollars' },
    rev_growth: { n: 'Revenue growth on a year', u: '%', sign: true, help: 'the same companies\' revenue against their report a year earlier, in dollars' },
    eps_growing: { n: 'Growing earnings', u: '%', pct: true, help: 'share whose earnings per share are above a year earlier' },
    eps_growth_med: { n: 'Earnings growth (median)', u: '%', sign: true, help: 'the middle company\'s earnings per share change on a year' },
    react_beat: { n: 'Price move after a beat', u: '%', sign: true, help: 'stock against the S&P 500, close before the report to the close the day after' },
    react_miss: { n: 'Price move after a miss', u: '%', sign: true, help: 'the same, for companies that missed' }
  };
  var CHART_KEYS = ['eps_beat', 'rev_beat', 'rev_growth', 'eps_surp_med', 'eps_growing', 'react'];
  var SECTOR_KEYS = ['eps_beat', 'rev_beat', 'rev_growth', 'rev_surp', 'eps_surp_med'];
  var D = null;
  var S = { season: null, chart: 'eps_beat', yoy: false, sec: 'eps_beat', filt: 'all', sector: '', q: '', all: false, csort: 'rank' };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function fp(v, nd, sign) {
    if (!num(v)) return '—';
    nd = nd == null ? (Math.abs(v) >= 100 ? 0 : 1) : nd;
    return (sign && v > 0 ? '+' : '') + v.toFixed(nd) + '%';
  }
  function fv(key, v) { var m = METRICS[key] || {}; return fp(v, null, !!m.sign); }
  function money(v) {
    if (!num(v)) return '—';
    var a = Math.abs(v);
    return a >= 1e12 ? '$' + (v / 1e12).toFixed(2) + 'T' : a >= 1e9 ? '$' + (v / 1e9).toFixed(1) + 'B' : a >= 1e6 ? '$' + (v / 1e6).toFixed(0) + 'M' : '$' + v.toFixed(0);
  }
  function eps(v) { return num(v) ? (v < 0 ? '−$' + Math.abs(v).toFixed(2) : '$' + v.toFixed(2)) : '—'; }
  function day(ds) { if (!ds) return '—'; var m = +ds.slice(5, 7); return MON[m - 1] + ' ' + (+ds.slice(8, 10)); }
  function dayY(ds) { return ds ? day(ds) + ' ' + ds.slice(0, 4) : '—'; }

  // a colour from a value placed in its own history: mid = usual, span = how far counts as strong
  function heat(v, mid, span) {
    if (!num(v) || !num(mid) || !span) return '#15171c';
    var x = Math.max(-1, Math.min(1, (v - mid) / span)), a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.16 + 0.8 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.16 + 0.8 * a).toFixed(3) + ')';
  }
  function quant(xs, q) {
    xs = xs.filter(num).slice().sort(function (a, b) { return a - b; });
    if (!xs.length) return null;
    var i = (xs.length - 1) * q, lo = Math.floor(i), hi = Math.ceil(i);
    return xs[lo] + (xs[hi] - xs[lo]) * (i - lo);
  }
  function scale(values) {
    var mid = quant(values, 0.5), lo = quant(values, 0.1), hi = quant(values, 0.9);
    return { mid: mid, span: Math.max(Math.abs((hi == null ? 0 : hi) - mid), Math.abs(mid - (lo == null ? 0 : lo)), 0.5) };
  }
  function full() { return (D.seasons || []).filter(function (s) { return s.n >= 100; }); }
  function season(key) { return (D.seasons || []).filter(function (s) { return s.key === key; })[0] || null; }
  function pickSeason() {
    if (S.season && season(S.season)) return season(S.season);
    var now = D.now;
    return now && now.n >= 100 ? now : (D.last || now);
  }

  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }

  // ---------- tiles ----------
  function tile(label, value, sub, bg) {
    return '<div class="es-tile"' + (bg ? ' style="box-shadow:inset 3px 0 0 ' + bg + '"' : '') + '><span>' + esc(label) + '</span><b>' + value + '</b><em>' + sub + '</em></div>';
  }
  function vsAvg(s, key) {
    var a = (s.avg5 || {})[key];
    if (!num(s[key]) || !num(a)) return '5-year average ' + (num(a) ? fv(key, a) : '—');
    var dlt = s[key] - a;
    return (dlt >= 0 ? 'above' : 'below') + ' the 5-year average of ' + fv(key, a);
  }
  function drawTiles() {
    var s = pickSeason();
    if (!s) { $('es-tiles').innerHTML = ''; return; }
    var sc = {};
    ['eps_beat', 'rev_beat', 'rev_growth', 'eps_surp_med', 'eps_growing', 'react_beat'].forEach(function (k) { sc[k] = scale(full().map(function (x) { return x[k]; })); });
    var c = function (k) { return heat(s[k], sc[k].mid, sc[k].span); };
    $('es-tiles').innerHTML = [
      tile('Reported', s.n + ' of ' + s.members, (num(s.reported_pct) ? s.reported_pct.toFixed(0) + '% of the S&P 500' : '') + (s.running ? ' · season running' : ' · season done')),
      tile('Beat on earnings', fp(s.eps_beat), vsAvg(s, 'eps_beat'), c('eps_beat')),
      tile('Beat on revenue', fp(s.rev_beat), vsAvg(s, 'rev_beat'), c('rev_beat')),
      tile('Revenue growth on a year', fp(s.rev_growth, null, true), vsAvg(s, 'rev_growth'), c('rev_growth')),
      tile('Earnings surprise', fp(s.eps_surp_med, null, true), 'median · average ' + fp(s.eps_surp_avg, null, true), c('eps_surp_med')),
      tile('Growing earnings', fp(s.eps_growing), 'median growth ' + fp(s.eps_growth_med, null, true), c('eps_growing')),
      tile('Price move after a beat', fp(s.react_beat, 2, true), 'after a miss ' + fp(s.react_miss, 2, true) + ' · against the S&P 500', c('react_beat'))
    ].join('');
  }

  function drawSeasonChips() {
    var opts = [];
    if (D.now) opts.push([D.now.key, D.now.label + (D.now.running ? ' (running)' : '')]);
    if (D.last) opts.push([D.last.key, D.last.label]);
    var prev = season(D.last ? prevKey(D.last.key) : '');
    if (prev) opts.push([prev.key, prev.label]);
    var cur = pickSeason();
    $('es-season').innerHTML = opts.map(function (o) {
      return '<span class="es-chip' + (cur && cur.key === o[0] ? ' on' : '') + '" data-k="' + o[0] + '">' + esc(o[1]) + '</span>';
    }).join('');
  }
  function prevKey(k) { var y = +k.slice(0, 4), q = +k.slice(5); return q === 1 ? (y - 1) + 'Q4' : y + 'Q' + (q - 1); }

  // ---------- scorecard against its own history ----------
  function drawCard() {
    var s = pickSeason();
    if (!s) { $('es-card').innerHTML = ''; return; }
    var rows = ['eps_beat', 'rev_beat', 'eps_surp_med', 'eps_surp_avg', 'rev_surp', 'rev_growth', 'eps_growing', 'react_beat', 'react_miss'];
    var ya = s.year_ago || {};
    var h = '<table class="es-t"><thead><tr><th class="es-n">Measure</th><th>' + esc(s.label) + '</th><th>A year earlier</th><th>5-year average</th><th>10-year average</th></tr></thead><tbody>';
    rows.forEach(function (k) {
      var sc = scale(full().map(function (x) { return x[k]; }));
      var cell = function (v) { var b = heat(v, sc.mid, sc.span); return '<td class="es-c" style="background:' + b + '">' + fv(k, v) + '</td>'; };
      h += '<tr><th class="es-n"><b>' + esc(METRICS[k].n) + '</b><span>' + esc(METRICS[k].help) + '</span></th>' + cell(s[k]) + cell(ya[k]) +
        cell((s.avg5 || {})[k]) + cell((s.avg10 || {})[k]) + '</tr>';
    });
    $('es-card').innerHTML = h + '</tbody></table>';
    $('es-card-note').textContent = s.running
      ? 'The season is still running: ' + s.n + ' of ' + s.members + ' members have reported. Colours place each number in every season since 1996 (green better than usual).'
      : 'Colours place each number in every season since 1996 (green better than usual, red worse).';
  }

  // ---------- every season since 1996 ----------
  function seriesFor(key) {
    var ss = (D.seasons || []).filter(function (s) { return s.n >= 100 || s.running; });
    if (key === 'react') ss = ss.filter(function (s) { return s.react_n >= 50; });
    return ss;
  }
  function yoyOf(ss, key) {
    var by = {};
    ss.forEach(function (s) { by[s.key] = s; });
    return ss.map(function (s) {
      var p = by[(+s.key.slice(0, 4) - 1) + s.key.slice(4)];
      return num(s[key]) && p && num(p[key]) ? s[key] - p[key] : null;
    });
  }
  function svgBars(ss, vals, opts) {
    var W = 1000, Hh = 240, L = 44, R = 10, T = 14, B = 26;
    var xs = vals.filter(num);
    if (!xs.length) return '<p class="es-note">No seasons to draw yet.</p>';
    var lo = Math.min(0, Math.min.apply(null, xs)), hi = Math.max(0, Math.max.apply(null, xs));
    if (opts.floor != null && !opts.yoy) lo = Math.min(opts.floor, Math.min.apply(null, xs));
    var pad = (hi - lo) * 0.08 || 1; hi += pad; if (lo < 0) lo -= pad;
    var y = function (v) { return T + (Hh - T - B) * (hi - v) / (hi - lo); };
    var bw = (W - L - R) / ss.length;
    var out = '<svg class="es-svg" viewBox="0 0 ' + W + ' ' + Hh + '" preserveAspectRatio="none">';
    var step = niceStep(hi - lo);
    for (var g = Math.ceil(lo / step) * step; g <= hi; g += step) {
      out += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y(g).toFixed(1) + '" y2="' + y(g).toFixed(1) + '"/><text x="' + (L - 4) + '" y="' + (y(g) + 4).toFixed(1) + '" text-anchor="end">' + (+g.toFixed(1)) + '</text>';
    }
    out += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + y(0).toFixed(1) + '" y2="' + y(0).toFixed(1) + '"/>';
    ss.forEach(function (s, i) {
      var v = vals[i];
      if (!num(v)) return;
      var x = L + i * bw, yv = y(v), y0 = y(opts.base != null && !opts.yoy ? opts.base : 0);
      var top = Math.min(yv, y0), h = Math.max(1, Math.abs(yv - y0));
      var up = opts.base != null && !opts.yoy ? v >= opts.base : v >= 0;
      out += '<rect class="' + (s.running ? 'tr' : up ? 'tu' : 'td') + '" x="' + (x + bw * 0.12).toFixed(1) + '" y="' + top.toFixed(1) + '" width="' + Math.max(1, bw * 0.76).toFixed(1) + '" height="' + h.toFixed(1) + '"><title>' + esc(s.label + ': ' + (opts.fmt ? opts.fmt(v) : v)) + '</title></rect>';
      if (s.key.slice(5) === '1' && (+s.key.slice(0, 4)) % (ss.length > 60 ? 4 : 2) === 0) {
        out += '<text x="' + (x + 2).toFixed(1) + '" y="' + (Hh - 8) + '">' + s.key.slice(0, 4) + '</text>';
      }
    });
    if (opts.line) {
      var pts = [];
      ss.forEach(function (s, i) { var v = opts.line[i]; if (num(v)) pts.push((L + (i + 0.5) * bw).toFixed(1) + ',' + y(v).toFixed(1)); });
      if (pts.length > 1) out += '<polyline class="ln" points="' + pts.join(' ') + '"/>';
    }
    return out + '</svg>';
  }
  function niceStep(r) {
    var raw = r / 5, p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), m = raw / p;
    return (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p;
  }
  function drawHistory() {
    $('es-hkey').innerHTML = CHART_KEYS.map(function (k) {
      var n = k === 'react' ? 'Price move after beats and misses' : METRICS[k].n;
      return '<span class="es-chip' + (S.chart === k ? ' on' : '') + '" data-k="' + k + '">' + esc(n) + '</span>';
    }).join('') + '<span class="es-chip' + (S.yoy ? ' on' : '') + '" data-yoy="1">Change on a year</span>';
    var key = S.chart;
    if (key === 'react') {
      var ss = seriesFor('react');
      var b = ss.map(function (s) { return s.react_beat; }), m = ss.map(function (s) { return s.react_miss; });
      $('es-hist').innerHTML = '<div class="es-lbl">After a beat <span class="mut">(stock against the S&P 500, close before the report to the close the day after)</span></div>' +
        svgBars(ss, S.yoy ? yoyOf(ss, 'react_beat') : b, { fmt: function (v) { return fp(v, 2, true); }, yoy: S.yoy }) +
        '<div class="es-lbl">After a miss</div>' + svgBars(ss, S.yoy ? yoyOf(ss, 'react_miss') : m, { fmt: function (v) { return fp(v, 2, true); }, yoy: S.yoy });
      var lastR = ss[ss.length - 1];
      $('es-hist-note').textContent = ss.length ? 'From ' + ss[0].label + ' (price history starts in 2010). Latest: a beat moved a stock ' + fp(lastR.react_beat, 2, true) + ' and a miss ' + fp(lastR.react_miss, 2, true) + ' against the S&P 500.' : '';
      return;
    }
    var s2 = seriesFor(key), vals = s2.map(function (s) { return s[key]; });
    var avg = s2.map(function (s) { return (s.avg5 || {})[key]; });
    var base = key === 'eps_beat' || key === 'rev_beat' || key === 'eps_growing' ? scale(vals).mid : null;
    $('es-hist').innerHTML = svgBars(s2, S.yoy ? yoyOf(s2, key) : vals, {
      base: base, floor: METRICS[key].pct ? 0 : null, yoy: S.yoy, line: S.yoy ? null : avg,
      fmt: function (v) { return S.yoy ? (v > 0 ? '+' : '') + v.toFixed(1) + ' points on a year' : fv(key, v); }
    });
    var first = s2[0], last = s2[s2.length - 1];
    $('es-hist-note').textContent = first ? (METRICS[key].n + ' in every season from ' + first.label + ' to ' + last.label + (S.yoy ? ', as the change against the same season a year earlier.' :
      '. ' + (base != null ? 'Bars rise from the usual level (' + fv(key, base) + ') so better-than-usual seasons point up; ' : '') + 'the white line is the 5-year average. The newest bar is amber while its season is running.')) : '';
  }

  // ---------- sectors ----------
  function drawSectors() {
    $('es-skey').innerHTML = SECTOR_KEYS.map(function (k) {
      return '<span class="es-chip' + (S.sec === k ? ' on' : '') + '" data-k="' + k + '">' + esc(METRICS[k].n) + '</span>';
    }).join('');
    var ss = (D.seasons || []).filter(function (s) { return s.n >= 30; }).slice(-12).reverse();
    var names = {};
    ss.forEach(function (s) { Object.keys(s.sectors || {}).forEach(function (n) { names[n] = (names[n] || 0) + ((s.sectors[n] || {}).n || 0); }); });
    var order = Object.keys(names).sort(function (a, b) {
      var la = ((ss[0] || {}).sectors || {})[a] || {}, lb = ((ss[0] || {}).sectors || {})[b] || {};
      var x = la[S.sec], y = lb[S.sec];
      if (!num(x) && !num(y)) return names[b] - names[a]; if (!num(x)) return 1; if (!num(y)) return -1;
      return y - x;
    });
    var all = [];
    (D.seasons || []).forEach(function (s) { Object.keys(s.sectors || {}).forEach(function (n) { var v = s.sectors[n][S.sec]; if (num(v) && s.sectors[n].n >= 5) all.push(v); }); });
    var sc = scale(all);
    var h = '<table class="es-t"><thead><tr><th class="es-n">Sector</th>' + ss.map(function (s) { return '<th>' + esc(s.label) + (s.running ? ' ·' : '') + '</th>'; }).join('') + '</tr></thead><tbody>';
    h += '<tr class="bench" data-sec=""><th class="es-n"><b>S&amp;P 500</b><span>every member</span></th>' + ss.map(function (s) {
      return '<td class="es-c" style="background:' + heat(s[S.sec], sc.mid, sc.span) + '">' + fv(S.sec, s[S.sec]) + '<i>' + s.n + '</i></td>';
    }).join('') + '</tr>';
    order.forEach(function (n) {
      h += '<tr data-sec="' + esc(n) + '"><th class="es-n"><b>' + esc(n) + '</b></th>' + ss.map(function (s) {
        var c = (s.sectors || {})[n];
        return c ? '<td class="es-c" style="background:' + heat(c[S.sec], sc.mid, sc.span) + '">' + fv(S.sec, c[S.sec]) + '<i>' + c.n + '</i></td>' : '<td class="es-c">—</td>';
      }).join('') + '</tr>';
    });
    $('es-sectors').innerHTML = h + '</tbody></table>';
  }

  // ---------- companies ----------
  function rowFor(c) { var s = pickSeason(); return s && s.key === D.current ? c.now : s && s.key === D.last_full ? c.last : null; }
  function companies() {
    var s = pickSeason();
    var list = (D.companies || []).filter(function (c) {
      var r = rowFor(c);
      if (S.sector && c.sector !== S.sector) return false;
      if (S.q && (c.t + ' ' + (c.name || '')).toLowerCase().indexOf(S.q.toLowerCase()) < 0) return false;
      if (S.filt === 'rep') return !!r;
      if (S.filt === 'due') return !r && !!c.next && s && s.running;
      if (S.filt === 'beat') return r && r.eps_v === 1;
      if (S.filt === 'miss') return r && r.eps_v === -1;
      return true;
    });
    if (S.csort !== 'rank') {
      var k = S.csort;
      list = list.slice().sort(function (a, b) {
        var x = (rowFor(a) || {})[k], y = (rowFor(b) || {})[k];
        if (k === 'date') { x = (rowFor(a) || {}).date || (a.next || {}).date; y = (rowFor(b) || {}).date || (b.next || {}).date; return (y || '').localeCompare(x || ''); }
        if (!num(x) && !num(y)) return a.rank - b.rank; if (!num(x)) return 1; if (!num(y)) return -1;
        return y - x;
      });
    }
    return list;
  }
  function vcell(v) { return v === 1 ? '<i class="up">beat</i>' : v === -1 ? '<i class="dn">miss</i>' : v === 0 ? '<i>in line</i>' : '—'; }
  function drawCompanies() {
    var s = pickSeason();
    var secs = {};
    (D.companies || []).forEach(function (c) { if (c.sector) secs[c.sector] = 1; });
    var sel = $('es-csector');
    if (sel && !sel.getAttribute('data-done')) {
      sel.innerHTML = '<option value="">Every sector</option>' + Object.keys(secs).sort().map(function (n) { return '<option value="' + esc(n) + '">' + esc(n) + '</option>'; }).join('');
      sel.setAttribute('data-done', '1');
    }
    $('es-cfilt').innerHTML = [['all', 'All'], ['rep', 'Reported'], ['due', 'Still to report'], ['beat', 'Beat'], ['miss', 'Missed']].map(function (f) {
      return '<span class="es-chip' + (S.filt === f[0] ? ' on' : '') + '" data-f="' + f[0] + '">' + f[1] + '</span>';
    }).join('');
    var list = companies(), shown = S.all ? list : list.slice(0, 60);
    var th = function (k, n) { return '<th class="es-h' + (S.csort === k ? ' on' : '') + '" data-sort="' + k + '">' + n + '</th>'; };
    var h = '<table class="es-t es-co"><thead><tr><th class="es-n">Company</th>' + th('date', 'Report') + '<th>Earnings</th>' + th('eps_s', 'Surprise') +
      '<th>Revenue</th>' + th('rev_s', 'Rev. surprise') + th('eps_yoy', 'EPS on a year') + th('rev_yoy', 'Revenue on a year') + th('react', 'Price move') + th('streak', 'Beats in a row') + '</tr></thead><tbody>';
    if (s) {
      h += '<tr class="bench"><th class="es-n"><b>S&amp;P 500</b><span>' + s.n + ' of ' + s.members + ' reported</span></th><td>' + esc(s.label) + '</td><td>' + vcell(null).replace('—', fp(s.eps_beat) + ' beat') + '</td><td>' +
        fp(s.eps_surp_med, null, true) + '</td><td>' + fp(s.rev_beat) + ' beat</td><td>' + fp(s.rev_surp, null, true) + '</td><td>' + fp(s.eps_growth_med, null, true) + '</td><td>' +
        fp(s.rev_growth, null, true) + '</td><td>' + fp(s.react_beat, 2, true) + ' / ' + fp(s.react_miss, 2, true) + '</td><td>—</td></tr>';
    }
    var sc = scale((D.companies || []).map(function (c) { var r = rowFor(c); return r && r.eps_s; }));
    shown.forEach(function (c) {
      var r = rowFor(c);
      var name = '<th class="es-n"><b><a href="/chart.html?s=' + encodeURIComponent(c.t) + '">' + esc(c.t) + '</a></b><span>' + esc(c.name || '') + (c.sector ? ' · ' + esc(c.sector) : '') + '</span></th>';
      if (!r) {
        var nx = c.next;
        h += '<tr data-t="' + esc(c.t) + '" class="due">' + name + '<td>' + (nx && s && s.running ? 'due ' + day(nx.date) : '—') + '</td><td>' + (nx && num(nx.eps_e) ? 'est. ' + eps(nx.eps_e) : '—') + '</td><td>—</td><td>' +
          (nx && num(nx.rev_e) ? 'est. ' + money(nx.rev_e) : '—') + '</td><td>—</td><td>—</td><td>—</td><td>—</td><td>—</td></tr>';
        return;
      }
      h += '<tr data-t="' + esc(c.t) + '">' + name + '<td>' + day(r.date) + '</td><td>' + eps(r.eps_a) + ' <span class="mut">vs ' + eps(r.eps_e) + '</span> ' + vcell(r.eps_v) + '</td>' +
        '<td class="es-c" style="background:' + heat(r.eps_s, 0, Math.max(3, sc.span)) + '">' + fp(r.eps_s, null, true) + '</td>' +
        '<td>' + money(r.rev_a) + ' ' + vcell(r.rev_v) + '</td><td class="es-c" style="background:' + heat(r.rev_s, 0, 3) + '">' + fp(r.rev_s, null, true) + '</td>' +
        '<td class="es-c" style="background:' + heat(r.eps_yoy, 0, 25) + '">' + fp(r.eps_yoy, null, true) + '</td><td class="es-c" style="background:' + heat(r.rev_yoy, 0, 15) + '">' + fp(r.rev_yoy, null, true) + '</td>' +
        '<td class="es-c" style="background:' + heat(r.react, 0, 6) + '">' + fp(r.react, 1, true) + '</td><td>' + (r.streak || 0) + '</td></tr>';
    });
    $('es-companies').innerHTML = h + '</tbody></table>';
    $('es-cmore').innerHTML = list.length > 60 ? '<span class="es-chip" data-all="1">' + (S.all ? 'Show the first 60' : 'Show all ' + list.length) + '</span>' : '';
    $('es-cnote').textContent = (s ? s.label + ': ' : '') + list.length + ' companies, largest first. Earnings are the adjusted figures analysts forecast; price move is the stock against the S&P 500 from the close before the report to the close the day after.';
  }

  // ---------- coming reports, streaks, years ----------
  function drawComing() {
    var rank = {};
    (D.companies || []).forEach(function (c) { rank[c.t] = c; });
    var co = D.coming || [];
    if (!co.length) { $('es-coming').innerHTML = '<p class="es-note">No S&amp;P 500 reports are dated in the next three weeks.</p>'; return; }
    $('es-coming').innerHTML = co.map(function (g) {
      return '<div class="es-day"><h3>' + esc(day(g.date)) + ' <span>' + g.n + ' report' + (g.n > 1 ? 's' : '') + '</span></h3>' + g.names.slice(0, 12).map(function (t) {
        var c = rank[t] || {}, nx = c.next || {};
        return '<div class="es-crow"><a href="/chart.html?s=' + encodeURIComponent(t) + '"><b>' + esc(t) + '</b></a><span>' + esc(c.name || '') + '</span><i>' + (num(nx.eps_e) ? 'est. ' + eps(nx.eps_e) : '') + '</i></div>';
      }).join('') + (g.names.length > 12 ? '<p class="es-note">and ' + (g.names.length - 12) + ' more</p>' : '') + '</div>';
    }).join('');
  }
  function drawStreaks() {
    var rank = {};
    (D.companies || []).forEach(function (c) { rank[c.t] = c; });
    var st = D.streaks || [];
    $('es-streaks').innerHTML = st.length ? '<div class="es-streaks">' + st.map(function (x) {
      var c = rank[x.t] || {};
      return '<a class="es-st" href="/chart.html?s=' + encodeURIComponent(x.t) + '"><b>' + esc(x.t) + '</b><span>' + esc(c.name || '') + '</span><i>' + x.n + '</i></a>';
    }).join('') + '</div>' : '<p class="es-note">No company has beaten four quarters in a row.</p>';
  }
  function drawYears() {
    var ys = (D.years || []).slice().reverse();
    var sc = scale(ys.map(function (y) { return y.eps_beat; })), sr = scale(ys.map(function (y) { return y.rev_beat; })), sg = scale(ys.map(function (y) { return y.rev_growth; }));
    var h = '<table class="es-t"><thead><tr><th class="es-n">Year</th><th>Beat on earnings</th><th>Change on a year</th><th>Beat on revenue</th><th>Revenue growth</th><th>Seasons</th></tr></thead><tbody>';
    ys.forEach(function (y) {
      h += '<tr><th class="es-n"><b>' + y.year + '</b></th><td class="es-c" style="background:' + heat(y.eps_beat, sc.mid, sc.span) + '">' + fp(y.eps_beat) + '</td><td class="es-c" style="background:' + heat(y.eps_beat_yoy, 0, 6) + '">' +
        (num(y.eps_beat_yoy) ? (y.eps_beat_yoy > 0 ? '+' : '') + y.eps_beat_yoy.toFixed(1) + ' pts' : '—') + '</td><td class="es-c" style="background:' + heat(y.rev_beat, sr.mid, sr.span) + '">' + fp(y.rev_beat) +
        '</td><td class="es-c" style="background:' + heat(y.rev_growth, sg.mid, sg.span) + '">' + fp(y.rev_growth, null, true) + '</td><td>' + y.seasons + '</td></tr>';
    });
    $('es-years').innerHTML = h + '</tbody></table>';
  }
  function drawMethod() {
    var r = D.rules || {}, src = D.source || {}, cv = D.coverage || {};
    $('es-method').innerHTML = '<ul>' + ['season', 'members', 'beat', 'surprise', 'growth', 'reaction'].filter(function (k) { return r[k]; }).map(function (k) { return '<li>' + esc(r[k]) + '</li>'; }).join('') + '</ul>' +
      '<p class="es-note">Source: <a href="' + esc(src.url || '#') + '" rel="noopener">' + esc(src.name || '') + '</a>. ' + esc(src.note || '') + ' Members today with a history: ' + (cv.with_history || '—') + ' of ' + (cv.members_now || '—') +
      '; former members read: ' + (cv.former_members_read || '—') + ' of ' + (cv.former_members || '—') + '. Updated ' + esc((D.generated_at || '').replace('T', ' ').slice(0, 16)) + ' UTC.' +
      ((cv.notes || []).length ? ' ' + esc(cv.notes.join(' ')) : '') + '</p>';
  }

  function drawAll() {
    var s = pickSeason();
    $('es-status').innerHTML = s ? '<b>' + esc(s.label) + '</b>: ' + s.n + ' of ' + s.members + ' S&amp;P 500 companies reported' + (s.running ? ' so far' : '') + '; ' + fp(s.eps_beat) +
      ' beat on earnings and ' + fp(s.rev_beat) + ' on revenue. ' + full().length + ' seasons measured since ' + esc((full()[0] || {}).label || '1996') + '. Data to ' + esc(dayY(D.as_of)) + '.' : 'No season measured yet.';
    drawSeasonChips(); drawTiles(); drawCard(); drawHistory(); drawSectors(); drawCompanies(); drawComing(); drawStreaks(); drawYears(); drawMethod();
  }

  function wire() {
    var on = function (id, fn) { var e = $(id); if (e) e.onclick = function (ev) { var t = ev.target; while (t && t !== e && !t.getAttribute('data-k') && !t.getAttribute('data-f') && !t.getAttribute('data-sort') && !t.getAttribute('data-all') && !t.getAttribute('data-yoy')) t = t.parentNode; if (t && t !== e) fn(t); }; };
    on('es-season', function (t) { S.season = t.getAttribute('data-k'); drawAll(); });
    on('es-hkey', function (t) { if (t.getAttribute('data-yoy')) S.yoy = !S.yoy; else S.chart = t.getAttribute('data-k'); drawHistory(); });
    on('es-skey', function (t) { S.sec = t.getAttribute('data-k'); drawSectors(); });
    on('es-cfilt', function (t) { S.filt = t.getAttribute('data-f'); drawCompanies(); });
    on('es-companies', function (t) { var k = t.getAttribute('data-sort'); if (k) { S.csort = S.csort === k ? 'rank' : k; drawCompanies(); } });
    on('es-cmore', function () { S.all = !S.all; drawCompanies(); });
    var sel = $('es-csector'); if (sel) sel.onchange = function () { S.sector = sel.value; drawCompanies(); };
    var q = $('es-cq'); if (q) q.oninput = function () { S.q = q.value.trim(); drawCompanies(); };
  }

  function start() {
    wire();
    gj('data/earnings-season.json').then(function (doc) {
      if (!doc || !doc.seasons) { $('es-status').textContent = 'The earnings season document could not be read just now.'; return; }
      D = doc;
      drawAll();
    });
  }

  window.JHEarningsSeason = { version: '1.0.0', state: S, heat: heat, scale: scale, yoyOf: yoyOf, companies: function () { return companies(); }, data: function () { return D; } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
