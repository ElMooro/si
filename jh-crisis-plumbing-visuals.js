/* jh-crisis-plumbing-visuals.js 1.0.0 - the picture at the top of Crisis Plumbing Research.
 * Khalid, 2026-12-16: "I think this engine needs your attention and you need to add visuals to help digest the data
 * easier". Reads data/crisis-plumbing-visuals.json (justhodl-crisis-plumbing-visuals, daily) and draws: where things
 * stand in plain words, a heat map of every measure's stress rank month by month since 1996, how many measures are
 * stressed at once since 1996, the page's spreads since 1996 (level or change on a year), and any measure on request.
 * Real data only: an empty month stays empty. Describes; does not forecast or size anything. */
(function (root) {
  'use strict';
  var DOC = '/data/crisis-plumbing-visuals.json';
  var BAND = {high: ['High', '#ff1f3d'], elevated: ['Elevated', '#ff7a1a'], watch: ['Watch', '#e0b020'], normal: ['Normal', '#4b5a6b'], calm: ['Calm', '#1f7a4a']};
  var ORDER = ['high', 'elevated', 'watch', 'normal', 'calm'];
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

  function esc(x) { return String(x == null ? '' : x).replace(/[&<>"']/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]; }); }
  function num(x) { return typeof x === 'number' && isFinite(x) ? x : null; }
  function mlabel(m) { return m ? MON[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4) : ''; }
  function dlabel(d) { return d && d.length >= 10 ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : (d && d.length === 7 ? mlabel(d) : esc(d || '')); }
  function shift(m, k) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) + k; while (mo <= 0) { mo += 12; y--; } while (mo > 12) { mo -= 12; y++; } return y + '-' + (mo < 10 ? '0' : '') + mo; }
  function band(s) { return s == null ? null : s >= 97 ? 'high' : s >= 90 ? 'elevated' : s >= 75 ? 'watch' : s >= 50 ? 'normal' : 'calm'; }
  function fmt(v, unit) {
    if (num(v) === null) return '—';
    var a = Math.abs(v), p = unit === 'bp' ? (a >= 100 ? 0 : 1) : a >= 1000 ? 0 : a >= 100 ? 1 : a >= 10 ? 2 : 3;
    var s = v.toLocaleString('en-US', {minimumFractionDigits: p, maximumFractionDigits: p});
    return unit === 'bp' ? s + ' bp' : unit === '%' ? s + '%' : s;
  }
  function signed(v, unit) { return num(v) === null ? '—' : (v > 0 ? '+' : '') + fmt(v, unit); }
  function chip(b) { return b ? '<span class="cpv-chip" style="--c:' + BAND[b][1] + '">' + BAND[b][0] + '</span>' : ''; }
  function yoyUnit(s) { return s.yoy_kind === 'pct' ? '%' : (s.unit === 'bp' ? 'bp' : s.unit === '%' ? 'pts' : s.unit); }

  // ---------- one line chart as SVG (months on x, nulls break the line) ----------
  function chart(months, values, o) {
    o = o || {};
    var W = o.w || 640, H = o.h || 200, L = 46, R = 10, T = 10, B = 22;
    var vs = values.filter(function (v) { return num(v) !== null; });
    if (!months.length || vs.length < 2) return '<p class="cpv-muted">Not enough history to draw.</p>';
    var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs);
    if (o.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (lo === hi) { lo -= 1; hi += 1; }
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    var first = o.first || months[0], last = o.last || months[months.length - 1];
    function mi(m) { return (+m.slice(0, 4) - +first.slice(0, 4)) * 12 + (+m.slice(5, 7) - +first.slice(5, 7)); }
    var span = Math.max(1, mi(last));
    function x(m) { return L + (W - L - R) * mi(m) / span; }
    function y(v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); }
    var g = '';
    (o.rec || []).forEach(function (r) {
      if (r[1] < first || r[0] > last) return;
      var a = x(r[0] < first ? first : r[0]), b = x(r[1] > last ? last : r[1]);
      g += '<rect x="' + a.toFixed(1) + '" y="' + T + '" width="' + Math.max(1.5, b - a).toFixed(1) + '" height="' + (H - T - B) + '" fill="#ffffff" opacity=".08"/>';
    });
    for (var i = 0; i <= 4; i++) {
      var v = lo + (hi - lo) * i / 4, yy = y(v);
      g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="#1c2633" stroke-width="1"/>' +
        '<text x="' + (L - 6) + '" y="' + (yy + 4).toFixed(1) + '" text-anchor="end" class="cpv-ax">' + esc(fmt(v, '')) + '</text>';
    }
    if (o.zero && lo < 0 && hi > 0) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(0).toFixed(1) + '" y2="' + y(0).toFixed(1) + '" stroke="#5d6b7c" stroke-dasharray="3 3"/>';
    var y0 = +first.slice(0, 4), y1 = +last.slice(0, 4), step = (y1 - y0) > 16 ? 5 : (y1 - y0) > 7 ? 2 : 1;
    for (var yr = Math.ceil(y0 / step) * step; yr <= y1; yr += step) {
      var mm = yr + '-01'; if (mm < first) continue;
      g += '<text x="' + x(mm).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle" class="cpv-ax">' + yr + '</text>';
    }
    var d = '', pen = false;
    months.forEach(function (m, k) {
      var v = values[k];
      if (num(v) === null) { pen = false; return; }
      d += (pen ? 'L' : 'M') + x(m).toFixed(1) + ' ' + y(v).toFixed(1); pen = true;
    });
    g += '<path d="' + d + '" fill="none" stroke="' + (o.color || '#83caff') + '" stroke-width="1.6" stroke-linejoin="round"/>';
    var lastK = -1; for (var k = values.length - 1; k >= 0; k--) if (num(values[k]) !== null) { lastK = k; break; }
    if (lastK >= 0) g += '<circle cx="' + x(months[lastK]).toFixed(1) + '" cy="' + y(values[lastK]).toFixed(1) + '" r="3" fill="' + (o.color || '#83caff') + '"/>';
    return '<svg class="cpv-chart" viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="none" role="img" aria-label="' + esc(o.label || 'chart') + '" data-first="' + first + '" data-span="' + span + '" data-l="' + L + '" data-r="' + R + '" data-w="' + W + '">' + g + '<line class="cpv-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#e5edf8" stroke-width="1" opacity="0"/></svg>';
  }

  // ---------- pieces ----------
  function breadthAt(doc, m) { for (var i = 0; i < doc.breadth.length; i++) if (doc.breadth[i].m === m) return doc.breadth[i]; return null; }

  function hotAreas(rd) {
    var g = (rd.groups || []).filter(function (x) { return x.hot > 0; });
    if (!g.length) return '';
    return '<span class="cpv-hot"> · hot spots: ' + g.map(function (x) { return esc(x.name) + ' (' + x.hot + ' of ' + x.n + ')'; }).join(', ') + '</span>';
  }

  function status(doc) {
    var rd = doc.read || {}, cur = rd.breadth_now || {}, c = rd.counts || {};
    var ago3 = cur.m ? breadthAt(doc, shift(cur.m, -3)) : null, ago12 = cur.m ? breadthAt(doc, shift(cur.m, -12)) : null;
    var tone = {widespread: 'high', building: 'elevated', pockets: 'watch', calm: 'calm'}[rd.state] || 'normal';
    var h = '<section class="cpv-status" style="--tone:' + BAND[tone][1] + '"><div class="cpv-eyebrow">WHERE THINGS STAND · ' + esc(mlabel(cur.m)) + '</div>' +
      '<h2 class="cpv-head">' + esc(rd.words || 'Not available') + hotAreas(rd) + '</h2>' +
      '<p class="cpv-lead"><b>' + esc(rd.hot) + ' of ' + esc(rd.ranked) + '</b> measures with a clear stress direction sit in the most stressed tenth of their own record since 1996' +
      (num(rd.median) !== null ? '. The middle measure ranks <b>' + esc(Math.round(rd.median)) + '</b> out of 100' : '') + '.' +
      (ago3 && num(ago3.hot) !== null ? ' Three months ago ' + esc(Math.round(ago3.hot)) + '% were that high' : '') +
      (ago12 && num(ago12.hot) !== null ? '; a year ago ' + esc(Math.round(ago12.hot)) + '%' : '') + (ago3 || ago12 ? '.' : '') +
      (rd.last_as_high ? ' The last time this many were this high was ' + esc(mlabel(rd.last_as_high)) + '.' : '') + '</p>' +
      '<div class="cpv-bands">' + ORDER.map(function (b) { return '<div class="cpv-band" style="--c:' + BAND[b][1] + '"><b>' + esc(c[b] || 0) + '</b><span>' + BAND[b][0] + '</span></div>'; }).join('') + '</div>';
    var g = doc.gauges;
    if (g && g.counts) {
      var above = (g.counts.elevated || 0) + (g.counts.high || 0) + (g.counts.extreme || 0);
      h += '<p class="cpv-muted">Plumbing gauges (reserves, repo, Treasury market): <a href="' + esc(g.page || '/plumbing.html') + '">' + above + ' of ' + esc(g.n || '') + ' above normal</a>' +
        (g.above_normal && g.above_normal.length ? ' · ' + g.above_normal.slice(0, 4).map(function (x) { return esc(x.name) + ' (' + esc(x.level) + ')'; }).join(', ') : '') + '. <a href="/repo.html">Repo desk</a></p>';
    }
    h += '</section>';
    return h;
  }

  function lists(doc) {
    var rd = doc.read || {}, byId = {};
    (doc.series || []).forEach(function (s) { byId[s.id] = s; });
    function shown(x) {
      var s = byId[x.id], lt = x.latest || {};
      if (s && s.quantity === 'yoy_pct') {
        for (var i = s.yoy.length - 1; i >= 0; i--) if (num(s.yoy[i]) !== null) return signed(s.yoy[i], '%') + ' on a year (' + mlabel(s.months[i]) + ')';
      }
      return fmt(lt.value, x.unit === 'bp' ? 'bp' : '') + (x.unit && x.unit !== 'bp' ? ' ' + x.unit : '') + ' · ' + dlabel(lt.date);
    }
    function row(x, extra) {
      return '<li><span class="cpv-rank" style="--c:' + BAND[x.band][1] + '">' + Math.round(x.stress) + '</span><span class="cpv-name">' + esc(x.name) +
        '<small>' + esc(shown(x)) + (extra || '') + '</small></span></li>';
    }
    var top = (rd.top || []).map(function (x) { return row(x); }).join('');
    var rise = (rd.risers || []).map(function (x) { return row(x, ' · up ' + Math.round(x.stress - x.three_months_ago) + ' in 3 months'); }).join('');
    var easy = (rd.easiest || []).map(function (x) { return row(x); }).join('');
    var groups = (rd.groups || []).map(function (gp) {
      var b = band(gp.median);
      return '<div class="cpv-gbar"><span>' + esc(gp.name) + '</span><i><em style="width:' + Math.max(2, gp.median) + '%;background:' + BAND[b][1] + '"></em></i><b>' + Math.round(gp.median) + '</b><small>' + gp.hot + ' of ' + gp.n + ' hot</small></div>';
    }).join('');
    return '<section class="cpv-grid3"><article><h3>Most stressed now</h3><ol class="cpv-list">' + top + '</ol></article>' +
      '<article><h3>Rising fastest (3 months)</h3><ol class="cpv-list">' + rise + '</ol></article>' +
      '<article><h3>By area (middle rank)</h3>' + groups + '<h3 class="cpv-sub">Calmest now</h3><ol class="cpv-list">' + easy + '</ol></article></section>';
  }

  function heatShell(doc) {
    return '<section><h2 class="cpv-h">Stress heat map, every month since 1996</h2><p class="cpv-muted">Each row is one measure, most stressed now at the top. Each cell is that month\'s rank in the measure\'s own record since 1996 (100 = most stressed month on record). Grey band on top: US recessions. Empty cells: no data that month. Tap or hover a cell.</p>' +
      '<div class="cpv-legend">' + ORDER.slice().reverse().map(function (b) { return '<span><i style="background:' + BAND[b][1] + '"></i>' + BAND[b][0] + ' ' + {calm: '&lt;50', normal: '50-75', watch: '75-90', elevated: '90-97', high: '97+'}[b] + '</span>'; }).join('') + '</div>' +
      '<div class="cpv-heat" id="cpv-heat"><div class="cpv-heat-labels" id="cpv-heat-labels"></div><div class="cpv-heat-canvas"><canvas id="cpv-heat-c"></canvas><div class="cpv-tip" id="cpv-heat-tip" hidden></div></div></div></section>';
  }

  function breadthShell() {
    return '<section><div class="cpv-row"><h2 class="cpv-h">How many measures are stressed at once, since 1996</h2>' + toggle('br') + '</div>' +
      '<p class="cpv-muted">Share of ranked measures in their most stressed tenth (orange) and the middle measure\'s rank (blue). Grey bands are US recessions. "Change on a year" shows each month against the same month a year earlier.</p><div id="cpv-breadth" class="cpv-card"></div></section>';
  }

  function toggle(id) {
    return '<div class="cpv-toggle" role="group" aria-label="Level or change on a year"><button type="button" data-cpv-mode="' + id + ':level" aria-pressed="true">Level</button><button type="button" data-cpv-mode="' + id + ':yoy" aria-pressed="false">Change on a year</button></div>';
  }

  function spreadCard(s, mode, doc) {
    var lt = s.latest || {}, yo = s.yoy.filter(function (v) { return num(v) !== null; });
    var st = s.stress ? s.stress[s.last_month] : null;
    var vals = mode === 'yoy' ? s.yoy : s.level;
    return '<article class="cpv-card" data-cpv-series="' + esc(s.id) + '"><div class="cpv-row"><h3>' + esc(s.name) + '</h3>' + (st != null ? chip(band(st)) : '<span class="cpv-chip" style="--c:#4b5a6b">Context</span>') + '</div>' +
      '<p class="cpv-big">' + esc(fmt(lt.value, 'bp')) + ' <small>' + esc(dlabel(lt.date)) + '</small></p>' +
      '<p class="cpv-muted">Change on a year: ' + esc(signed(yo.length ? yo[yo.length - 1] : null, 'bp')) + (st != null ? ' · rank ' + Math.round(st) + ' of 100 since ' + esc(s.first.slice(0, 4)) : '') + ' · since ' + esc(mlabel(s.first)) + '</p>' +
      chart(s.months, vals, {label: s.name, rec: doc.recessions, zero: true, color: mode === 'yoy' ? '#ffb020' : '#83caff'}) +
      '<p class="cpv-note">' + (s.note ? esc(s.note) + ' ' : '') + 'Basis points: 100 x (' + esc(s.legs.join(' minus ')) + '), same day only, charted as monthly averages.</p><div class="cpv-tip" hidden></div></article>';
  }

  function spreadsShell(doc) {
    return '<section><div class="cpv-row"><h2 class="cpv-h">The page\'s spreads, since 1996 where they exist</h2>' + toggle('sp') + '</div><div class="cpv-grid2" id="cpv-spreads"></div></section>';
  }

  function exploreShell(doc) {
    var ranked = doc.now.map(function (x) { return x.id; });
    var all = doc.series.slice().sort(function (a, b) {
      var ia = ranked.indexOf(a.id), ib = ranked.indexOf(b.id);
      return (ia < 0 ? 999 : ia) - (ib < 0 ? 999 : ib);
    });
    return '<section><div class="cpv-row"><h2 class="cpv-h">Any measure since 1996</h2>' + toggle('ex') + '</div><label class="cpv-pick">Measure <select id="cpv-pick">' +
      all.map(function (s) { var st = s.stress ? s.stress[s.last_month] : null; return '<option value="' + esc(s.id) + '">' + esc(s.name) + (st != null ? ' · rank ' + Math.round(st) : ' · context') + '</option>'; }).join('') +
      '</select></label><div id="cpv-explore" class="cpv-card"></div></section>';
  }

  function exploreCard(s, mode, doc) {
    var lt = s.latest || {}, vals = mode === 'yoy' ? s.yoy : s.level, st = s.stress ? s.stress[s.last_month] : null;
    var yo = s.yoy.filter(function (v) { return num(v) !== null; });
    var dir = s.direction > 0 ? 'Higher means more stress.' : s.direction < 0 ? (s.quantity === 'yoy_pct' ? 'Slower growth on a year means more stress (ranked on growth).' : 'Lower means more stress.') : 'Shown for context; no stress direction, so it is not ranked.';
    return '<div class="cpv-row"><h3>' + esc(s.name) + ' <small class="cpv-muted">' + esc(s.id) + '</small></h3>' + (st != null ? chip(band(st)) : '') + '</div>' +
      '<p class="cpv-big">' + esc(fmt(lt.value, '')) + ' <small>' + esc(s.unit) + ' · ' + esc(dlabel(lt.date)) + (lt.weekly_publisher ? ' · the Fed publishes it weekly' : '') + '</small></p>' +
      '<p class="cpv-muted">Change on a year (latest month): ' + esc(signed(yo.length ? yo[yo.length - 1] : null, yoyUnit(s))) + (st != null ? ' · stress rank ' + Math.round(st) + ' of 100' : '') + ' · ' + esc(dir) + ' Data since ' + esc(mlabel(s.first)) + '.</p>' +
      chart(s.months, vals, {label: s.name, rec: doc.recessions, zero: mode === 'yoy', color: mode === 'yoy' ? '#ffb020' : '#83caff', w: 900, h: 260}) + '<div class="cpv-tip" hidden></div>';
  }

  function lateList(doc) {
    if (!doc.late || !doc.late.length) return '';
    return '<section><details class="cpv-late"><summary>' + doc.late.length + ' feeds are late or no longer published (why)</summary><ul>' + doc.late.map(function (x) {
      return '<li><b>' + esc(x.id) + '</b> · ' + (x.kind === 'discontinued' ? 'no longer published' : 'late') + (x.last ? ' · last ' + esc(dlabel(x.last)) : '') + ' · ' + esc(x.why) + '</li>';
    }).join('') + '</ul></details><p class="cpv-muted">' + esc(doc.method) + ' Visuals built ' + esc((doc.generated_at || '').slice(0, 16).replace('T', ' ')) + ' UTC from the research packet compiled ' + esc((doc.packet_generated_at || '').slice(0, 16).replace('T', ' ')) + ' UTC.</p></section>';
  }

  function render(doc) {
    if (!doc || doc.contract !== 'crisis-plumbing-visuals.v1' || !doc.read) return '<p class="cpv-muted">Visuals are not available right now. The measurements below are unaffected.</p>';
    return status(doc) + lists(doc) + heatShell(doc) + breadthShell() + spreadsShell(doc) + exploreShell(doc) + lateList(doc);
  }

  // ---------- browser wiring ----------
  function heat(doc, host) {
    var labels = host.querySelector('#cpv-heat-labels'), cv = host.querySelector('#cpv-heat-c'), tip = host.querySelector('#cpv-heat-tip');
    if (!cv || !cv.getContext) return;
    var byId = {}; doc.series.concat(doc.spreads).forEach(function (s) { byId[s.id] = s; });
    var rows = doc.now.map(function (x) { return byId[x.id]; }).filter(function (s) { return s && s.stress; });
    var first = doc.axis.first, last = doc.axis.last, months = [], m = first;
    while (m <= last) { months.push(m); m = shift(m, 1); }
    var phone = root.innerWidth < 640, rh = phone ? 13 : 15, top = 16;
    labels.innerHTML = '<div style="height:' + top + 'px"></div>' + rows.map(function (s) {
      var st = s.stress[s.last_month];
      return '<div class="cpv-hl" style="height:' + rh + 'px" title="' + esc(s.name) + '"><b style="color:' + BAND[band(st)][1] + '">' + Math.round(st) + '</b>' + esc(s.name) + '</div>';
    }).join('');
    function draw() {
      var w = cv.parentNode.clientWidth, dpr = root.devicePixelRatio || 1, h = top + rows.length * rh;
      cv.style.width = w + 'px'; cv.style.height = h + 'px'; cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr);
      var c = cv.getContext('2d'); c.setTransform(dpr, 0, 0, dpr, 0, 0); c.fillStyle = '#000'; c.fillRect(0, 0, w, h);
      var cw = w / months.length;
      (doc.recessions || []).forEach(function (r) {
        var a = months.indexOf(r[0] < first ? first : r[0]), b = months.indexOf(r[1] > last ? last : r[1]);
        if (a < 0 || b < 0) return; c.fillStyle = '#5d6b7c'; c.fillRect(a * cw, 2, (b - a + 1) * cw, 5);
      });
      c.fillStyle = '#7f8ea3'; c.font = '10px system-ui,sans-serif';
      months.forEach(function (mm, i) { if (mm.slice(5) === '01' && (+mm.slice(0, 4)) % (phone ? 10 : 5) === 0) c.fillText(mm.slice(0, 4), i * cw + 1, 15); });
      rows.forEach(function (s, r) {
        months.forEach(function (mm, i) {
          var v = s.stress[mm]; if (v == null) return;
          c.fillStyle = BAND[band(v)][1]; c.globalAlpha = 0.35 + 0.65 * Math.min(1, Math.max(0, (v - 20) / 80));
          c.fillRect(i * cw, top + r * rh + 1, Math.max(1, cw + 0.3), rh - 2);
        });
      });
      c.globalAlpha = 1;
      cv._geo = {cw: cw, rh: rh, top: top};
    }
    function at(ev) {
      var g = cv._geo; if (!g) return null;
      var b = cv.getBoundingClientRect(), p = ev.touches ? ev.touches[0] : ev;
      var i = Math.floor((p.clientX - b.left) / g.cw), r = Math.floor((p.clientY - b.top - g.top) / g.rh);
      if (i < 0 || i >= months.length || r < 0 || r >= rows.length) return null;
      return {s: rows[r], m: months[i], x: p.clientX - b.left, y: p.clientY - b.top};
    }
    function show(ev) {
      var a = at(ev); if (!a) { tip.hidden = true; return; }
      var v = a.s.stress[a.m];
      tip.innerHTML = '<b>' + esc(a.s.name) + '</b><br>' + esc(mlabel(a.m)) + ': ' + (v == null ? 'no data' : 'rank ' + Math.round(v) + ' · ' + BAND[band(v)][0]);
      tip.hidden = false;
      var w = cv.clientWidth; tip.style.left = Math.min(w - 170, Math.max(0, a.x + 10)) + 'px'; tip.style.top = (a.y + 14) + 'px';
    }
    cv.addEventListener('mousemove', show); cv.addEventListener('click', show); cv.addEventListener('mouseleave', function () { tip.hidden = true; });
    cv.addEventListener('touchstart', show, {passive: true});
    draw();
    var t; root.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(draw, 150); });
  }

  function hover(card, months, values, unit) {
    var svg = card.querySelector('svg.cpv-chart'), tip = card.querySelector('.cpv-tip');
    if (!svg || !tip) return;
    var first = svg.getAttribute('data-first'), span = +svg.getAttribute('data-span'), L = +svg.getAttribute('data-l'), R = +svg.getAttribute('data-r'), W = +svg.getAttribute('data-w');
    var cross = svg.querySelector('.cpv-cross');
    function move(ev) {
      var b = svg.getBoundingClientRect(), p = ev.touches ? ev.touches[0] : ev;
      var vx = (p.clientX - b.left) / b.width * W, k = Math.round((vx - L) / (W - L - R) * span);
      var m = shift(first, Math.max(0, Math.min(span, k))), i = months.indexOf(m);
      if (i < 0) { tip.hidden = true; return; }
      var xx = L + (W - L - R) * k / span; cross.setAttribute('x1', xx); cross.setAttribute('x2', xx); cross.setAttribute('opacity', '.5');
      tip.textContent = mlabel(m) + ': ' + (num(values[i]) === null ? 'no data' : fmt(values[i], unit));
      tip.hidden = false; tip.style.left = Math.max(0, Math.min(b.width - 140, p.clientX - b.left + 8)) + 'px';
      tip.style.top = (svg.offsetTop + 4) + 'px';
    }
    svg.addEventListener('mousemove', move); svg.addEventListener('touchstart', move, {passive: true});
    svg.addEventListener('mouseleave', function () { tip.hidden = true; cross.setAttribute('opacity', '0'); });
  }

  function mount(doc, host) {
    host.innerHTML = render(doc);
    if (!doc || doc.contract !== 'crisis-plumbing-visuals.v1') return;
    var mode = {br: 'level', sp: 'level', ex: 'level'};
    heat(doc, host);
    function breadth() {
      var ms = doc.breadth.map(function (b) { return b.m; }), hot = doc.breadth.map(function (b) { return b.hot; }), med = doc.breadth.map(function (b) { return b.median; });
      function yy(a) { return a.map(function (v, i) { return i >= 12 && num(v) !== null && num(a[i - 12]) !== null ? v - a[i - 12] : null; }); }
      if (mode.br === 'yoy') { hot = yy(hot); med = yy(med); }
      var el = host.querySelector('#cpv-breadth');
      var a = chart(ms, hot, {label: 'share of measures in their most stressed tenth', rec: doc.recessions, zero: true, color: '#ff7a1a', w: 900, h: 220});
      var b = chart(ms, med, {label: 'middle measure rank', rec: doc.recessions, zero: mode.br === 'yoy', color: '#83caff', w: 900, h: 160});
      el.innerHTML = '<p class="cpv-key"><i style="background:#ff7a1a"></i>Share in the most stressed tenth (%)' + (mode.br === 'yoy' ? ', change on a year (points)' : '') + '</p>' + a + '<div class="cpv-tip" hidden></div>';
      hover(el, ms, hot, mode.br === 'yoy' ? '' : '%');
      var el2 = document.createElement('div'); el2.innerHTML = '<p class="cpv-key"><i style="background:#83caff"></i>Middle measure\'s rank (0-100)' + (mode.br === 'yoy' ? ', change on a year' : '') + '</p>' + b + '<div class="cpv-tip" hidden></div>';
      el.appendChild(el2); hover(el2, ms, med, '');
    }
    function spreads() {
      var el = host.querySelector('#cpv-spreads');
      el.innerHTML = doc.spreads.map(function (s) { return spreadCard(s, mode.sp, doc); }).join('');
      doc.spreads.forEach(function (s) { var card = el.querySelector('[data-cpv-series="' + s.id + '"]'); hover(card, s.months, mode.sp === 'yoy' ? s.yoy : s.level, 'bp'); });
    }
    var pick = host.querySelector('#cpv-pick');
    function explore() {
      var s = null; doc.series.forEach(function (x) { if (x.id === pick.value) s = x; });
      var el = host.querySelector('#cpv-explore'); if (!s) { el.innerHTML = ''; return; }
      el.innerHTML = exploreCard(s, mode.ex, doc);
      hover(el, s.months, mode.ex === 'yoy' ? s.yoy : s.level, mode.ex === 'yoy' ? yoyUnit(s) : '');
    }
    breadth(); spreads(); explore();
    pick.addEventListener('change', explore);
    host.addEventListener('click', function (ev) {
      var btn = ev.target.closest && ev.target.closest('[data-cpv-mode]'); if (!btn) return;
      var parts = btn.getAttribute('data-cpv-mode').split(':'); mode[parts[0]] = parts[1];
      btn.parentNode.querySelectorAll('button').forEach(function (b) { b.setAttribute('aria-pressed', b === btn ? 'true' : 'false'); });
      ({br: breadth, sp: spreads, ex: explore})[parts[0]]();
    });
  }

  var CSS = '#plumbing-visuals{background:#000;color:#e5edf8;border:1px solid #1c2633;border-radius:12px;padding:18px;margin:0 0 26px}' +
    '.cpv-status{border-left:4px solid var(--tone);padding:4px 0 4px 16px;margin:0 0 18px}.cpv-eyebrow{font-size:12px;letter-spacing:.12em;color:#83caff;font-weight:700}' +
    '.cpv-head{font-size:28px;margin:6px 0 8px;color:var(--tone)}.cpv-hot{font-size:17px;color:#ff7a1a;font-weight:600}.cpv-lead{font-size:16px;margin:0 0 12px;max-width:980px}.cpv-muted{color:#a8b8cc;font-size:13px}.cpv-muted a{color:#83caff}' +
    '.cpv-bands{display:flex;gap:8px;flex-wrap:wrap;margin:10px 0}.cpv-band{border:1px solid var(--c);border-radius:8px;padding:6px 12px;min-width:84px;text-align:center}.cpv-band b{display:block;font-size:22px;color:var(--c)}.cpv-band span{font-size:12px;color:#a8b8cc}' +
    '.cpv-grid3{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px;margin:16px 0}.cpv-grid2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}' +
    '#plumbing-visuals article,.cpv-card{background:#05080c;border:1px solid #1c2633;border-radius:10px;padding:14px;margin:0;min-width:0;position:relative}#plumbing-visuals h3{font-size:15px;margin:0 0 8px}.cpv-sub{margin-top:14px!important}' +
    '.cpv-list{list-style:none;padding:0;margin:0}.cpv-list li{display:flex;gap:10px;align-items:center;padding:5px 0;border-bottom:1px solid #111a24}.cpv-rank{min-width:34px;text-align:center;font-weight:700;color:#000;background:var(--c);border-radius:6px;padding:2px 0;font-variant-numeric:tabular-nums}' +
    '.cpv-name{display:flex;flex-direction:column;min-width:0;font-size:14px}.cpv-name small{color:#a8b8cc;font-size:12px}' +
    '.cpv-gbar{display:grid;grid-template-columns:minmax(0,1.4fr) 1fr 28px;gap:8px;align-items:center;font-size:13px;margin:4px 0}.cpv-gbar i{height:8px;background:#111a24;border-radius:4px;overflow:hidden;display:block}.cpv-gbar em{display:block;height:100%}.cpv-gbar small{grid-column:1/-1;color:#7f8ea3;font-size:11px;margin-top:-4px}' +
    '.cpv-h{font-size:19px;margin:22px 0 6px}.cpv-row{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}' +
    '.cpv-chip{font-size:11px;font-weight:700;color:#000;background:var(--c);border-radius:20px;padding:2px 9px;white-space:nowrap}' +
    '.cpv-legend{display:flex;gap:12px;flex-wrap:wrap;font-size:12px;color:#a8b8cc;margin:6px 0}.cpv-legend i{display:inline-block;width:12px;height:12px;border-radius:2px;margin-right:5px;vertical-align:-2px}' +
    '.cpv-heat{display:grid;grid-template-columns:230px minmax(0,1fr);gap:6px;align-items:start}.cpv-heat-canvas{position:relative;min-width:0}.cpv-heat canvas{display:block}' +
    '.cpv-hl{font-size:11px;line-height:1;display:flex;align-items:center;gap:6px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;color:#cfd9e6}.cpv-hl b{min-width:22px;text-align:right;font-variant-numeric:tabular-nums}' +
    '.cpv-tip{position:absolute;z-index:5;background:#0b111b;border:1px solid #83caff;border-radius:6px;padding:5px 8px;font-size:12px;pointer-events:none;white-space:nowrap}' +
    '.cpv-toggle{display:inline-flex;border:1px solid #2e4055;border-radius:8px;overflow:hidden}.cpv-toggle button{background:#05080c;color:#a8b8cc;border:0;border-radius:0;padding:6px 12px;font-size:13px;cursor:pointer}.cpv-toggle button[aria-pressed="true"]{background:#83caff;color:#000;font-weight:700}' +
    '.cpv-chart{width:100%;height:auto;display:block}.cpv-ax{fill:#7f8ea3;font-size:11px}.cpv-big{font-size:24px;margin:4px 0;font-variant-numeric:tabular-nums}.cpv-big small{font-size:12px;color:#a8b8cc}.cpv-note{font-size:12px;color:#7f8ea3;margin:6px 0 0}' +
    '.cpv-key{font-size:12px;color:#a8b8cc;margin:4px 0}.cpv-key i{display:inline-block;width:14px;height:3px;margin-right:6px;vertical-align:3px}.cpv-pick{display:flex;flex-direction:column;gap:6px;margin:8px 0;font-size:13px;color:#a8b8cc}.cpv-pick select{max-width:100%}' +
    '.cpv-late summary{color:#ffd28a}.cpv-late li{font-size:13px;margin:4px 0}' +
    '@media(max-width:1000px){.cpv-grid3{grid-template-columns:1fr}.cpv-grid2{grid-template-columns:1fr}}' +
    '@media(max-width:640px){#plumbing-visuals{padding:12px}.cpv-head{font-size:22px}.cpv-heat{grid-template-columns:128px minmax(0,1fr)}.cpv-hl{font-size:10px}.cpv-band{min-width:60px;padding:4px 8px}.cpv-band b{font-size:18px}}';

  function start() {
    var main = document.querySelector('main'), anchor = document.getElementById('plumbing-research');
    if (!main || !anchor || document.getElementById('plumbing-visuals')) return;
    var st = document.createElement('style'); st.textContent = CSS; document.head.appendChild(st);
    var host = document.createElement('div'); host.id = 'plumbing-visuals'; host.setAttribute('aria-live', 'polite');
    host.innerHTML = '<p class="cpv-muted">Loading the picture…</p>';
    anchor.parentNode.insertBefore(host, anchor);
    fetch(DOC, {cache: 'no-cache'}).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
      .then(function (doc) { mount(doc, host); root.__cpvReady = true; })
      .catch(function () { host.innerHTML = render(null); root.__cpvReady = true; });
  }

  var api = {render: render, chart: chart, band: band, shift: shift, mount: mount};
  root.JHCrisisPlumbingVisuals = api;
  if (typeof module === 'object' && module.exports) module.exports = api;
  else if (typeof document !== 'undefined') { if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start(); }
})(typeof window !== 'undefined' ? window : globalThis);
