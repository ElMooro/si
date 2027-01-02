/* jh-earnings-calls.js 1.0.0 - "Listen live": earnings conference calls with their start time in Chicago time and a
   link to each company's official live webcast (Khalid, 2026-12-16: "Do we have a way to listening to earnings call
   live? If we do add to the engine earnings").  Data: data/earnings-calls.json (justhodl-earnings-calls, daily).
   Mount: <div id="ecl" data-jh-own-order></div> anywhere on a page; the module draws into it.
   Live status is worked out here from the start time, every 30 seconds, so it stays right between engine runs. */
(function () {
  'use strict';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var TZ = 'America/Chicago';
  var host = document.getElementById('ecl');
  if (!host || host.getAttribute('data-ecl-init')) return;
  host.setAttribute('data-ecl-init', '1');
  host.setAttribute('data-jh-own-order', '1');
  var D = null, view = 'next', spOnly = false;

  var css = '' +
    '#ecl{margin:22px 0;color:#e6edf6;font-family:Inter,system-ui,-apple-system,Segoe UI,sans-serif}' +
    '#ecl .ecl-h{display:flex;flex-wrap:wrap;align-items:baseline;gap:10px;margin-bottom:6px}' +
    '#ecl .ecl-h h2{font-size:17px;font-weight:800;color:#fff;margin:0;letter-spacing:.2px}' +
    '#ecl .ecl-h span{font-size:12px;color:#8c97ab}' +
    '#ecl .ecl-now{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:10px;margin:10px 0}' +
    '#ecl .ecl-card{background:#07090d;border:1px solid #1d2635;border-radius:10px;padding:11px 12px}' +
    '#ecl .ecl-card.live{border-color:#ff1744;box-shadow:0 0 0 1px #ff174455 inset}' +
    '#ecl .ecl-card .k{font-size:11px;color:#8c97ab;text-transform:uppercase;letter-spacing:.4px}' +
    '#ecl .ecl-card .v{font-size:18px;font-weight:800;color:#fff;margin:3px 0}' +
    '#ecl .ecl-card .s{font-size:12px;color:#a9b4c6}' +
    '#ecl .ecl-bar{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:8px 0}' +
    '#ecl .ecl-chip{font:600 12px/1 Inter,system-ui,sans-serif;padding:7px 11px;border-radius:999px;border:1px solid #2a3550;background:#07090d;color:#a9b4c6;cursor:pointer}' +
    '#ecl .ecl-chip.on{background:#22d3ee;color:#001018;border-color:#22d3ee}' +
    '#ecl .ecl-list{border:1px solid #1d2635;border-radius:10px;overflow:hidden;background:#05070a}' +
    '#ecl .ecl-row{display:grid;grid-template-columns:minmax(150px,1.6fr) 120px 150px 130px minmax(170px,1.3fr);gap:8px;align-items:center;padding:9px 12px;border-bottom:1px solid #141b27}' +
    '#ecl .ecl-row:last-child{border-bottom:none}' +
    '#ecl .ecl-row.head{background:#0b0f16;font-size:11px;color:#8c97ab;text-transform:uppercase;letter-spacing:.4px}' +
    '#ecl .ecl-row.live{background:#1a0509}' +
    '#ecl .ecl-t{font-weight:800;color:#fff}#ecl .ecl-t a{color:#fff;text-decoration:none}' +
    '#ecl .ecl-n{font-size:12px;color:#8c97ab;display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}' +
    '#ecl .ecl-sp{font-size:10px;font-weight:700;color:#26ffaf;border:1px solid #26ffaf55;border-radius:4px;padding:0 4px;margin-left:6px}' +
    '#ecl .ecl-time b{color:#fff}#ecl .ecl-time small{display:block;font-size:11px;color:#8c97ab}' +
    '#ecl .ecl-pill{display:inline-block;font-size:11px;font-weight:800;border-radius:999px;padding:3px 9px}' +
    '#ecl .ecl-pill.live{background:#ff1744;color:#fff;animation:eclp 1.4s ease-in-out infinite}' +
    '#ecl .ecl-pill.soon{background:#fbbf24;color:#111}#ecl .ecl-pill.up{background:#132033;color:#9ed8ff}' +
    '#ecl .ecl-pill.ended{background:#1a1f29;color:#8c97ab}#ecl .ecl-pill.unk{background:#1a1f29;color:#a9b4c6}' +
    '@keyframes eclp{50%{opacity:.55}}' +
    '#ecl .ecl-act{display:flex;flex-wrap:wrap;gap:6px}' +
    '#ecl .ecl-btn{font:700 12px/1 Inter,system-ui,sans-serif;padding:7px 10px;border-radius:7px;text-decoration:none;border:1px solid #2a3550;color:#cfe3ff;background:#0b1220;white-space:nowrap}' +
    '#ecl .ecl-btn.live{background:#ff1744;border-color:#ff1744;color:#fff}' +
    '#ecl .ecl-btn.main{background:#22d3ee;border-color:#22d3ee;color:#001018}' +
    '#ecl .ecl-note{font-size:12px;color:#8c97ab;margin-top:8px;line-height:1.45}' +
    '#ecl .ecl-empty{padding:14px;color:#a9b4c6;font-size:13px}' +
    '@media (max-width:760px){#ecl .ecl-row{grid-template-columns:1fr 1fr;row-gap:6px}#ecl .ecl-row.head{display:none}' +
    '#ecl .ecl-row>div:nth-child(1){grid-column:1/3}#ecl .ecl-row>div:nth-child(5){grid-column:1/3}}';
  var st = document.createElement('style');
  st.textContent = css;
  document.head.appendChild(st);

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]; }); }
  function safeUrl(u) { return typeof u === 'string' && /^https?:\/\/[^\s"'<>]+$/i.test(u) ? u : null; }
  function fmtTime(d) { return new Intl.DateTimeFormat('en-US', {timeZone: TZ, hour: 'numeric', minute: '2-digit'}).format(d); }
  function fmtDay(d) { return new Intl.DateTimeFormat('en-US', {timeZone: TZ, weekday: 'short', month: 'short', day: 'numeric'}).format(d); }
  function dayKey(d) { return new Intl.DateTimeFormat('en-CA', {timeZone: TZ, year: 'numeric', month: '2-digit', day: '2-digit'}).format(d); }
  function dateOnly(s) { var p = String(s).split('-'); return new Date(Date.UTC(+p[0], +p[1] - 1, +p[2], 17)); }
  function liveMin() { return (D && D.live_minutes) || 75; }

  function status(c, now) {
    if (!c.start_utc) {
      var dk = c.date, today = dayKey(now);
      if (dk < today) return {k: 'ended', txt: 'Reported'};
      return {k: 'unk', txt: dk === today ? 'Time not set' : 'Time not set'};
    }
    var s = new Date(c.start_utc).getTime(), n = now.getTime();
    if (n < s) {
      var m = Math.round((s - n) / 60000);
      if (m <= 60) return {k: 'soon', txt: 'In ' + m + ' min'};
      if (m < 24 * 60) return {k: 'up', txt: 'In ' + Math.floor(m / 60) + 'h ' + (m % 60) + 'm'};
      return {k: 'up', txt: 'In ' + Math.round(m / 1440) + ' days'};
    }
    if (n < s + liveMin() * 60000) return {k: 'live', txt: 'LIVE NOW'};
    return {k: 'ended', txt: 'Ended'};
  }

  function whenCell(c) {
    if (c.start_utc) {
      var d = new Date(c.start_utc);
      var tag = c.basis === 'last_quarter' ? 'expected, from last quarter' : (c.basis === 'announced' ? 'announced' : 'from the release');
      return '<b>' + esc(fmtTime(d)) + ' CT</b><small>' + esc(tag) + '</small>';
    }
    var sess = c.session === 'bmo' ? 'before the open' : (c.session === 'amc' ? 'after the close' : '');
    return '<b>Not set yet</b><small>' + esc(sess ? 'report ' + sess : 'check the webcast page') + '</small>';
  }

  function actions(c, stt) {
    var h = '', w = safeUrl(c.webcast_url), tr = safeUrl(c.transcript_url), sec = safeUrl(c.sec_url);
    if (w) {
      if (stt.k === 'live') h += '<a class="ecl-btn live" target="_blank" rel="noopener" href="' + esc(w) + '">&#9654; Listen live</a>';
      else if (stt.k === 'ended') h += '<a class="ecl-btn" target="_blank" rel="noopener" href="' + esc(w) + '">Replay</a>';
      else h += '<a class="ecl-btn main" target="_blank" rel="noopener" href="' + esc(w) + '">Webcast page</a>';
    }
    if (tr) h += '<a class="ecl-btn" target="_blank" rel="noopener" href="' + esc(tr) + '">Transcript</a>';
    if (sec) h += '<a class="ecl-btn" target="_blank" rel="noopener" href="' + esc(sec) + '" title="The company\'s earnings release at the SEC">Release</a>';
    return h || '<span class="ecl-n">No webcast address in the company\'s SEC releases yet</span>';
  }

  function rowsFor(now) {
    var calls = (D && D.calls) || [], today = dayKey(now), out = [];
    var wkEnd = dayKey(new Date(now.getTime() + 7 * 86400000));
    calls.forEach(function (c) {
      var stt = status(c, now);
      var day = c.start_utc ? dayKey(new Date(c.start_utc)) : c.date;
      var keep;
      if (view === 'today') keep = stt.k === 'live' || day === today;
      // a call still live after midnight (started yesterday) stays on top of every forward view
      else if (view === 'next') keep = stt.k === 'live' || (stt.k !== 'ended' && day <= wkEnd && day >= today);
      else if (view === 'all') keep = stt.k === 'live' || (stt.k !== 'ended' && day >= today);
      else keep = stt.k === 'ended' || day < today;
      if (spOnly && !c.sp500) keep = false;
      if (keep) out.push({c: c, s: stt, day: day});
    });
    var rank = {live: 0, soon: 1, up: 2, unk: 3, ended: 4};
    out.sort(function (a, b) {
      if ((a.s.k === 'live') !== (b.s.k === 'live')) return a.s.k === 'live' ? -1 : 1;
      if (!!a.c.sp500 !== !!b.c.sp500) return a.c.sp500 ? -1 : 1;
      var ta = a.c.start_utc || (a.day + 'T23:59'), tb = b.c.start_utc || (b.day + 'T23:59');
      if (view === 'past') return ta < tb ? 1 : (ta > tb ? -1 : 0);
      if (ta !== tb) return ta < tb ? -1 : 1;
      if (rank[a.s.k] !== rank[b.s.k]) return rank[a.s.k] - rank[b.s.k];
      return (b.c.mcap_b || 0) - (a.c.mcap_b || 0);
    });
    return out;
  }

  function topCards(now) {
    var calls = (D && D.calls) || [], live = [], next = null;
    calls.forEach(function (c) {
      var s = status(c, now);
      if (s.k === 'live') live.push(c);
      else if ((s.k === 'soon' || s.k === 'up') && (!next || c.start_utc < next.start_utc)) next = c;
    });
    var h = '';
    live.sort(function (a, b) { return (b.sp500 ? 1 : 0) - (a.sp500 ? 1 : 0) || (b.mcap_b || 0) - (a.mcap_b || 0); });
    live.slice(0, 6).forEach(function (c) {
      var w = safeUrl(c.webcast_url);
      h += '<div class="ecl-card live" data-ecl-live="' + esc(c.t) + '"><div class="k"><span class="ecl-pill live">LIVE NOW</span></div>' +
        '<div class="v">' + esc(c.t) + '</div><div class="s">' + esc(c.name || '') + ' &middot; started ' + esc(fmtTime(new Date(c.start_utc))) + ' CT</div>' +
        (w ? '<div style="margin-top:8px"><a class="ecl-btn live" target="_blank" rel="noopener" href="' + esc(w) + '">&#9654; Listen live</a></div>' : '') + '</div>';
    });
    if (next) {
      var nd = new Date(next.start_utc), ns = status(next, now);
      h += '<div class="ecl-card" data-ecl-next="' + esc(next.t) + '"><div class="k">Next call</div><div class="v">' + esc(next.t) + ' &middot; ' + esc(fmtTime(nd)) + ' CT</div>' +
        '<div class="s">' + esc(fmtDay(nd)) + ' &middot; ' + esc(ns.txt.toLowerCase()) + (next.basis === 'last_quarter' ? ' &middot; expected' : '') + '</div></div>';
    }
    var todayN = calls.filter(function (c) { return (c.start_utc ? dayKey(new Date(c.start_utc)) : c.date) === dayKey(now); }).length;
    h += '<div class="ecl-card"><div class="k">Calls today</div><div class="v">' + todayN + '</div><div class="s">' +
      calls.filter(function (c) { return c.sp500 && c.date >= dayKey(now); }).length + ' S&amp;P 500 members report in the next two weeks</div></div>';
    return h;
  }

  function draw() {
    if (!D) return;
    var now = new Date();
    var rows = rowsFor(now);
    var chips = [['today', 'Live and today'], ['next', 'Next 7 days'], ['all', 'Next 2 weeks'], ['past', 'Past week: replays']];
    var bar = chips.map(function (x) { return '<button type="button" class="ecl-chip' + (view === x[0] ? ' on' : '') + '" data-ecl-view="' + x[0] + '">' + x[1] + '</button>'; }).join('') +
      '<button type="button" class="ecl-chip' + (spOnly ? ' on' : '') + '" data-ecl-sp="1">S&amp;P 500 only</button>';
    var list = '<div class="ecl-row head"><div>Company</div><div>Day</div><div>Call (Chicago time)</div><div>Status</div><div>Listen</div></div>';
    rows.forEach(function (r) {
      var c = r.c;
      var dd = c.start_utc ? new Date(c.start_utc) : dateOnly(c.date);
      list += '<div class="ecl-row' + (r.s.k === 'live' ? ' live' : '') + '" data-ecl-t="' + esc(c.t) + '" data-ecl-status="' + r.s.k + '">' +
        '<div><span class="ecl-t"><a href="/chart.html?s=' + encodeURIComponent(c.t) + '">' + esc(c.t) + '</a></span>' + (c.sp500 ? '<span class="ecl-sp">S&amp;P 500</span>' : '') +
        '<span class="ecl-n">' + esc(c.name || '') + '</span></div>' +
        '<div>' + esc(fmtDay(dd)) + '<span class="ecl-n">' + (c.session === 'bmo' ? 'before the open' : (c.session === 'amc' ? 'after the close' : '')) + '</span></div>' +
        '<div class="ecl-time">' + whenCell(c) + '</div>' +
        '<div><span class="ecl-pill ' + r.s.k + '">' + esc(r.s.txt) + '</span></div>' +
        '<div class="ecl-act">' + actions(c, r.s) + '</div></div>';
    });
    if (!rows.length) list += '<div class="ecl-empty">' + (view === 'today' ? 'No calls today. Try Next 7 days.' : 'Nothing in this view.') + '</div>';
    var gen = D.generated_at ? new Date(D.generated_at) : null;
    host.innerHTML = '<div class="ecl-h"><h2>Earnings calls: listen live</h2><span>Chicago time &middot; S&amp;P 500 first &middot; ' + ((D.calls || []).length) + ' calls</span></div>' +
      '<div class="ecl-now">' + topCards(now) + '</div>' +
      '<div class="ecl-bar">' + bar + '</div>' +
      '<div class="ecl-list">' + list + '</div>' +
      '<div class="ecl-note">Listen opens the company\'s own live webcast page in a new tab; some ask for a name and email before the audio plays. ' +
      'Times come from each company\'s earnings release at the SEC. Until this quarter\'s release is out, the time is last quarter\'s, marked expected. ' +
      'A call shows as live for ' + liveMin() + ' minutes from its start. Transcripts are linked once The Motley Fool posts them. ' +
      (gen ? 'Updated ' + esc(fmtDay(gen)) + ' ' + esc(fmtTime(gen)) + ' CT.' : '') + '</div>';
    host.setAttribute('data-ecl-ready', '1');
  }

  host.addEventListener('click', function (e) {
    var b = e.target.closest ? e.target.closest('[data-ecl-view],[data-ecl-sp]') : null;
    if (!b) return;
    if (b.getAttribute('data-ecl-view')) view = b.getAttribute('data-ecl-view');
    else spOnly = !spOnly;
    draw();
  });

  host.innerHTML = '<div class="ecl-h"><h2>Earnings calls: listen live</h2><span>Reading the call schedule&hellip;</span></div>';
  fetch(PROXY + '/data/earnings-calls.json?t=' + Date.now()).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) {
    if (!d || !d.calls) { host.innerHTML = '<div class="ecl-h"><h2>Earnings calls: listen live</h2><span>The call schedule is not available right now.</span></div>'; return; }
    D = d;
    var now = new Date();
    if ((D.calls || []).some(function (c) { return status(c, now).k === 'live' || (c.start_utc && dayKey(new Date(c.start_utc)) === dayKey(now)); })) view = 'today';
    draw();
    setInterval(draw, 30000);
  }).catch(function () {
    host.innerHTML = '<div class="ecl-h"><h2>Earnings calls: listen live</h2><span>The call schedule is not available right now.</span></div>';
  });
  window.jhEarningsCalls = {status: status, rowsFor: function () { return rowsFor(new Date()); }};
})();
