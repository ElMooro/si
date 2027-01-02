/* jh-reskin-skip */
/* jh-chart-tools.js 1.0.0: TradingView's tools beside the chart, each behind one icon (Khalid, 2027-01-01, with photos of them: "Im going to
 * add pictures of cool features and easy icons to find them . Comparing two or 3 graphs is extremely important to me").
 *   - The icons stand at the top of the strip at the chart's right edge (#rrail; with full-page charts it comes out at the right edge), compare first.
 *   - One press opens the tool in a panel beside the chart, the chart makes room; drag the panel's edge for more or less of it; the same icon or × closes it.
 *   - "Compare" also stands on the chart itself, beside its units, so it is one press from any chart.
 * The pages are JustHodl's own, opened with ?panel=1. Loaded by jh-chart-bbgo.js on the chart only. */
(function (root) {
  'use strict';
  var D = root.document; if (!D || root.JHChartTools || !D.getElementById('rrail')) return;
  function view() { try { return root.jhGetView ? root.jhGetView() : { symbol: '' }; } catch (e) { return { symbol: '' }; } }
  function sym() { return String(view().symbol || '').trim(); }
  /* what is on the chart now: its symbol and everything he compares it with there; alone it stands against the S&P 500 */
  function compareUrl() {
    var l = [sym()].concat((Array.isArray(root.compare) ? root.compare : []).map(function (c) { return typeof c === 'string' ? c : c && (c.s || c.symbol || c.id) || ''; })).filter(function (x, i, a) { return x && !/[+*\/()]|\s-\s/.test(x.replace(/^[A-Za-z_-]+:\S*$/, '')) && a.indexOf(x) === i; }).slice(0, 6);
    return '/compare-graphs.html?panel=1' + l.map(function (x) { return '&add=' + encodeURIComponent(x); }).join('');
  }
  var TOOLS = [
    { id: 'compare', n: 'Compare graphs', c: '92,160,255', w: 860, u: compareUrl, p: '<path d="M3 17l5-7 4 4 8-10"/><path d="M3 8l6 7 5-8 7 9"/>' },
    { id: 'curves', n: 'Yield curves of two or more countries', c: '240,170,60', w: 760, u: function () { return '/compare-graphs.html?panel=1#r-curves'; }, p: '<path d="M3 20V4M3 20h18"/><path d="M5 15c3-7 7-8 15-8.500M5 17.500c4-3 8-4 15-4.500"/>' },
    { id: 'numbers', n: 'Company numbers over time', c: '60,200,150', w: 860, u: function () { var s = sym().toUpperCase().replace(/^[A-Z]+:/, ''), t = /^[A-Z]{1,5}([.\-][A-Z])?$/.test(s) ? s.replace('.', '-') : 'AAPL'; return '/compare-graphs.html?panel=1#l=stack&y=own&r=10y&g=co:' + t + ':revenue:q&g=co:' + t + ':net_income:q&g=co:' + t + ':pe:t'; }, p: '<path d="M4 20v-6M9 20V9M14 20v-8M19 20V5"/><path d="M3 9l6-5 5 4 6-5" opacity=".65"/>' },
    { id: 'maps', n: 'Macro maps: the world through time', c: '70,205,215', w: 860, u: function () { return '/macro-maps.html?panel=1#inflation'; }, p: '<circle cx="12" cy="12" r="8.500"/><path d="M3.500 12h17M12 3.500c3 2.500 3.800 5.300 3.800 8.500s-.8 6-3.800 8.500c-3-2.500-3.800-5.300-3.800-8.500s.8-6 3.800-8.500"/>' },
    { id: 'calendar', n: 'Calendar: economy, earnings, dividends, listings', c: '235,110,140', w: 620, u: function () { return '/market-calendar.html?panel=1'; }, p: '<rect x="3.500" y="5" width="17" height="15" rx="2"/><path d="M3.500 10h17M8 3v4M16 3v4M8 14h3M8 17h6"/>' },
    { id: 'funds', n: 'Fund screener', c: '90,214,140', w: 900, u: function () { return '/fund-screener.html?panel=1#all'; }, p: '<path d="M4 5h16l-6 7.500v5l-4 2v-7z"/>' },
    { id: 'inds', n: 'Indicator screener', c: '255,176,46', w: 900, u: function () { return '/indicator-screener.html?panel=1#cross'; }, p: '<path d="M3 15l5-7 4 4 4-7"/><circle cx="16" cy="16" r="3.500"/><path d="M18.600 18.600L21 21"/>' },
    { id: 'news', n: 'News flow: same as chart, a watchlist or the market', c: '170,140,250', w: 620, u: function () { return '/news-flow.html?panel=1#chart'; }, p: '<path d="M4 5h13v14H6a2 2 0 0 1-2-2zM17 9h3v8a2 2 0 0 1-2 2"/><path d="M7 9h7M7 12.500h7M7 16h4"/>' }
  ];
  function svg(t, s) { return '<svg viewBox="0 0 24 24" width="' + (s || 18) + '" height="' + (s || 18) + '" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + t.p + '</svg>'; }
  function get(k) { try { return root.localStorage.getItem(k); } catch (e) { return null; } }
  function put(k, v) { try { root.localStorage.setItem(k, v); } catch (e) {} }
  var st = D.createElement('style');
  st.textContent = '#jt-bar{display:flex;flex-direction:column;align-items:center;gap:3px;padding-bottom:6px;margin-bottom:4px;border-bottom:1px solid #2a2e39;width:100%}' +
    '#rrail #jt-bar button{width:32px;height:32px;border-radius:7px;display:inline-flex;align-items:center;justify-content:center;color:rgb(var(--c));background:rgba(var(--c),.12);border:1px solid rgba(var(--c),.35);padding:0;cursor:pointer}#rrail #jt-bar button:hover{background:rgba(var(--c),.28)}#rrail #jt-bar button.on{background:rgb(var(--c));color:#000}' +
    '#jt-chip{display:inline-flex;align-items:center;gap:5px;font-weight:700;color:#8fc1ff!important;border-color:#2b5f96!important}#jt-chip:hover{background:#17395c!important;color:#fff!important}' +
    '#jt-panel{position:fixed;top:0;bottom:0;right:0;z-index:40;background:#000;border-left:1px solid #2a2e39;display:flex;flex-direction:column;box-shadow:-10px 0 34px rgba(0,0,0,.55)}#jt-panel[hidden]{display:none}' +
    '#jt-panel .h{display:flex;align-items:center;gap:8px;height:38px;flex:none;padding:0 8px 0 12px;border-bottom:1px solid #1f232c;color:#e8ebf1;font:600 13px "IBM Plex Mono",ui-monospace,monospace}#jt-panel .h b{flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}#jt-panel .h a,#jt-panel .h button{color:#a6acb8;background:none;border:1px solid #1f232c;border-radius:7px;padding:5px 9px;font:600 12px "IBM Plex Mono",ui-monospace,monospace;text-decoration:none;cursor:pointer}#jt-panel .h a:hover,#jt-panel .h button:hover{color:#fff;border-color:#3a4252}' +
    '#jt-panel .i{display:flex;gap:3px;margin-right:4px}#jt-panel .i button{width:28px;height:28px;padding:0;display:inline-flex;align-items:center;justify-content:center;color:rgb(var(--c));border-color:transparent}#jt-panel .i button.on{background:rgb(var(--c));color:#000}#jt-panel iframe{flex:1;border:0;width:100%;background:#000}#jt-grip{position:absolute;left:-5px;top:0;bottom:0;width:10px;cursor:ew-resize;touch-action:none}#jt-grip:hover{background:rgba(77,163,255,.35)}' +
    'html.jt-open body{width:calc(100vw - var(--jt))!important;min-width:0!important}html.jt-open #app{width:calc(100vw - var(--jt))!important;max-width:calc(100vw - var(--jt))!important}html.jt-drag iframe{pointer-events:none}@media(max-width:900px){#jt-panel{left:0;width:100%!important}#jt-grip{display:none}html.jt-open body,html.jt-open #app{width:100vw!important;max-width:none!important}}';
  D.head.appendChild(st);
  var box = null, now = '';
  function width(t) { var w = +get('jt-w-' + t.id) || Math.min(t.w, root.innerWidth * 0.52); return Math.round(Math.max(380, Math.min(root.innerWidth - 320, w))); }
  function room() { var t = tool(now); if (!t) return; var w = width(t); box.style.width = w + 'px'; D.documentElement.style.setProperty('--jt', w + 'px'); nudge(); }
  function nudge() { [30, 260].forEach(function (ms) { setTimeout(function () { try { root.dispatchEvent(new Event('resize')); } catch (e) {} }, ms); }); }
  function tool(id) { return TOOLS.filter(function (t) { return t.id === id; })[0]; }
  function button(t) { var b = D.createElement('button'); b.type = 'button'; b.title = t.n; b.setAttribute('aria-label', t.n); b.setAttribute('data-jt', t.id); b.style.setProperty('--c', t.c); b.innerHTML = svg(t); b.onclick = function (e) { e.stopPropagation(); if (now === t.id) close(); else open(t.id); }; return b; }
  function lit() { D.querySelectorAll('[data-jt]').forEach(function (b) { b.classList.toggle('on', b.getAttribute('data-jt') === now); }); }
  function make() {
    box = D.createElement('div'); box.id = 'jt-panel'; box.hidden = true; box.setAttribute('role', 'complementary'); box.innerHTML = '<div id="jt-grip" title="Drag for more or less room"></div><div class="h"><span class="i"></span><b></b><a target="_blank" rel="noopener">Full page</a><button type="button" aria-label="Close">×</button></div>'; D.body.appendChild(box);
    TOOLS.forEach(function (t) { box.querySelector('.i').appendChild(button(t)); }); box.querySelector('.h > button').onclick = close;
    var g = box.querySelector('#jt-grip'); g.addEventListener('pointerdown', function (e) { e.preventDefault(); g.setPointerCapture(e.pointerId); D.documentElement.classList.add('jt-drag'); g.onpointermove = function (m) { put('jt-w-' + now, String(Math.round(root.innerWidth - m.clientX))); var w = width(tool(now)); box.style.width = w + 'px'; D.documentElement.style.setProperty('--jt', w + 'px'); }; g.onpointerup = g.onpointercancel = function () { g.onpointermove = null; D.documentElement.classList.remove('jt-drag'); nudge(); }; });
    root.addEventListener('resize', function () { if (now && Math.abs(box.offsetWidth - width(tool(now))) > 2 && root.innerWidth > 900) room(); });
  }
  function open(id) {
    var t = tool(id); if (!t) return; if (!box) make(); now = id; var u = t.u(), f = box.querySelector('iframe'); if (f) f.remove(); f = D.createElement('iframe'); f.title = t.n; f.addEventListener('load', plain); f.src = u; box.appendChild(f);
    box.querySelector('b').textContent = t.n; box.querySelector('a').href = u.replace(/([?&])panel=1&?/, '$1').replace(/[?&](#|$)/, '$1'); box.hidden = false; D.documentElement.classList.add('jt-open'); room(); lit();
  }
  /* in the panel a page stands without the site's own menus and top strip: they are on the chart already */
  function plain() { try { var d = this.contentDocument, x = d && d.createElement('style'); if (!x) return; x.textContent = '#jh-chrome,.jhnav-backdrop,.jhnav-handle,.jhnav-drawer,#sb_btn,#sb_root,.wr-back,.wr-handle,.wr-drawer,#jhpx-btn{display:none!important}'; (d.head || d.documentElement).appendChild(x); } catch (e) {} }
  function close() { if (!now) return; now = ''; box.hidden = true; var f = box.querySelector('iframe'); if (f) f.remove(); D.documentElement.classList.remove('jt-open'); lit(); nudge(); }
  function place() {
    var r = D.getElementById('rrail'), bar = D.getElementById('jt-bar'); if (r && !bar) { bar = D.createElement('div'); bar.id = 'jt-bar'; TOOLS.forEach(function (t) { bar.appendChild(button(t)); }); r.insertBefore(bar, r.firstChild); lit(); }
    var u = D.querySelector('#legend .jhfu-u') || D.querySelector('.jhfu-u'); if (u && !u.querySelector('#jt-chip')) { var old = D.getElementById('jt-chip'); if (old) old.remove(); var c = D.createElement('button'); c.type = 'button'; c.id = 'jt-chip'; c.className = 'jhfu-b'; c.title = 'Put this beside one, two or more other graphs'; c.innerHTML = svg(TOOLS[0], 14) + 'Compare'; c.onclick = function (e) { e.stopPropagation(); if (now === 'compare') close(); else open('compare'); }; u.insertBefore(c, u.firstChild ? u.firstChild.nextSibling : null); }
  }
  D.addEventListener('keydown', function (e) { if (e.key === 'Escape' && now && !/INPUT|TEXTAREA|SELECT/.test((D.activeElement || {}).tagName || '')) close(); });
  place(); setInterval(place, 900);
  root.JHChartTools = { open: open, close: close, tools: TOOLS, now: function () { return now; }, compareUrl: compareUrl };
  var m = /[?&]tool=([a-z]+)/.exec(root.location.search); if (m) setTimeout(function () { open(m[1]); }, 1200);
})(typeof window !== 'undefined' ? window : this);
