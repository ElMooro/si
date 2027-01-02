/* jh-ticker-pop.js 1.1.0 -- a click on any ticker opens it in the full chart, in a window over the page.
   Khalid, 2026-12-26: "when i click on any tickers it should pop up in full chart".
   JHTicker.open('NASDAQ:AAPL', { name: 'Apple', list: [{ s, n }] }) opens the chart; the list gives the arrows their next ticker.
   A ticker with no data opens a card that says why instead of an empty chart. Any element with data-tick="SYMBOL" opens by itself.
   jh-reskin-skip */
(function (root) {
  'use strict';
  if (root.JHTicker) return;
  var doc = root.document, box = null, back = null, L = [], at = -1, NAMES = null, look = null;
  var DARK = '#0b0c0f';
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function css() {
    if (doc.getElementById('jh-tk-css')) return;
    var s = doc.createElement('style'); s.id = 'jh-tk-css';
    s.textContent = '#jh-tk{position:fixed;inset:0;z-index:2147483000;background:rgba(0,0,0,.72);display:flex;padding:22px;box-sizing:border-box;font-family:Inter,system-ui,sans-serif}#jh-tk *{box-sizing:border-box}' +
      '#jh-tk .w{flex:1;display:flex;flex-direction:column;min-width:0;background:' + DARK + ';border:1px solid #2b303b;border-radius:12px;overflow:hidden;box-shadow:0 20px 70px #000}' +
      '#jh-tk .h{display:flex;align-items:center;gap:8px;padding:8px 10px 8px 14px;border-bottom:1px solid #1f232c;color:#e8ebf1;min-width:0}' +
      '#jh-tk .h b{font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:46%}#jh-tk .h span{flex:1;font-size:12.5px;color:#a6acb8;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-width:0}' +
      '#jh-tk button,#jh-tk .h a{flex:none;min-width:34px;height:32px;padding:0 11px;border-radius:8px;border:1px solid #2b303b;background:#14171e;color:#e8ebf1;font:600 13px/30px Inter,system-ui,sans-serif;cursor:pointer;text-decoration:none;text-align:center}#jh-tk button:hover,#jh-tk .h a:hover{border-color:#4da3ff}#jh-tk button[disabled]{opacity:.35;cursor:default}' +
      '#jh-tk iframe{flex:1;width:100%;border:0;background:#000;min-height:0}#jh-tk .no{flex:1;display:flex;align-items:center;justify-content:center;padding:24px;overflow:auto}#jh-tk .no div{max-width:560px;color:#c3c8d2;font-size:15px;line-height:1.55}#jh-tk .no h3{margin:0 0 4px;font-size:22px;color:#fff;overflow-wrap:anywhere}#jh-tk .no p{margin:12px 0 0}' +
      '[data-tick]{cursor:pointer}@media(max-width:820px){#jh-tk{padding:0}#jh-tk .w{border-radius:0;border:0}#jh-tk .h{padding:6px 6px 6px 10px;gap:5px}#jh-tk .h b{max-width:38%}#jh-tk .full{display:none}}';
    doc.head.appendChild(s);
  }
  /* the library knows every ticker of his lists: its name, whether it has data, and if not why */
  function names() {
    if (look) return look;
    look = root.fetch('/data/watch-barometers/names.json').then(function (r) { if (!r.ok) throw 0; return r.json(); }).then(function (d) {
      NAMES = { by: {}, why: d.why || [] }; d.rows.forEach(function (r) { NAMES.by[r[0]] = r; }); return NAMES;
    }).catch(function () { look = null; return null; });
    return look;
  }
  function close() {
    if (!box) return; box.remove(); box = null; doc.removeEventListener('keydown', key, true); doc.documentElement.style.overflow = '';
    if (back && back.focus) try { back.focus({ preventScroll: true }); } catch (e) {}
  }
  function key(e) { if (e.key === 'Escape') { e.stopPropagation(); e.preventDefault(); close(); } }
  function go(k) { if (k >= 0 && k < L.length) { at = k; show(L[k]); } }
  function show(t) {
    if (root.JHNames && root.JHNames.tn) t.n = root.JHNames.tn(t.s, t.n);      /* the name he gave it */
    var W = box.querySelector('.w'), live = t.live !== false, own = root.jhApp && root.jhApp.openChart;
    W.innerHTML = '<div class="h"><b>' + esc(t.s) + '</b><span>' + esc(t.n || '') + '</span>' + (L.length > 1 ? '<button type="button" data-a="p" aria-label="Previous ticker"' + (at > 0 ? '' : ' disabled') + '>‹</button><button type="button" data-a="n" aria-label="Next ticker"' + (at < L.length - 1 ? '' : ' disabled') + '>›</button>' : '') +
      (live ? own ? '<button type="button" class="full" data-a="own">Own tab</button>' : '<a class="full" target="_blank" rel="noopener" href="/chart.html?symbol=' + encodeURIComponent(t.s) + '">Own tab</a>' : '') + '<button type="button" data-a="x" aria-label="Close">✕</button></div>' +
      (live ? '' : '<div class="no"><div><h3>' + esc(t.n || t.s) + '</h3><span style="color:#8a91a0">' + esc(t.s) + '</span><p>There is no chart to open: this ticker has no data in JustHodl.</p><p>' + esc(t.why || 'No free source with matching numbers was found.') + '</p></div></div>');
    if (live) { var f = doc.createElement('iframe'); f.title = 'Chart of ' + t.s; f.src = '/chart.html?symbol=' + encodeURIComponent(t.s); W.appendChild(f); }
    var x = W.querySelector('[data-a=x]'); if (x) x.focus({ preventScroll: true });
    box.setAttribute('data-sym', t.s); box.setAttribute('data-live', live ? 1 : 0);
  }
  function open(s, o) {
    o = o || {}; css(); back = doc.activeElement;
    if (!box) {
      box = doc.createElement('div'); box.id = 'jh-tk'; box.setAttribute('role', 'dialog'); box.setAttribute('aria-modal', 'true'); box.setAttribute('aria-label', 'Chart'); box.innerHTML = '<div class="w"></div>'; doc.body.appendChild(box); doc.documentElement.style.overflow = 'hidden';
      box.addEventListener('click', function (e) {
        var b = e.target.closest && e.target.closest('[data-a]'), a = b && b.getAttribute('data-a');
        if (e.target === box || a === 'x') close(); else if (a === 'p') go(at - 1); else if (a === 'n') go(at + 1); else if (a === 'own') { root.jhApp.openChart(L[at].s); close(); }
      });
      doc.addEventListener('keydown', key, true);
    }
    L = (o.list || []).map(function (t) { return typeof t === 'string' ? { s: t } : t; }); at = -1;
    L.some(function (t, i) { if (t.s === s) { at = i; return true; } return false; });
    if (at < 0) { L = [{ s: s }]; at = 0; }
    var t = L[at]; if (o.name && !t.n) t.n = o.name; if (o.live === false) t.live = false; if (o.why) t.why = o.why;
    if (t.live === false && !t.why || o.check) {                            // ask the library before an empty chart opens
      box.querySelector('.w').innerHTML = '<div class="h"><b>' + esc(s) + '</b><span></span><button type="button" data-a="x" aria-label="Close">✕</button></div>';
      names().then(function (N) { if (!box) return; L.forEach(fill.bind(null, N)); show(t); });
    } else show(t);
  }
  function fill(N, t) {
    var r = N && N.by[t.s]; if (!r) return;
    t.n = t.n || r[1]; if (t.live == null && !r[6]) t.live = false; if (!r[6]) { t.live = false; t.why = t.why || N.why[r[7]] || ''; }
  }
  doc.addEventListener('click', function (e) {
    var a = e.target.closest && e.target.closest('[data-tick]'); if (!a || e.defaultPrevented) return;
    e.preventDefault(); var g = a.closest('[data-ticks]'), l = g ? [].map.call(g.querySelectorAll('[data-tick]'), function (x) { return { s: x.getAttribute('data-tick'), n: x.getAttribute('data-tn') || '', live: x.hasAttribute('data-dead') ? false : undefined }; }) : null;
    open(a.getAttribute('data-tick'), { name: a.getAttribute('data-tn'), list: l, live: a.hasAttribute('data-dead') ? false : undefined, check: a.hasAttribute('data-check') });
  });
  root.JHTicker = { open: open, close: close, names: names };
})(window);
