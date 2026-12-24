/* jh-reskin-skip
 * jh-fold.js - what an older page held, on the page that now covers its subject.
 *
 * Khalid, 2026-12-24: "I think you should fold all the weak pages with little data and we should consolidate the system".
 * config/folded-pages.json names every folded page and the place it went to; config/folded-parts.json says what each part
 * is. At deploy scripts/fold_pages.py writes a short forward over the old address and puts this file, with the list of
 * parts, on the page that took it in.
 *
 * It adds one row of buttons under the page's heading, one per part. A button opens the part in place: the old page's
 * picture (jh-engine-view.js), its long view since 1996 where this page has no such line (jh-long-history.js), and every
 * figure its engines wrote (jh-engine-data.js). Nothing is read before a button is pressed. ?part=<id> opens a part from
 * a link, a menu or an old bookmark. It computes nothing and changes nothing of the page's own.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else { root.JHFold = api; api.boot(root); }
})(typeof window !== 'undefined' ? window : this, function () {
  'use strict';
  var VERSION = '1.0.2';
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  /* ?part=<id>, also as #part=<id> */
  function wanted(search, hash) { var m = /(?:[?&#])part=([a-z0-9-]+)/.exec(String(search || '')) || /(?:^#|&)part=([a-z0-9-]+)/.exec(String(hash || '')); return m ? m[1] : ''; }
  function searchWith(search, id) {
    var rest = String(search || '').replace(/^\?/, '').split('&').filter(function (x) { return x && !/^part=/.test(x); });
    if (id) rest.push('part=' + id);
    return rest.length ? '?' + rest.join('&') : '';
  }
  function docsOf(p) {
    return (p.docs || []).map(function (r) {
      var key = r[0], d = { key: key, engine: r[1] || '', name: r[2] || '' };
      return d;
    });
  }

  var CSS = '.jhf{all:initial;display:block;scroll-margin-top:64px;box-sizing:border-box;width:100%;max-width:1400px;margin:12px auto 18px;padding:0 16px;clear:both;grid-column:1/-1;flex:1 1 100%;font:13px/1.45 "IBM Plex Sans",Inter,system-ui,-apple-system,"Segoe UI",sans-serif;color:#dfe2e8;text-align:left}'
    + '.jhf *{box-sizing:border-box}.jhf-bar{display:flex;flex-wrap:wrap;gap:6px;align-items:center}.jhf-bar>span{font-size:12px;color:#a9adb7;margin-right:4px}'
    + '.jhf-bar button{all:unset;box-sizing:border-box;cursor:pointer;font-size:12.5px;line-height:1.3;color:#dfe2e8;background:#101217;border:1px solid #23262f;border-radius:14px;padding:5px 12px}'
    + '.jhf-bar button:hover{border-color:#5b8cff}.jhf-bar button:focus-visible{outline:2px solid #5b8cff;outline-offset:1px}.jhf-bar button[aria-expanded=true]{background:#1b2a4d;border-color:#5b8cff;color:#fff}'
    + '.jhf-part{display:none;margin-top:12px;border:1px solid #23262f;border-radius:10px;background:#0b0c0e;padding:14px 0 6px}.jhf-part.on{display:block}'
    + '.jhf-h{display:flex;gap:12px;justify-content:space-between;align-items:flex-start;padding:0 16px}.jhf-h h2{all:unset;display:block;font-size:18px;font-weight:600;line-height:1.3;color:#dfe2e8}.jhf-h p{margin:3px 0 0;font-size:13px;color:#a9adb7}'
    + '.jhf-h button{all:unset;cursor:pointer;flex:none;font-size:12px;color:#a9adb7;padding:4px 10px;border:1px solid #23262f;border-radius:6px}.jhf-h button:hover{color:#fff;border-color:#5b8cff}'
    + '.jhf-msg{padding:8px 16px;color:#a9adb7}.jhf-note{padding:4px 16px 0;margin:0;font-size:12.5px;color:#a9adb7}.jhf-long,.jhf-data{padding:0 16px}.jhf-long>details>summary{cursor:pointer;color:#dfe2e8;padding:8px 0;font-weight:600}'
    + '@media(max-width:560px){.jhf{padding:0 10px}.jhf-bar{flex-wrap:nowrap;overflow-x:auto;-webkit-overflow-scrolling:touch;padding-bottom:4px}.jhf-bar button{flex:none}.jhf-bar>span{flex:none}}';

  function arrived(win) {
    /* a page that rewrites its own address while it draws (the company page does) drops the part: read the address it was opened with */
    try { var u = new win.URL(win.performance.getEntriesByType('navigation')[0].name); return u.pathname === win.location.pathname ? wanted(u.search, u.hash) : ''; } catch (e) { return ''; }
  }

  function ready(win, name, src) {
    /* the kit another script of the page is already bringing, or our own copy after a moment */
    return new Promise(function (ok) {
      var n = 0, asked = false;
      (function look() {
        if (win[name]) return ok(win[name]);
        n++;
        if (!asked && (n > 12 || (n > 1 && !win.document.querySelector('script[src*="' + src.slice(1, -3) + '"],script[src*="jh-engine-pages"],script[src*="sidebar.js"],script[src*="jh-wire"]')))) {
          asked = true; var s = win.document.createElement('script'); s.src = src; s.async = true; s.onerror = function () { ok(null); }; win.document.head.appendChild(s);
        }
        if (n > 80) return ok(null);
        win.setTimeout(look, 100);
      })();
    });
  }

  function fill(win, st, p, box) {
    var doc = win.document, pic = box.querySelector('.jhf-pic'), msg = box.querySelector('.jhf-msg');
    var view = p.view ? ready(win, 'JHEngineView', '/jh-engine-view.js').then(function (E) { return E && E.show ? E.show(win, p.from, pic) : 'kit not read'; }) : Promise.resolve('no view');
    return view.then(function (how) {
      st.state[p.id] = how;
      var data = docsOf(p); msg.textContent = how === 'drawn' ? '' : data.length ? '' : 'Its engine has published nothing to show right now.'; msg.style.display = msg.textContent ? '' : 'none';
      var jobs = [];
      jobs.push(ready(win, 'JHLongHistory', '/jh-long-history.js').then(function (L) {
        if (!L || !L.specsFor || !L.mount) return;
        var mine = L.specsFor(st.home).map(function (s) { return s.key; }), specs = L.specsFor(p.from).filter(function (s) { return mine.indexOf(s.key) < 0; });
        if (!specs.length) return;
        var host = box.querySelector('.jhf-long'), det = doc.createElement('details'), done = false; det.innerHTML = '<summary>The long view since 1996: ' + esc(specs.slice(0, 3).map(function (s) { return s.name; }).join(', ')) + (specs.length > 3 ? ' and ' + (specs.length - 3) + ' more' : '') + '</summary><div></div>';
        det.addEventListener('toggle', function () { if (det.open && !done) { done = true; var h = det.querySelector('div'); h.id = 'jh-long-' + p.id; L.mount(win, h, specs); } }); host.appendChild(det);
      }));
      if (data.length) jobs.push(ready(win, 'JHEngineData', '/jh-engine-data.js').then(function (J) {
        if (!J || !J.mount) return;
        data.forEach(function (d) { if (!d.name) d.name = J.docName(d.key); if (!/^data\//.test(d.key)) d.url = 'https://justhodl-data-proxy.raafouis.workers.dev/' + d.key; });
        var h = doc.createElement('div'); h.id = 'jh-data-' + p.id; h.setAttribute('data-jed', 'fold'); box.querySelector('.jhf-data').appendChild(h);
        J.mount(win, h, { docs: data, closed: how === 'drawn', lede: how === 'drawn' ? 'Every figure behind this part, in full tables:' : 'Every figure of this part, in full tables:' });
      }));
      return Promise.all(jobs);
    });
  }

  function boot(win) {
    if (!win || !win.document || win.__jhFold) return;
    var doc = win.document;
    function go() {
      var tag = doc.getElementById('jh-folds'), list; if (!tag) return;
      try { list = JSON.parse(tag.textContent); } catch (e) { return; }
      var parts = (list && list.parts) || []; if (!parts.length) return;
      var st = win.__jhFold = { version: VERSION, home: list.home, parts: parts, open: '', state: {} };
      var css = doc.createElement('style'); css.id = 'jhf-css'; css.textContent = CSS; doc.head.appendChild(css);
      var bar = doc.createElement('section'); bar.className = 'jhf'; bar.id = 'jh-parts'; bar.setAttribute('data-jh-chrome', '1'); bar.setAttribute('aria-label', 'More on this subject');
      bar.innerHTML = '<div class="jhf-bar"><span>Also here:</span>' + parts.map(function (p) { return '<button type="button" data-part="' + esc(p.id) + '" aria-expanded="false"' + (p.asks ? ' title="' + esc(p.asks) + '"' : '') + '>' + esc(p.name) + '</button>'; }).join('') + '</div>' +
        parts.map(function (p) { return '<div class="jhf-part" id="part-' + esc(p.id) + '" role="region" aria-label="' + esc(p.name) + '"></div>'; }).join('');
      function open(id, jump) {
        var p = parts.filter(function (x) { return x.id === id; })[0]; if (!p) id = '';
        st.open = id;
        [].forEach.call(bar.querySelectorAll('.jhf-bar button'), function (b) { b.setAttribute('aria-expanded', b.getAttribute('data-part') === id ? 'true' : 'false'); });
        [].forEach.call(bar.querySelectorAll('.jhf-part'), function (x) { x.className = 'jhf-part' + (x.id === 'part-' + id && id ? ' on' : ''); });
        try { win.history.replaceState(win.history.state, '', win.location.pathname + searchWith(win.location.search, id) + String(win.location.hash || '').replace(/^#part=[a-z0-9-]+$/, '')); } catch (e) {}
        if (!p) return null;
        var box = bar.querySelector('#part-' + id);
        if (!box.firstChild) {
          box.innerHTML = '<div class="jhf-h"><div><h2 data-jh-no-badge="1">' + esc(p.name) + '</h2>' + (p.asks ? '<p>' + esc(p.asks) + '</p>' : '') + '</div><button type="button" data-shut="1">Close</button></div>' + (p.note ? '<p class="jhf-note">' + esc(p.note) + '</p>' : '') + '<div class="jhf-pic"></div><div class="jhf-msg">Loading\u2026</div><div class="jhf-long"></div><div class="jhf-data"></div>';
          st.state[id] = 'loading'; fill(win, st, p, box).then(function () { st.ready = id; });
        }
        /* on a phone the row of names scrolls sideways: bring the chosen one into it without moving the page */
        var row = bar.querySelector('.jhf-bar'), on = row.querySelector('[data-part="' + id + '"]');
        if (on && row.scrollWidth > row.clientWidth) row.scrollLeft = Math.max(0, on.offsetLeft - row.offsetLeft - 24);
        if (jump) win.setTimeout(function () { try { bar.scrollIntoView({ block: 'start' }); } catch (e) {} }, 60);
        return p;
      }
      bar.addEventListener('click', function (e) {
        var b = e.target.closest && e.target.closest('button'); if (!b || !bar.contains(b)) return;
        if (b.hasAttribute('data-part')) open(st.open === b.getAttribute('data-part') ? '' : b.getAttribute('data-part'));
        else if (b.hasAttribute('data-shut')) open('');
      });
      win.addEventListener('hashchange', function () { var w = wanted('', win.location.hash); if (w && w !== st.open) open(w, true); });
      st.show = function (id) { return open(id, true); };
      function set() { var E = win.JHEngineView; if (E && E.place) E.place(doc, bar); else { var h = doc.querySelector('main h1,h1'), at = h && (h.closest('header') || h); if (at && at.parentNode) at.parentNode.insertBefore(bar, at.nextSibling); else doc.body.insertBefore(bar, doc.body.firstChild); } st.placed = true; }
      ready(win, 'JHEngineView', '/jh-engine-view.js').then(function () {
        set(); var w = wanted(win.location.search, win.location.hash) || arrived(win); if (w) open(w, true);
        /* a page that draws itself again after its data arrives can throw the row away: put it back */
        var n = 0, iv = win.setInterval(function () { if (++n > 16) win.clearInterval(iv); if (!doc.contains(bar) || (doc.body.firstElementChild === bar && doc.querySelector('h1'))) set(); }, 1500);
      });
    }
    if (doc.readyState === 'loading') doc.addEventListener('DOMContentLoaded', go); else go();
  }
  return { VERSION: VERSION, boot: boot, wanted: wanted, searchWith: searchWith, arrived: arrived, docsOf: docsOf };
});
