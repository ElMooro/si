/* jh-qe-note.js 1.0.1, jh-reskin-skip (the same colours as qe-qt.html): one line on the liquidity pages: what the Fed is doing with its bonds and whether the next QE is near. Reads data/qe-qt.json
   (justhodl-qe-qt). Khalid, 2027-01-02: "I want you to build an engine and page that tracks only QE and QT". Fills every [data-qe-note]; empty when there is no file. */
(function () {
  'use strict';
  var C = { QE: '#3987e5', QT: '#d95926', RES: '#199e70', TW: '#9085e9', STEADY: '#8a91a0' };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function html(d) {
    if (!d || !d.now || !d.now.line || !d.next) return '';
    return '<a href="/qe-qt.html" style="display:block;max-width:1208px;margin:10px auto;padding:10px 14px;box-sizing:border-box;border:1px solid #1f232c;border-radius:10px;background:#0b0c0f;color:#e8ebf1;text-decoration:none;font:400 13.5px/1.5 Inter,system-ui,sans-serif;text-align:left"><i style="display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:8px;background:' + (C[d.now.state] || C.STEADY) + '"></i><b>' + esc(d.now.line) + '</b> Is QE next? ' + esc(d.next.name) + '. <span style="color:#4da3ff">Open QE and QT</span></a>';
  }
  function start() {
    var q = document.querySelectorAll('[data-qe-note]'); if (!q.length) return;
    fetch('/data/qe-qt.json?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) { q.forEach(function (e) { e.innerHTML = html(d); }); }).catch(function () {});
  }
  if (typeof module !== 'undefined' && module.exports) { module.exports = { html: html }; return; }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
