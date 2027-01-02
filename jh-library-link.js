/* jh-library-link.js 1.0.0: a one-line link from a provider's desk page to that provider's full listing in the data
 * library (library.html?p=<provider>), where every one of its series sits by category with search, a quick view and
 * the chart. Khalid, 2026-12-12: "ecb engine and page should have every single data from ecb on it where I can easily
 * find it, view it and open it on chart, fred, same thing".
 * Use: <script src="/jh-library-link.js" data-p="ecb" data-name="ECB" defer></script>
 */
(function () {
  'use strict';
  var me = document.currentScript || document.querySelector('script[src*="jh-library-link.js"]');
  if (!me) return;
  var slug = me.getAttribute('data-p'), name = me.getAttribute('data-name') || slug;
  if (!slug || !/^[a-z0-9-]+$/.test(slug)) return;
  function put() {
    if (document.getElementById('jh-library-link')) return;
    var a = document.createElement('a');
    a.id = 'jh-library-link';
    a.href = '/library.html?p=' + slug;
    a.textContent = 'Every ' + name + ' series, by category, with search and chart: open the data library ›';
    a.setAttribute('style', 'display:block;box-sizing:border-box;width:100%;padding:7px 16px;background:#17150E;color:#F0B429;' +
      'border-bottom:1px solid #3A3628;font:12px/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;text-decoration:none;' +
      'overflow-wrap:anywhere;position:relative;z-index:5');
    document.body.insertBefore(a, document.body.firstChild);
  }
  if (document.body) put(); else document.addEventListener('DOMContentLoaded', put);
})();
