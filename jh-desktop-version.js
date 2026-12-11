/* JustHodl desktop app: shows the newest published version next to the Download button on downloads.html.
   Reads the same update feed (latest.yml) that installed apps check, so the page and the apps always agree. */
(function () {
  var el = document.getElementById('dl-ver');
  if (!el) return;
  var url = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/data/desktop/latest.yml';
  fetch(url, { cache: 'no-store' }).then(function (r) { return r.ok ? r.text() : ''; }).then(function (t) {
    var v = (t.match(/^version:\s*([\w.\-]+)/m) || [])[1];
    var d = (t.match(/^releaseDate:\s*'?([^'\n]+)'?/m) || [])[1];
    if (!v) return;
    var when = '';
    if (d) { var dt = new Date(d); if (!isNaN(dt)) when = ' · released ' + dt.toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric' }) + ' ' + dt.toLocaleTimeString(undefined, { hour: 'numeric', minute: '2-digit' }); }
    el.textContent = 'Version ' + v + when + ' · installed apps update themselves';
  }).catch(function () {});
})();
