/* jh-ai-assistant-card.js 1.0.0 (Dec 27 2026): the third score on ai-progress.html, how often the assistant answers its fixed test right.
   The test runs on his own computer, so its score is only known inside the Windows app (window.jhDesktop.assistant). */
(function () {
  'use strict';
  var A = window.jhDesktop && window.jhDesktop.assistant, el = document.getElementById('tab-as-sub'); if (!A || !el) return;
  A.state().then(function (s) {
    if (!s) return; var t = s.test && s.test.last, f = s.test && s.test.first;
    el.textContent = t ? t.ok + ' of ' + t.of + ' right on its test' + (f && f.at !== t.at ? ', ' + f.ok + ' on its first day' : '') : s.model && s.model.here ? 'no test taken here yet' : 'not set up on this computer yet';
  }).catch(function () {});
})();
