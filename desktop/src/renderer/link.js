'use strict';
const $ = (id) => document.getElementById(id);
const say = (t) => { $('say').textContent = t; };
window.jhLink.onState((s) => {
  if (s && s.linked) {
    $('title').textContent = 'Connected'; $('how').textContent = 'This computer is allowed. JustHodl opens here without a sign-in from now on.';
    $('num').textContent = '\u2713'; $('usual').hidden = true; $('code').hidden = true; say('This window closes by itself.'); return;
  }
  $('num').textContent = s && s.number ? s.number.replace(/(\d{3})(\d{3})/, '$1 $2') : '\u00a0';
  if (s && s.refused) { $('how').textContent = 'This computer was turned down on the phone.'; say('It can ask again tomorrow, or use a code by e-mail.'); }
});
for (const id of ['later', 'back']) $(id).addEventListener('click', () => window.jhLink.close());
document.addEventListener('keydown', (e) => { if (e.key === 'Escape') window.jhLink.close(); });
$('mail').addEventListener('click', async () => {
  $('mail').disabled = true; say('Sending\u2026');
  const r = await window.jhLink.sendCode(); $('mail').disabled = false;
  if (!r || !r.ok) return say(r && r.status === 429 ? 'Several codes were sent already. Use the newest one, or wait an hour.' : 'The e-mail could not be sent. Try again in a moment.');
  $('usual').hidden = true; $('code').hidden = false; say('The code is on its way. It works for 15 minutes.'); $('c').focus();
});
$('code').addEventListener('submit', async (e) => {
  e.preventDefault(); say('One moment\u2026');
  const r = await window.jhLink.useCode($('c').value);
  if (!r || !r.ok) say('That code is not right or has run out.');
});
window.jhLink.ready();
