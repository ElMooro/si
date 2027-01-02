'use strict';
// Khalid, 2026-11-29: "replace justhodl.ai landing page with a black blank page that says justhodl.ai in shiny gold. and a facebook,
// google, login ... i dont wanna get locked out of it". With nobody signed in, the landing page is that black page and the ways in;
// with a sign-in held in the browser it is the command desk it always was. No address, name or password is written in the site.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const L = require('../jh-landing.js');
const JS = read('jh-landing.js'), CSS = read('jh-landing.css'), HTML = read('index.html');

const storage = (obj) => ({ length: Object.keys(obj).length, key: (i) => Object.keys(obj)[i], getItem: (k) => obj[k] });

test('a sign-in held in the browser is recognised, and nothing else is', () => {
  const s = { access_token: 'a', refresh_token: 'r', expires_at: 1 };
  assert.deepEqual(L.heldSession(storage({ 'sb-abc123-auth-token': JSON.stringify(s) })), s);
  assert.deepEqual(L.heldSession(storage({ other: '1', 'sb-abc123-auth-token': JSON.stringify({ currentSession: s }) })), s);      // the older shape
  for (const bad of [{}, { 'sb-abc123-auth-token': 'not json' }, { 'sb-abc123-auth-token': '{"access_token":"a"}' }, { 'sb-abc123-auth-token': 'null' }, { 'something-else': JSON.stringify(s) }]) {
    assert.equal(L.heldSession(storage(bad)), null);
  }
  assert.equal(L.heldSession({ get length() { throw new Error('storage refused'); } }), null);
  assert.equal(L.storageKey('https://abc123.supabase.co'), 'sb-abc123-auth-token');
  assert.equal(L.storageKey(''), null);
});

test('coming back from Google, Facebook or a link in an e-mail is read from the address', () => {
  assert.equal(L.returning({ hash: '#access_token=a&refresh_token=r&expires_in=3600&token_type=bearer', search: '' }), 'return');
  assert.equal(L.returning({ hash: '#access_token=a&refresh_token=r&type=recovery', search: '' }), 'recovery');
  assert.equal(L.returning({ hash: '', search: '?code=xyz' }), 'return');
  assert.equal(L.returning({ hash: '#error=access_denied&error_description=No', search: '' }), 'return');
  assert.equal(L.returning({ hash: '#hd-main', search: '?add=bonds' }), null);
  const s = L.fromHash('#access_token=a&refresh_token=r&expires_in=600&token_type=bearer&type=recovery', 1000000);
  assert.deepEqual(s, { access_token: 'a', refresh_token: 'r', token_type: 'bearer', expires_in: 600, expires_at: 1600, type: 'recovery' });
  assert.equal(L.fromHash('#access_token=a'), null);                       // half a sign-in is none
  assert.deepEqual(L.fromHash('#error=x&error_description=Provider+is+not+enabled'), { error: 'Provider is not enabled' });
});

test('what the sign-in service says is put in plain words', () => {
  assert.match(L.plain('Invalid login credentials'), /do not match an account/);
  assert.match(L.plain('Email not confirmed'), /has not been confirmed/);
  assert.match(L.plain('email rate limit exceeded'), /Too many tries/);
  assert.match(L.plain('Unsupported provider: provider is not enabled'), /not switched on/);
  assert.match(L.plain('Failed to fetch'), /did not answer/);
  assert.match(L.plain(''), /did not work/);
});

test('the landing page offers every way in, and writes no address, name or password', () => {
  for (const id of ['jl-google', 'jl-facebook', 'jl-form', 'jl-email', 'jl-password', 'jl-signin', 'jl-link', 'jl-reset', 'jl-new', 'jl-say']) assert.ok(JS.includes('id="' + id + '"'), id);
  assert.ok(JS.includes('<h1 class="jl-name">justhodl.ai</h1>'));
  assert.ok(JS.includes('autocomplete="username"') && JS.includes('autocomplete="current-password"') && JS.includes('autocomplete="new-password"'));
  // five ways: Google, Facebook, password, a link by e-mail, a new password by e-mail
  for (const call of ['/auth/v1/authorize?provider=', '/auth/v1/token?grant_type=password', '/auth/v1/otp?redirect_to=', '/auth/v1/recover?redirect_to=', '/auth/v1/user']) assert.ok(JS.includes(call), call);
  // each works through the site's own sign-in code when it has loaded, and straight against the service when it has not
  assert.ok(JS.includes('s.signInWithGoogle()') && JS.includes('s.signInWithFacebook()') && JS.includes('s.signInWithPassword(email, pw)'));
  assert.ok(/function site\(\) \{ return win\.JustHodlAuth && win\.supabase && win\.supabase\.createClient \? win\.JustHodlAuth : null; \}/.test(JS));
  for (const text of [JS, CSS.replace(/@(keyframes|media)/g, '')]) assert.ok(!text.includes('@'), 'no address in the landing page');
  assert.ok(!/khalid|afouis|gmail/i.test(JS.replace(/\(Khalid, 2026-11-29\)/, '')) && !/password\s*[:=]\s*["'][^"']/.test(JS), 'nobody is told by a name, and no password is written');
  assert.ok(!/value="/.test(JS), 'no field is filled in for the visitor');
  assert.ok(!/<img|<svg/.test(JS), 'no logo of another company is drawn');
});

test('the landing page says the site is personal, under the name', () => {
  // Khalid, 2026-12-02: "This isnt a public website. This a personal website for personal use. Put that on the landing page"
  const say = 'This is a personal website for personal use. It is not a public website.';
  assert.ok(JS.includes('<h1 class="jl-name">justhodl.ai</h1>\' +') && JS.includes('<p class="jl-personal" id="jl-personal">' + say + '</p>'));
  assert.ok(JS.indexOf('jl-name') < JS.indexOf('jl-personal') && JS.indexOf('jl-personal') < JS.indexOf('id="jl-ways"'), 'between the name and the ways in');
  assert.ok(/#jh-landing \.jl-personal \{[^}]*text-align: center;[^}]*\}/.test(CSS));
});

test('a fault in the landing page never hides the site, and signing out brings it back', () => {
  assert.ok(/\} catch \(e\) \{\s*off\(\);/.test(JS), 'fail open');
  assert.ok(JS.includes('if (held && !wantsNewPassword() && !arrived) return;'), 'signed in: the desk, as always');
  assert.ok(JS.includes('s.onChange(function ()') && JS.includes('if (!held && !html.classList.contains("jh-landing-on")) on();'));
  assert.ok(JS.includes('win.location.replace(home())'));
  // a way in that is switched off at the service is marked, not followed into a page of code
  assert.ok(JS.includes('ask("/auth/v1/settings")') && JS.includes('ext[w[0]] === false') && JS.includes('if (btn && btn.getAttribute("data-off")) return say('));
});

test('the page is black with the name in moving gold, and hides the desk only while the landing page is on', () => {
  assert.ok(CSS.includes('jh-reskin-skip') && JS.includes('jh-reskin-skip'));
  assert.ok(/html\.jh-landing-on,\s*html\.jh-landing-on body \{ background: #000 !important; \}/.test(CSS));
  assert.ok(CSS.includes('html.jh-landing-on body > *:not(#jh-landing) { display: none !important; }'));
  assert.ok(CSS.includes('#jh-landing { display: none; }'), 'with the class off the file shows nothing');
  assert.ok(/background-clip: text; color: transparent/.test(CSS) && CSS.includes('animation: jl-shine') && CSS.includes('@keyframes jl-shine'));
  assert.ok(CSS.includes('@media (prefers-reduced-motion: reduce)'));
  const rules = CSS.split('}').filter((r) => r.includes('{') && !/^\s*(@|\/\*)/.test(r.trim()) && !/^\s*(from|to)\s*\{/.test(r.trim()));
  for (const r of rules) assert.ok(/jh-landing|jl-shine/.test(r.split('{')[0]), 'every rule is the landing page\'s own: ' + r.split('{')[0].trim().slice(0, 60));
});

test('index.html loads the landing page in its head, once, and the command desk under it is as it was', () => {
  const head = HTML.slice(0, HTML.indexOf('</head>'));
  assert.equal(HTML.split('/jh-landing.css?v=').length, 2);
  assert.equal(HTML.split('/jh-landing.js?v=').length, 2);
  assert.ok(head.includes('<link rel="stylesheet" href="/jh-landing.css?v=') && /<script src="\/jh-landing\.js\?v=\w+"><\/script>\s*$/.test(head), 'in the head, last, not deferred: it decides before the page is drawn');
  assert.ok(head.indexOf('/home.css') < head.indexOf('/jh-landing.css'));
  for (const kept of ['<title>Command Desk · JustHodl.AI</title>', '<main class="hd-wrap" id="hd-main">', 'id="jh-auth-slot" data-auth-slot', '<script src="/auth-config.js"></script>', '<script src="/auth.js"></script>', '<script src="/home.js" defer></script>']) {
    assert.equal(HTML.split(kept).length, 2, kept);
  }
});
