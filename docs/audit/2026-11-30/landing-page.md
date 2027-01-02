# The landing page (2026-11-30)

Khalid, 2026-11-29 20:42 ET: "replace justhodl.ai landing page with a black blank page that says justhodl.ai in shiny
gold. and a facebook, google, login ... i dont wanna get locked out of it".

## What was built

- `jh-landing.js` and `jh-landing.css`, loaded in the head of `index.html`. With no sign-in held in the browser the
  script puts the class `jh-landing-on` on `<html>`: a black page, "justhodl.ai" in moving gold, and five ways in -
  Google, Facebook, an e-mail with its password, a sign-in link by e-mail, and a link to set a new password. With a
  sign-in held it does nothing: `index.html` is the command desk as before. Nothing of the desk was moved, renamed or
  removed. Signing out on the desk brings the landing page back.
- Each way works through the site's own sign-in code when the script library has loaded, and straight against the
  sign-in service when it has not. A fault in the landing script turns the landing page off rather than hiding the
  site.
- No address, name or password is written in any file. Who somebody is, is told by the account they sign in to. A
  password is set by its owner through "Set or reset password". Nobody is accepted by the name on a Facebook account.

## Proof

`ops_7072_landing_page_live_proof.py` (read-only, re-runnable; every sign-in it tries is made up), 2026-11-30 02:13
UTC: 16 checks, 0 failed. Black page, the name in gold, the ways in, at desktop and phone size; a made-up e-mail and
password answered in plain words; Google's button reaches Google's sign-in page; with the script library blocked the
page and its e-mail sign-in still answer; a browser holding a sign-in gets the command desk.

## Found

- Facebook is not switched on at the sign-in service (Supabase): its button says so. It needs a Facebook app's ID
  and secret entered there.
- The landing page covers the home page. Every other page still opens by its own link without signing in.

## Taking it back

Remove the two lines for `jh-landing.css` and `jh-landing.js` from the head of `index.html`.
