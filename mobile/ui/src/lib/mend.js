// The site no longer knows this phone (its key was changed, or the cookie is lost) while the owner is still signed in here: the
// app asks for a new cookie by itself, with the sign-in it already holds. Nobody has to sign in again for it (Khalid,
// 2026-12-25: "Yes, replace the pass"). One try at a time, and at most one a minute.
export function mender({ owns, token, session, now = () => Date.now(), wait = 60000 }) {
  let going = null, at = -Infinity;
  return function mend() {
    if (going) return going;
    if (!owns() || now() - at < wait) return Promise.resolve(false);
    at = now();
    going = Promise.resolve().then(token).then((t) => (t ? session(t) : null)).then((r) => !!r && r.status === 200, () => false).finally(() => { going = null; });
    return going;
  };
}
