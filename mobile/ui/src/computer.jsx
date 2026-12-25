// His computer, allowed from here (Khalid, 2026-12-25: "The desktop app shouldnt have no sign in bcs you are just complicating
// stuff"). The Windows app shows a number and waits; this phone, already signed in as the owner, shows the same one with a
// button. One tap, once. A computer on another network is only named: its number has to be typed, so a stranger's copy of the
// app can't be let in by a tap. The rule itself is kept by the site (justhodl-door/src/link.js), not here.
import { useEffect, useState } from 'preact/hooks';
import { open, stack, toast } from './lib/ui.jsx';
import { buzz, native } from './lib/native.js';
import { owns } from './lib/auth.js';

const spaced = (n) => String(n || '').replace(/(\d{3})(\d{3})/, '$1 $2');
async function ask(what, body) {
  const r = await native('post', { url: 'https://justhodl.ai/_door/link/' + what, method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });
  let j = {}; try { j = JSON.parse(r.body || '{}') || {}; } catch (e) { /* no words */ }
  return { status: r.status, body: j };
}
const seen = new Set();         // asked about already since the app was opened

function Allow({ first, close: x }) {
  const [n, setN] = useState(''), [b, busy] = useState(false), [after, setAfter] = useState(null), here = first && first.number, digits = n.replace(/\D/g, '');
  const go = async (body, said) => {
    busy(true);
    const r = await ask('answer', body).catch(() => ({ status: 0, body: {} })); busy(false);
    if (r.status === 200 && said) { buzz('ok'); x(); toast(said); return; }
    if (r.status === 200) { buzz('ok'); setAfter({ name: r.body.name || 'Your computer', id: r.body.id, at: 'wait' }); return; }
    toast(r.status === 404 ? 'No computer is waiting with that number.' : r.status === 409 ? 'Type the number your computer shows.' : r.status === 401 ? 'Sign in on this phone again first.' : 'No answer right now. Try again.');
  };
  // The computer collects the answer by itself every few seconds; this sheet says when it has.
  useEffect(() => {
    if (!after || after.at !== 'wait') return undefined;
    let on = true, k = 0;
    const t = setInterval(async () => {
      const r = await ask('connected', { id: after.id }).catch(() => null); if (!on) return;
      if (r && r.body.connected) { buzz('ok'); setAfter({ ...after, at: 'yes' }); } else if (++k > 30) setAfter({ ...after, at: 'late' });
    }, 3000);
    return () => { on = false; clearInterval(t); };
  }, [after]);
  if (after) return <div style="padding:0 var(--pad) 8px;text-align:center" role="status">
    <p style="font-size:22px;font-weight:650;margin:18px 0 8px">{after.at === 'yes' ? 'Connected' : 'Allowed'}</p>
    <p class="mut" style="margin-bottom:18px">{after.at === 'yes' ? `${after.name} opens JustHodl without a sign-in from now on.` : after.at === 'late' ? `${after.name} has not answered yet. Close JustHodl there and open it again. You don't have to allow it twice.` : `Connecting ${after.name}. This takes a few seconds.`}</p>
    <button class="btn line" onClick={x}>{after.at === 'wait' ? 'Close' : 'Done'}</button></div>;
  return <div style="padding:0 var(--pad) 8px">
    {here ? <><p class="mut">{first.name} wants to open JustHodl. Allow it only if your computer shows this number.</p>
      <p class="n goldc" style="font-size:40px;font-weight:650;text-align:center;margin:18px 0">{spaced(first.number)}</p>
      <button class="btn gold" disabled={b} onClick={() => go({ id: first.id })}>Allow</button><div style="height:10px" />
      <button class="btn line" disabled={b} onClick={() => go({ id: first.id, no: true }, 'Turned down.')}>Not my computer</button></>
      : <form onSubmit={(e) => { e.preventDefault(); if (digits.length === 6) go({ number: digits }); }}>
        <p class="mut" style="margin-bottom:14px">{first ? `${first.name} wants to open JustHodl from another network. If it is yours, type the number it shows.` : 'Open JustHodl on your computer. Type the number it shows.'}</p>
        <input class="fld n" inputmode="numeric" autocomplete="off" maxLength={7} placeholder="000 000" aria-label="Number on your computer" value={n} onInput={(e) => setN(e.target.value)} /><div style="height:12px" />
        <button class="btn gold" disabled={b || digits.length !== 6}>Allow</button></form>}
  </div>;
}
export const allowComputer = (first) => open(({ close: x }) => <Allow first={first} close={x} />, { low: true, title: 'Allow your computer', key: 'computer' });

let at = 0;
export async function lookForComputer() {
  if (!owns() || document.hidden || Date.now() - at < 15000 || stack.value.some((s) => s.key === 'computer')) return;
  at = Date.now();
  const r = await ask('waiting').catch(() => null), l = (r && r.status === 200 && r.body.asks) || [];
  // A computer elsewhere is not pushed at him: he can type its number under Account.
  const one = l.find((a) => a.number && !seen.has(a.id));
  if (one) { seen.add(one.id); buzz(); allowComputer(one); }
}
export function useComputer() {
  useEffect(() => {
    const go = () => { if (!document.hidden) setTimeout(lookForComputer, 1500); }, t = setInterval(lookForComputer, 60000);
    go(); document.addEventListener('visibilitychange', go);
    return () => { clearInterval(t); document.removeEventListener('visibilitychange', go); };
  }, []);
}
