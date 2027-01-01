// The pieces every list of the Markets screen is made of.
import { buzz } from './lib/native.js';
import { pct, tone } from './lib/fmt.js';
import { learn } from './lib/market.js';
import { share } from './lib/marks.js';
import { openChart } from './chart.jsx';

export const Spans = ({ of, v, set }) => <div class="pills tight">{of.map((w) => <button key={w} class={w === v ? 'on' : ''} onClick={() => { buzz(); set(w); }}>{w}</button>)}</div>;
export const chartOf = (s, n) => () => { learn(s, n); openChart(s, n); };
// One line of a ranked list: the name, what it did, and a bar from the middle, to the right when it rose and to the left when it fell.
export const Bar = ({ n, sub, v, say, max, go, lead, t, flip }) => { const w = share(v, max); return <button class={'row io' + (lead ? ' lead' : '')} disabled={!go} onClick={go}><span class="m"><b>{n}</b>{sub ? <small>{sub}</small> : null}</span><span class="r"><b class={'n ' + (t || tone(v))}>{say || pct(v, 1)}</b><i class="two"><u style={{ width: w + '%', left: v < 0 ? 50 - w + '%' : '50%', background: v < 0 !== !!flip ? 'var(--dn)' : 'var(--up)', opacity: v == null ? 0 : 1 }} /></i></span></button>; };
