// The crisis alarm's strip on Today, on the lists that suggest buys and on a stock's own page: the level, the day it began and every reading. Only red flashes.
import { alarm as core } from 'site:crisis-alarm';
import { useDoc } from './lib/net.js';
import { buzz } from './lib/native.js';
import { openPage } from './lib/go.js';
import * as A from './lib/alarm.js';

export const openAlarm = () => { buzz(); openPage('/crisis-alarm.html', 'Crisis alarm'); };
export function Alarm({ on = true }) {
  const every = on ? 900000 : 0, [d, s] = useDoc(A.DOC, { every }), [g] = useDoc(A.GATE, { every }); if (!d && !s.err) return <div class="ca wait" />;
  const x = A.read(core, d, g);
  return <button class={'ca' + (x.red ? ' red' : '')} data-level={x.level == null ? 'none' : x.level} style={{ '--ca': x.tone }} onClick={openAlarm} role={x.red ? 'alert' : undefined}>
    <span class="ca1"><b>{x.name}</b><em>{x.since}</em></span>{x.act ? <span class="ca2">{x.act}</span> : null}
    <span class="ca3">{x.inputs.map((i) => <i key={i.n} class={i.bad ? 'bad' : ''}>{i.n} <u>{i.s}</u></i>)}</span>{x.cash ? <span class="ca4">{x.cash}</span> : null}</button>;
}
