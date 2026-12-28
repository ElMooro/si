// "Update to 2.0.50": the part of the app that Android puts in and he confirms, offered where it is needed (lib/renew.js).
import { useEffect } from 'preact/hooks';
import { useSignal } from './lib/store.js';
import { buzz } from './lib/native.js';
import { askShell, putOn, waits } from './lib/renew.js';
export function Newer({ why = 'A new version of the app is ready. Android asks you once to confirm it.' }) {
  const n = useSignal(waits); useEffect(() => { askShell(); }, []);
  return n ? <div class="sec"><div class="card pad" style="border-color:rgba(255,193,69,.5)"><b class="goldc">Version {n.version} is ready</b><p class="mut" style="margin:4px 0 14px">{why}</p><button class="btn gold" onClick={() => { buzz('ok'); putOn(); }}>Update now</button></div></div> : null;
}
