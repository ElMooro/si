/* A coin's days before Yahoo and the bank: data/crypto-deep/<SYM>.json, written by justhodl-crypto-deep-history.
 *
 * Khalid 2026-12-17: "Why does eth history only goes back to 2017? It should go farther than that." ops 10200: Yahoo, the only
 * older history joined under the bank, starts every older coin on 2017-11-09 (bitcoin and litecoin on 2014-09-17). The engine
 * joins FMP, Bitfinex and Coin Metrics' community price (CC BY-NC 4.0, credited) below the bank, each checked to be the same coin.
 * Here the file is read, checked again against the bank (same rule as every outside series), and its volume put in the units of
 * the rows it sits under: a source's volume in coins becomes dollars or the other way round, decided on the days both carry.
 * Nothing is scaled beyond that unit change, so a single venue's volume stays that venue's.
 */
import { utcDay } from './warehouse-ohlc.js';

export const DEEP_PATH = "/data/crypto-deep/";
const NAMES = { f: "fmp", b: "bitfinex", c: "coinmetrics" };

export function deepSymbol(warehouseKey) {
  const m = /\/crypto-bars\/([A-Z0-9]{1,15})\.json\.gz$/.exec(String(warehouseKey || ""));
  return m ? m[1] : "";
}

export function deepRowsToBars(doc) {
  const out = [];
  for (const r of (doc && Array.isArray(doc.rows) ? doc.rows : [])) {
    if (!Array.isArray(r) || r.length < 5) continue;
    const t = Date.parse(String(r[0]) + "T00:00:00Z") / 1000;
    const o = +r[1], h = +r[2], l = +r[3], c = +r[4];
    if (!Number.isFinite(t) || !(c > 0) || !(o > 0) || !(h > 0) || !(l > 0)) continue;
    const v = r[5] == null ? null : +r[5];
    out.push({ time: t, open: o, high: h, low: l, close: c, value: Number.isFinite(v) && v >= 0 ? v : null, src: NAMES[r[6]] || "deep" });
  }
  return out.sort((a, b) => a.time - b.time);
}

function vol(row) {
  const v = row && (row.value != null ? row.value : row.volume);
  return typeof v === "number" && Number.isFinite(v) && v > 0 ? v : 0;
}

/* Per source letter, the unit change (x1, x close, / close) that brings the deep volume nearest the neighbour's on shared days. */
export function volumeUnits(deep, neighbour) {
  const near = new Map();
  for (const row of neighbour || []) { const t = utcDay(row && row.time), v = vol(row); if (t && v) near.set(t, v); }
  const logs = {};
  for (const row of deep || []) {
    const v = vol(row), n = near.get(row.time);
    if (!v || !n || !(row.close > 0)) continue;
    (logs[row.src] = logs[row.src] || { one: [], times: [], per: [] });
    logs[row.src].one.push(Math.log(n / v));
    logs[row.src].times.push(Math.log(n / (v * row.close)));
    logs[row.src].per.push(Math.log(n * row.close / v));
  }
  const med = a => { const s = a.slice().sort((x, y) => x - y); return s[Math.floor(s.length / 2)]; };
  const pick = {};
  for (const [src, l] of Object.entries(logs)) {
    if (l.one.length < 5) continue;
    const c = [["one", Math.abs(med(l.one))], ["times", Math.abs(med(l.times))], ["per", Math.abs(med(l.per))]].sort((a, b) => a[1] - b[1]);
    pick[src] = c[0][0];
  }
  return pick;
}

export function applyUnits(deep, units, neighbourHasVolume) {
  return deep.map(row => {
    const u = units[row.src];
    let v = row.value;
    if (v != null && u === "times") v = v * row.close;
    else if (v != null && u === "per") v = v / row.close;
    else if (v != null && !u && neighbourHasVolume) v = null;       // no shared days to tell the unit: no volume rather than a wrong one
    return { time: row.time, open: row.open, high: row.high, low: row.low, close: row.close, value: v };
  });
}

/* The deep rows for a banked coin, checked and in the neighbour's units; null when there are none or they are refused. */
export async function deepCryptoHistory(base, warm, hist, sameCoin, fetcher = fetch) {
  const sym = deepSymbol(warm && warm.warehouse_key);
  if (!sym) return null;
  let doc = null;
  try {
    const r = await fetcher(base + DEEP_PATH + sym + ".json", { cf: { cacheEverything: true, cacheTtlByStatus: { "200-299": 3600, "300-599": -1 } } });
    if (r && r.ok) doc = await r.json();
  } catch (e) { doc = null; }
  const rows = deepRowsToBars(doc);
  if (rows.length < 2) return null;
  if (!sameCoin("deep", rows).length) return null;
  const neighbour = hist && hist.length >= 2 ? hist : warm.bars;
  const bars = applyUnits(rows, volumeUnits(rows, neighbour), (neighbour || []).some(vol));
  const used = [...new Set(rows.map(r => r.src))];
  return {
    bars,
    first: bars[0].time,
    label: "deep",
    fields: {
      deep_n: bars.length,
      deep_first: new Date(bars[0].time * 1000).toISOString().slice(0, 10),
      deep_sources: used,
      deep_credit: used.includes("coinmetrics") ? "Older days include Coin Metrics community data (CC BY-NC 4.0, coinmetrics.io)." : undefined,
      deep_policy: "Days older than the bank and Yahoo come from data/crypto-deep (justhodl-crypto-deep-history: FMP, Bitfinex, Coin Metrics), each the same coin as the bank. Yahoo and the bank win every day they carry. A Coin Metrics day is a daily close drawn from the day before's close."
    }
  };
}
