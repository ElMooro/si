/* 2026-12-25: when the symbol engine is switched off (the spending guard holds it, or it is full) it answers 429. Its own saved answers and the price banks
 * still lie in the bucket, so the chart, the watchlist and the economic series are answered from those files instead of failing: no engine runs, and a file is
 * read from the bucket at most once in six hours per place. A real failure of the engine (500, 502) stays a failure. */
const HOLD = new Set([429]);
const KEEP = { cf: { cacheTtl: 21600, cacheEverything: true, cacheTtlByStatus: { '200-299': 21600, '400-499': 900, '500-599': 0 } } };

export const isHeld = status => HOLD.has(Number(status));

async function readJson(url) {
  let r;
  try { r = await fetch(url, KEEP); } catch (_) { return null; }
  if (!r.ok) return null;
  try {
    const raw = new Uint8Array(await r.arrayBuffer());
    const text = raw[0] === 0x1f && raw[1] === 0x8b
      ? await new Response(new Blob([raw]).stream().pipeThrough(new DecompressionStream('gzip'))).text()
      : new TextDecoder().decode(raw);
    const doc = JSON.parse(text);
    return doc && typeof doc === 'object' ? { doc, saved_at: r.headers.get('Last-Modified') || null } : null;
  } catch (_) { return null; }
}

const hex = b => [...new Uint8Array(b)].map(x => x.toString(16).padStart(2, '0')).join('');

export async function savedKey(id) {
  const h = hex(await crypto.subtle.digest('SHA-1', new TextEncoder().encode(id)));
  return `data/series-cache/${h.slice(0, 2)}/${h}.json`;
}

function spellings(id) {
  const s = String(id || '').trim(), out = [s], i = s.indexOf(':');
  if (i > 0 && /^fred$/i.test(s.slice(0, i))) out.unshift('fred:' + s.slice(i + 1));
  out.push(s.toUpperCase());
  return [...new Set(out)].filter(Boolean);
}

export async function savedSeries(base, id) {
  if (!id || id.length > 300) return null;
  for (const s of spellings(id)) {
    const hit = await readJson(`${base}/${await savedKey(s)}`);
    if (hit && Array.isArray(hit.doc.obs) && hit.doc.obs.length) return { ...hit.doc, cached: true, saved_copy: true, saved_at: hit.saved_at };
  }
  return null;
}

const pct = (a, b) => a != null && b != null && b !== 0 ? Math.round((a - b) / Math.abs(b) * 100000) / 1000 : null;

/* The same figures the engine's quote() gives, from the saved series. */
export function quoteOf(doc) {
  const obs = doc.obs, last = obs[obs.length - 1], prev = obs.length > 1 ? obs[obs.length - 2] : null;
  const at = days => {
    const t = new Date(Date.parse(String(last[0]).slice(0, 10) + 'T00:00:00Z') - days * 86400000).toISOString().slice(0, 10);
    for (let i = obs.length - 1; i >= 0; i--) if (String(obs[i][0]) <= t) return obs[i][1];
    return null;
  };
  return { ok: true, name: doc.name, unit: doc.unit, freq: doc.freq, last: last[1], last_date: last[0], prev: prev ? prev[1] : null, prev_date: prev ? prev[0] : null,
    chg: prev ? last[1] - prev[1] : null, chg_pct: prev ? pct(last[1], prev[1]) : null, mom_pct: pct(last[1], at(30)), qoq_pct: pct(last[1], at(91)), yoy_pct: pct(last[1], at(365)),
    n: doc.n, first: doc.first, spark: obs.slice(-40).map(o => o[1]), cached: true, saved_copy: true };
}

/* The engine's answer, or the saved copy when the engine is held. */
export async function orSaved(up, path, url, base) {
  if (!isHeld(up.status)) return up;
  if (path === '/series') {
    const doc = await savedSeries(base, url.searchParams.get('id') || '');
    return doc ? Response.json(doc) : up;
  }
  if (path === '/quote') {
    const ids = [...new Set((url.searchParams.get('ids') || '').split(',').map(s => s.trim()).filter(Boolean))].slice(0, 60), quotes = {};
    let found = 0;
    await Promise.all(ids.map(async id => {
      const doc = await savedSeries(base, id);
      quotes[id] = doc ? quoteOf(doc) : { ok: false };
      if (doc) found++;
    }));
    return found ? Response.json({ quotes, saved_copy: true }) : up;
  }
  return up;
}

const ALIASES = { '^VIX': ['I:VIX', 'TVC:VIX'], '^GSPC': ['I:SPX'], '^NDX': ['I:NDX'], '^DJI': ['I:DJI'], 'DX-Y.NYB': ['TVC:DXY'], 'GC=F': ['TVC:GOLD'], 'CL=F': ['TVC:USOIL'] };

/* The files the engine's own warehouse lookup reads, in its order (warehouse_routing.py _banked_ohlc). */
export async function bankKeys(symbol) {
  const s = String(symbol).toUpperCase();
  if (!/^[A-Z0-9_.=^:!\-]{1,40}$/.test(s)) return [];
  const banks = s.includes(':') ? [s] : ALIASES[s] || (s.endsWith('=X') ? ['C', 'FX', 'OANDA'].map(x => x + ':' + s.slice(0, -2))
    : s.endsWith('-USD') ? ['X', 'COINBASE', 'BITSTAMP'].map(x => x + ':' + s.replace('-', '')) : ['US', 'NASDAQ', 'NYSE', 'AMEX', 'ARCA', 'BATS', 'CBOE', 'OTC'].map(x => x + ':' + s));
  const keys = [], coin = s.startsWith('X:') || s.endsWith('-USD') ? /^(?:X:)?([A-Z0-9]+?)-?USD$/.exec(s) : null;
  if (coin) keys.push(`data/warm/katlin/crypto-bars/${coin[1]}.json.gz`);
  if (/^[A-Z0-9.\-]+$/.test(s)) keys.push(`data/warm/us-equities-daily/${s}.json.gz`, `data/warm/us-equities-daily/${s}.json`);
  for (const b of banks) keys.push('data/warm/tv-bars/universe/' + b.replace(/[^A-Za-z0-9_.\-!]/g, '__') + '.json.gz');
  for (const id of [...new Set([s, ...banks, ...banks.map(b => 'tv:' + b)])]) keys.push(await savedKey(id));
  return keys;
}

/* The same receipt the engine's /warehouse-ohlc gives, or null when no file holds bars of that span. */
export async function savedBank(base, symbol, usable) {
  const keys = await bankKeys(symbol);
  for (let i = 0; i < keys.length; i += 5) {
    const got = await Promise.all(keys.slice(i, i + 5).map(k => readJson(`${base}/${k}`)));
    for (let j = 0; j < got.length; j++) {
      if (!got[j]) continue;
      const d = got[j].doc, rows = d.bars || d.ohlc || d.rows;
      if (!Array.isArray(rows) || !rows.length) continue;
      const doc = { warehouse_empty: false, warehouse_key: keys[i + j], last_modified: got[j].saved_at, bars: rows,
        source_span: d.span || { D: 'day', W: 'week', M: 'month' }[d.freq] || 'day', source_mult: parseInt(d.mult || 1, 10) || 1, saved_copy: true };
      if (usable(doc)) return doc;
    }
  }
  return null;
}
