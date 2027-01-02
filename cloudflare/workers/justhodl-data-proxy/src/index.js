import { publicObjectPath } from "./public-object-path.mjs";
import { searchDeadline, searchCacheSeconds, searchCacheControl } from './symsearch-cache.js';
import { factoryGateway } from './factory-gateway.js';
import { handlePortfolioPublication, routePortfolioPublication } from './portfolio-publication.js';
import { handleSnapshotPublication, routeSnapshotPublication } from './snapshot-publication.js';
import { handleAskDesk } from './ask_desk_api.js';
import {reviewedArtifact, serveReviewedArtifact} from './reviewed-artifacts.js';
import {warehouseOHLC, formingSession, yahooChartSymbol, isCryptoWarehouse, mergeBarsPrefer, yahooResultToBars, binanceSymbol, binanceKlinesToBars} from './warehouse-ohlc.js';
import {sameCoinDaily, coinbaseProduct, coinbaseCandlesToBars, formingBars, utcToday, bankLastDay, intradayPlan, intradayPages, intradayBars} from './crypto-tape.js';
import {yahooHeadlines, massiveOff, refused as massiveRefused, snapshotTickers, massiveBars, standInReference, rehearsal as massiveRehearsal, cacheSpace as massiveCacheSpace, olderCoinRows} from './massive-standin.js';
import {staleTail} from './stale-tail.js';
import {carryOn} from './ticker-changes.js';
import {deepCryptoHistory} from './crypto-deep.js';
/**
 * justhodl-data-proxy v2.1.0
 *
 * v2.1.0 (audit 2026-09-08, Release A): private routes (/brain, /journal,
 * /brain-debug, /brain-purge, /userdata, /create-checkout) derive identity from
 * a VERIFIED Supabase Bearer token or a service secret -- never from a query
 * string, body field or the length of an id. See identity block below.
 *
 * Edge-cached read-through proxy for all justhodl public S3 feeds.
 * Cloudflare's edge automatically applies Brotli/gzip compression for
 * text/JSON responses, so a 49 KB plain JSON typically reaches the
 * browser as ~10 KB. Invisible to the page (browser auto-decodes).
 *
 * Usage from pages — path passes through VERBATIM to the S3 bucket:
 *   GET https://justhodl-data-proxy.raafouis.workers.dev/crypto-intel.json
 *     -> s3://justhodl-dashboard-live/crypto-intel.json
 *
 *   GET https://justhodl-data-proxy.raafouis.workers.dev/data/pump-radar-summary.json
 *     -> s3://justhodl-dashboard-live/data/pump-radar-summary.json
 *
 * Backward-compat: legacy callers using paths without a slash that worked
 * pre-v2 (mapped to /data/<file>) still work — on 404, we retry under /data/.
 *
 * Browser sees Content-Encoding: gzip|br via Cloudflare edge. Worker
 * returns plain bytes; edge compresses transparently. Wire size
 * reduction: typically 60-80% on text/JSON.
 */

import { handleFusionApi } from "./fusion_api.js";
import { handleAccountState } from "./account_state.js";
import { crawlerGate } from "./crawler-gate.js";
import { doorCheck, doorKeys, openBucket } from "./door-pass.js";
import { ownerSession } from "./owner-session.js";
import { orSaved } from "./saved-copies.js";
import { sharadarDesk } from "./sharadar-desk.js";
import { brainVideos, videoNotes, takeVideoWrites } from "./brain-videos.js";
import { aiPractice } from "./ai-practice.js";
import { shortRange } from "./short-range.js";

const BUCKET_BASE = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com";

const CACHE_RULES = [
  // ops 4524: MUST precede the broad "catalog" rule below — Khalid saw a
  // 19:08 snapshot for hours because /data/provider-catalog.json and
  // /data/providers/*.json matched the 6h historical-catalog bucket by
  // accident of filename. This engine's outputs change every few minutes
  // during active work; pin them short, checked first (ttlFor returns on
  // FIRST match).
  { pattern: /^data\/provider-catalog\.json$|^data\/providers\//, ttl: 60 },
  { pattern: /(live|intraday|5min|streaming|tick|realtime)/i, ttl: 30 },
  { pattern: /(hourly|morning|sentiment|news|crypto-intel|options-flow|pump-positioning|pump-radar|catalyst|velocity|momentum)/i, ttl: 300 },
  { pattern: /(episode-reference|historical|crisis-knowledge|forward-returns|catalog|reference|themes)/i, ttl: 21600 },
  { pattern: /(daily|signal-board|portfolio|risk-recommendation)/i, ttl: 3600 },
];
const DEFAULT_TTL = 300;

function ttlFor(path) {
  for (const { pattern, ttl } of CACHE_RULES) {
    if (pattern.test(path)) return ttl;
  }
  return DEFAULT_TTL;
}

function corsHeaders() {
  return {
    "Access-Control-Allow-Origin":  "*",
    "Access-Control-Allow-Methods": "GET, HEAD, PUT, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Authorization, Content-Type, If-None-Match, If-Modified-Since, X-Brain-Pin, X-Requested-With, X-JH-Service-Token, X-JH-Pass",
    "Access-Control-Expose-Headers": "X-JH-Artifact-Key, Last-Modified, ETag",
    "Access-Control-Max-Age":       "86400",
    "Vary":                         "Accept-Encoding",
  };
}

function jsonResp(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { "Content-Type": "application/json", ...corsHeaders() },
  });
}

const YF_UA = { "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36", "Accept": "application/json" };

async function fetchYahooDaily(symbol) {
  const sym = yahooChartSymbol(symbol);
  if (!sym || !/^[A-Za-z0-9.=^\-]{1,20}$/.test(sym)) return [];
  const yUrl = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?interval=1d&period1=0&period2=${Math.floor(Date.now() / 1000)}`;
  const resp = await fetch(yUrl, { headers: YF_UA, cf: { cacheTtl: 300, cacheEverything: true } });
  if (!resp.ok) return [];
  return yahooResultToBars(await resp.json());
}

/* Binance's public market-data host. 2026-11-21: api.binance.com answers HTTP 451 from US addresses (ops 6881), so the Binance
 * fallback below never ran from there; this host serves the same klines and is asked when the first refuses. */
const BINANCE_PUBLIC = "https://data-api.binance.vision";

async function fetchBinanceDaily(symbol) {
  const pair = binanceSymbol(symbol);
  if (!pair || !/^[A-Z0-9]{5,20}$/.test(pair)) return [];
  const out = [];
  let endTime = Date.now(), host = "https://api.binance.com";
  for (let page = 0; page < 12; page++) {
    const query = `/api/v3/klines?symbol=${encodeURIComponent(pair)}&interval=1d&limit=1000&endTime=${endTime}`;
    let resp = await fetch(host + query, { cf: { cacheTtl: 300, cacheEverything: true } });
    if (!resp.ok && page === 0 && host !== BINANCE_PUBLIC) { host = BINANCE_PUBLIC; resp = await fetch(host + query, { cf: { cacheTtl: 300, cacheEverything: true } }); }
    if (!resp.ok) break;
    const rows = await resp.json();
    if (!Array.isArray(rows) || !rows.length) break;
    const bars = binanceKlinesToBars(rows);
    if (!bars.length) break;
    out.unshift(...bars);
    const firstMs = Number(rows[0][0]);
    if (!Number.isFinite(firstMs) || rows.length < 1000) break;
    endTime = firstMs - 1;
    if (endTime < 1262304000000) break; // 2010-01-01
  }
  const m = new Map();
  for (const b of out) m.set(b.time, b);
  return [...m.values()].sort((a, b) => a.time - b.time);
}

/* Katlin crypto-bars start 2020-09-05. Yahoo BTC-USD is 2014-09-17; Binance BTCUSDT 2017-08.
 * Warehouse wins overlapping days (it is the live bank). Older vendor bars prepend. Equities skip. */
/* Coinbase Exchange daily candles, newest 300 days. The banked bars are this venue's candles (Polygon X:<COIN>USD equals them to the
 * cent on 81 of the 93 banked coins, ops 6881), so today's forming bar from here is the bar the bank will hold tomorrow. */
async function fetchCoinbaseDaily(symbol) {
  const product = coinbaseProduct(symbol);
  if (!product) return [];
  const resp = await venueFetch(`https://api.exchange.coinbase.com/products/${encodeURIComponent(product)}/candles?granularity=86400`,
    { headers: { "User-Agent": "justhodl-data-proxy", "Accept": "application/json" }, cf: { cacheTtl: 60, cacheEverything: true } });
  if (!resp.ok) return [];
  return coinbaseCandlesToBars(await resp.json());
}

async function fetchBinanceRecent(symbol) {
  const pair = binanceSymbol(symbol);
  if (!pair || !/^[A-Z0-9]{5,20}$/.test(pair)) return [];
  const resp = await fetch(`${BINANCE_PUBLIC}/api/v3/klines?symbol=${encodeURIComponent(pair)}&interval=1d&limit=45`, { cf: { cacheTtl: 60, cacheEverything: true } });
  if (!resp.ok) return [];
  return binanceKlinesToBars(await resp.json());
}

/* A venue is asked again when it is busy for a moment (Coinbase's public limit is per address, and a worker's address is shared). */
async function venueFetch(url, init) {
  let resp = await fetch(url, init);
  for (let attempt = 1; attempt <= 2 && (resp.status === 429 || resp.status >= 500); attempt++) {
    await new Promise(done => setTimeout(done, 350 * attempt));
    resp = await fetch(url, init);
  }
  return resp;
}

/* Is this venue's <coin> the banked coin?  true / false, or null when the coin has no bank.  An answered question is kept for a day,
 * so an intraday request does not re-read the bank and the venue's daily candles each time; an unanswered one is asked again. */
async function venueIsCoin(name, ticker, loadDaily, bankBars) {
  const key = new Request(`https://ohlc.cache/crypto-venue-v1/${name}/${ticker}`, { method: "GET" });
  const kept = await caches.default.match(key);
  if (kept) return (await kept.text()) === "same";
  const bars = await bankBars();
  if (!bars) return null;
  let daily = [];
  try { daily = await loadDaily(ticker); } catch (eD) { daily = []; }
  if (daily.length < 2) return false;
  const same = sameCoinDaily(daily, bars).same;
  await caches.default.put(key, new Response(same ? "same" : "other", { headers: { "Cache-Control": "public, max-age=86400" } }));
  return same;
}

/* Hourly and minute bars for a banked coin. Polygon's plan carries no crypto intraday (ops 6880), so the chart's intraday views of a
 * coin were drawn from DAILY bars (ops 6882: "BTC-USD at 1h: spacing 1440 min"). A venue's public klines are used - Coinbase Exchange
 * first (the bank's own venue), then Binance's public host - and only after that venue's daily candles pass the same-coin rule
 * against the banked bars. -> {bars, ...}, {unavailable: true} for a banked coin no venue answered, or null for anything else. */
async function fetchCryptoIntraday(ticker, span, mult, days, env) {
  const plan = intradayPlan(span, mult);
  if (!plan) return null;
  let bank;
  const bankBars = async () => {
    if (bank === undefined) {
      try { const doc = await warehouseOHLC(BUCKET_BASE, ticker, "day", 1, env.SYMDIR_URL || ""); bank = doc && isCryptoWarehouse(doc.warehouse_key) ? doc.bars : null; }
      catch (eB) { bank = null; }
    }
    return bank;
  };
  const policy = "Intraday bars are one venue's public klines; that venue's daily candles matched the banked closes (median within 3% on the newest 30 shared days). Not banked; volume is the venue's own.";
  const pair = binanceSymbol(ticker), product = coinbaseProduct(ticker);
  let banked = false, rows = [];
  if (product) {
    const same = await venueIsCoin("coinbase", ticker, fetchCoinbaseDaily, bankBars);
    if (same === null) return null;
    banked = true;
    if (same) {
      let end = (Math.floor(Date.now() / 1000 / plan.coinbase.seconds) + 1) * plan.coinbase.seconds;
      for (let page = 0, pages = intradayPages(days, plan.coinbase.seconds, 300, span === "minute" ? 3 : 4); page < pages; page++) {
        const start = end - 300 * plan.coinbase.seconds;
        const resp = await venueFetch(`https://api.exchange.coinbase.com/products/${encodeURIComponent(product)}/candles?granularity=${plan.coinbase.granularity}&start=${new Date(start * 1000).toISOString()}&end=${new Date(end * 1000).toISOString()}`,
          { headers: { "User-Agent": "justhodl-data-proxy", "Accept": "application/json" }, cf: { cacheTtl: page ? 600 : 30, cacheEverything: true } });
        if (!resp.ok) break;
        const got = coinbaseCandlesToBars(await resp.json());
        if (!got.length) break;
        rows = got.concat(rows);
        end = start;
      }
      let older = { rows: [], label: "" };
      try { older = await olderCoinRows(rows, product, plan.coinbase.seconds, days, env); } catch (eO) { older = { rows: [], label: "" }; }   /* years before Coinbase's 1,200 candles, from FMP (2026-12-16) */
      const bars = intradayBars(older.rows.concat(rows), plan, "coinbase");
      if (bars.length >= 2) return { bars, source: "coinbase public market data" + older.label, venue: "coinbase", venue_pair: product, venue_interval: plan.coinbase.granularity + "s", intraday_policy: policy };
    }
  }
  if (pair && /^[A-Z0-9]{5,20}$/.test(pair)) {
    const same = await venueIsCoin("binance", ticker, fetchBinanceRecent, bankBars);
    if (same === null) return null;
    banked = true;
    if (same) {
      rows = [];
      let endTime = 0;
      for (let page = 0, pages = intradayPages(days, plan.binance.seconds, 1000, 3); page < pages; page++) {
        const resp = await venueFetch(`${BINANCE_PUBLIC}/api/v3/klines?symbol=${encodeURIComponent(pair)}&interval=${plan.binance.interval}&limit=1000` + (endTime ? `&endTime=${endTime}` : ""), { cf: { cacheTtl: page ? 600 : 30, cacheEverything: true } });
        if (!resp.ok) break;
        const raw = await resp.json();
        if (!Array.isArray(raw) || !raw.length) break;
        rows = binanceKlinesToBars(raw).concat(rows);
        endTime = Number(raw[0][0]) - 1;
        if (raw.length < 1000 || !Number.isFinite(endTime) || endTime <= 0) break;
      }
      const bars = intradayBars(rows, plan, "binance");
      if (bars.length >= 2) return { bars, source: "binance public market data", venue: "binance", venue_pair: pair, venue_interval: plan.binance.interval, intraday_policy: policy };
    }
  }
  return banked ? { unavailable: true } : null;
}

/* The banked crypto tape, made whole: older years from an outside history, and the days since the bank's last completed day - today's
 * forming bar - from a venue. 2026-11-21 (Khalid: "i cant pull btc on chart ... i want all my crypto and stocks and etfs to refresh
 * for my data to stay accurate"): every outside series must first be the SAME COIN as the bank (crypto-tape.js). Before this rule the
 * outside ticker of the same letters was another coin for ARB, TON, AERO and JUP - its history and a 99% lower bar for today were
 * joined on - and 22 coins had no bar for today at all (ops 6881). What is refused is named in the answer. */
async function extendCryptoDaily(ticker, warm) {
  if (!warm || !isCryptoWarehouse(warm.warehouse_key) || (warm.span && warm.span !== "day") || (warm.mult && warm.mult !== 1)) return warm;
  const refused = [];
  const sameCoin = (name, rows) => {
    if (!rows || rows.length < 2) return [];
    const verdict = sameCoinDaily(rows, warm.bars);
    if (verdict.same) return rows;
    refused.push({ source: name, shared_days: verdict.days, median_distance: verdict.median });
    return [];
  };
  let out = await joinCryptoHistory(ticker, warm, sameCoin);
  const bankLast = bankLastDay(warm.bars), today = utcToday(Date.now());
  /* A venue hands over 300 daily candles: they must reach back over the bank's last day, or the tape would have a hole. ops 6883: the bank stopped on 2026-10-10 for
     COMP, GALA, JUP, ZK and ZRO - those tapes are carried on to today; one that stopped years ago (IOTA) is left as it is. */
  if (bankLast && bankLast < today && today - bankLast <= 290 * 86400) {
    for (const [name, load] of [["coinbase", fetchCoinbaseDaily], ["binance", fetchBinanceRecent]]) {
      let rows = [];
      try { rows = sameCoin(name, await load(ticker)); } catch (eV) { rows = []; }
      const forming = rows.length ? formingBars(out, rows, bankLast, today) : null;
      if (!forming) continue;
      const named = String(out.source || "warehouse");
      out = Object.assign({}, out, {
        bars: forming.bars,
        source: named.split("+").includes(name) ? named : named + "+" + name,
        forming_source: name,
        forming_n: forming.added,
        forming_policy: "Days after the bank's last completed UTC day, today's forming bar included, come from one venue that matches the banked closes (median within 3% on the newest 30 shared days). They are replaced by the banked bar once that day is banked."
      });
      break;
    }
  }
  return refused.length ? Object.assign({}, out, { outside_refused: refused }) : out;
}

async function joinCryptoHistory(ticker, warm, sameCoin) {
  let hist = [], historySource = "yahoo";
  try { hist = sameCoin("yahoo", await fetchYahooDaily(ticker)); } catch (eY) { hist = []; }
  if (hist.length < 2) {
    historySource = "binance";
    try { hist = sameCoin("binance", await fetchBinanceDaily(ticker)); } catch (eB) { hist = []; }
  }
  /* 2026-12-17 (Khalid: "Why does eth history only goes back to 2017?"): Yahoo starts the older coins on 2017-11-09; the days before
     come from data/crypto-deep (src/crypto-deep.js), under Yahoo and the bank. */
  let deep = null;
  try { deep = await deepCryptoHistory(BUCKET_BASE, warm, hist, sameCoin); } catch (eD) { deep = null; }
  if (hist.length < 2 && !deep) return warm;
  if (hist.length < 2) historySource = "deep";
  const merged = mergeBarsPrefer(deep ? mergeBarsPrefer(deep.bars, hist) : hist, warm.bars);
  const older = new Map();
  function dayKey(t) {
    t = Number(t) || 0;
    if (t > 1e12) t = Math.floor(t / 1000);
    if (!Number.isFinite(t) || t <= 0) return 0;
    return Math.floor(t / 86400) * 86400;
  }
  function volOf(row) {
    if (!row || typeof row !== "object") return null;
    const v = row.value != null ? row.value : row.volume;
    return typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : null;
  }
  for (const row of hist) {
    const t = dayKey(row && row.time);
    if (t) older.set(t, volOf(row));
  }
  for (const row of merged) {
    if (!older.has(row.time)) continue;
    const oldVol = older.get(row.time);
    const newVol = volOf(row);
    if (!(oldVol > 0)) continue;
    if (!(newVol > 0) || oldVol / newVol >= 20 || oldVol / newVol <= 0.05) row.value = oldVol;
  }
  if (merged.length <= warm.bars.length) return warm;
  return Object.assign({}, warm, {
    bars: merged,
    source: "warehouse+" + historySource + (deep && historySource !== "deep" ? "+deep" : ""),
    history_source: historySource,
    ...(deep ? deep.fields : {}),
    history_n: hist.length,
    history_added_n: merged.length - warm.bars.length,
    history_join_policy: "Warehouse price wins on overlapping UTC dates. Volume stays on the warehouse row when it is the same unit as the supplementary row (within 20x). A larger disagreement keeps the supplementary volume so a coin count cannot overwrite a dollar tape. Equities are not joined here. Units and price adjustments remain unverified.",
    yahoo_n: historySource === "yahoo" ? hist.length : 0,
    binance_n: historySource === "binance" ? hist.length : 0,
    warehouse_n: warm.bars.length
  });
}

// Verify a Stripe webhook signature (HMAC-SHA256 over `${t}.${payload}`),
// using the Web Crypto API available in Workers. Tolerates 5-min clock skew.
async function verifyStripeSig(payload, sigHeader, secret) {
  try {
    const parts = {};
    sigHeader.split(",").forEach(kv => { const [k, v] = kv.split("="); parts[k] = v; });
    const t = parts["t"]; const v1 = parts["v1"];
    if (!t || !v1) return false;
    const enc = new TextEncoder();
    const key = await crypto.subtle.importKey("raw", enc.encode(secret),
      { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const mac = await crypto.subtle.sign("HMAC", key, enc.encode(`${t}.${payload}`));
    const hex = [...new Uint8Array(mac)].map(b => b.toString(16).padStart(2, "0")).join("");
    // constant-time-ish compare
    if (hex.length !== v1.length) return false;
    let diff = 0;
    for (let i = 0; i < hex.length; i++) diff |= hex.charCodeAt(i) ^ v1.charCodeAt(i);
    if (diff !== 0) return false;
    if (Math.abs(Date.now() / 1000 - Number(t)) > 300) return false;  // 5-min skew
    return true;
  } catch (e) { return false; }
}

async function fetchUpstream(upstreamUrl, ttl, validators) {
  // Workers rejects cache:no-store combined with cf.cacheTtl (including zero).
  // Fresh reads use the standard bypass alone, without any cf TTL overrides.
  // `validators` (If-None-Match / If-Modified-Since) only ever accompanies a revalidated edge copy, see below.
  if (ttl === 0) return fetch(upstreamUrl, validators ? { cache: 'no-store', headers: validators } : { cache: 'no-store' });
  return fetch(upstreamUrl, {
    // A missing object often returns S3 403. Caching it with the future
    // object's hourly TTL can hide a successful first publication for an hour.
    cf: { cacheEverything: true, cacheTtlByStatus: { '200-299': ttl, '300-599': -1 } },
  });
}

// ops 6551 (Khalid, 2026-10-20, after a $2,800 October bill): revalidated edge copies of fresh publications.
// "Fresh" publications used to bypass every cache, so each request re-read the same 1-15 MB file from S3 at
// $0.09/GB - about 58 GB/day through this route. A body is now kept at the edge and reused ONLY when S3 answers a
// conditional GET (If-None-Match / If-Modified-Since) with 304 Not Modified. What a visitor receives is therefore
// exactly what S3 serves at that moment - the freshness contract of the no-store era, with no stale window - while an
// unchanged 8 MB file costs one 304 (no body, no egress). Needs no Worker setting (the deployed configuration stays
// exactly as reviewed): it runs only for requests that arrived through the Cloudflare edge, which is where `request.cf`
// exists - tests and local previews build plain Requests and keep the old path. Exact reads, the research brief and
// aliases never take it; copies live under their own cache namespace.
const REVALIDATE_MIN_BYTES = 64 * 1024;      // smaller bodies are not worth an edge copy: the 200 costs less than the bookkeeping
function storedValidators(stored) {
  const etag = stored.headers.get("ETag"), lastModified = stored.headers.get("Last-Modified");
  if (etag) return { "If-None-Match": etag };
  if (lastModified) return { "If-Modified-Since": lastModified };
  return null;
}

function mutablePublication(path) {
  const key = path.replace(/^data\//, '');
  if (key === 'signal-board.json' || key === 'liquidity-flow.json' || key === 'liquidity-pulse.json' || key === 'liquidity-data.json' || key === 'yield-curve.json' || key === 'term-premium.json' || key === 'bond-vol.json' || key === 'fifx-vol.json' || key === 'fifx-vol-history.json') return true;
  if (key === 'share-flows.json') return true;
  if (key === 'forensic-screen.json') return true;
  if (['dollar-radar.json', 'cross-asset-flow-state.json', 'gold-equity-rotation.json', 'dark-pool.json', 'finra-short.json', 'short-pressure.json', 'short-interest.json', 'squeeze-fuel.json'].includes(key)) return true;
  if (['fx-quote-research.json', 'polygon-fx-regime.json'].includes(key)) return true;
  if (['futures-research.json', 'polygon-futures-curves.json'].includes(key)) return true;
  if (['massive-research.json', 'massive-signals.json', 'massive-capability.json', 'polygon-options.json', 'polygon-ratios.json'].includes(key)) return true;
  return ['report.json', 'report-measurements.json', 'khalid-adaptive.json', 'risk-regime.json', 'jsi.json', 'jsi-history.json', 'jsi-calibration.json',
    'global-stress-history.json', 'gsi-calibration.json', 'gsi-horizons.json',
    'crisis-composite.json', 'defcon.json', 'crisis-composite-history.json', 'crisis-plumbing.json', 'market-internals.json', 'aaii-sentiment.json', 'credit-stress.json', 'vol-surface.json', 'eurodollar-stress.json', 'insider-aggregate.json', 'capitulation.json', 'market-extremes.json', 'vrp.json', 'retail-sentiment.json', 'valuations-data.json', 'tail-risk.json', 'implied-prob.json', 'fedwatch.json', 'fomc-reaction.json', 'cycle-clock.json', 'macro-nowcast.json', 'activity-nowcast.json', 'sector-rotation.json', 'sector-tilt.json', 'money-flow-state.json', 'sector-flow-state.json', 'sector-capital-fusion.json', 'provider-fund-flow-research.json', 'capital-flow-radar.json', 'etf-holdings-research.json', 'flow-lookthrough.json', 'option-flow-research.json', 'polygon-options-flow.json', 'option-population-research.json', 'dealer-gex.json', 'etf-desk-research.json', 'etf-desk.json', 'etf-derived.json', 'etf-global.json', 'etf-global-desk-meta.json', 'etf-holdings-complete.json', 'etf-holdings-index.json',
    'capital-flow.json', 'deep-value-overlap.json', 'equity-confluence.json', 'best-setups.json', 'industry-rotation.json', 'engine-conflicts.json', 'narrative-vs-tape.json',
    'ciss.json', 'ciss-stress.json', 'ciss-ai.json', 'sovereign-stress.json', 'euro-fragmentation.json', 'risk-radar.json', 'global-stress.json', 'regime-composite.json', 'liquidity-credit-engine.json', 'risk-gate.json',
    'quantum-desk.json', 'quantum-desk-history.json', 'liquidity-inflection.json', 'eurodollar-plumbing.json', 'yen-carry.json', 'carry-surface.json', 'capital-inflows.json', 'foreign-flows.json', 'tic-flows.json', 'official-pulse.json', 'etf-true-flows.json', 'global-flow-desk.json', 'holdings-research.json', '13f-positions.json', '13f-flows-by-ticker.json', '13f-by-ticker.json', '13f-desk.json', 'compound-signals.json', 'attention-confluence.json', 'flow-confluence.json', 'master-ranker.json', 'smart-money-clusters.json',
    'liquidity-inflection-decisive-call.json', 'global-liquidity.json', 'global-liquidity-history.json', 'cb-injection.json', 'liquidity-reversal.json', 'credit-composite.json', 'settlement-fails.json', 'nyfed-primary-dealer.json', 'primary-dealers.json', 'alpha-compass.json', 'alpha-brief.json', 'alpha-brief.md', 'hot-money.json', 'hot-money-research/ledger.json', 'providers/twse/bfi82u-foreign.json', 'providers/tpex/insti-foreign.json'].includes(key) ||
    /^(?:provider-flow|capital-radar|etf-holdings|holdings-lookthrough)-research\/requests\/[a-f0-9]{64}\.json$/.test(key) ||
    /^etf-flows\/(?:daily|measurements|composite|event-study|rotation|per-ticker-context|ai-analysis|constituent-pressure|stock-exposure-lookup)\.json$/.test(key) ||
    /^breadth-research\/requests\/[a-f0-9]{64}\.json$/.test(key) ||
    /^aaii-research\/requests\/[a-f0-9]{64}\.json$/.test(key) ||
    /^credit-research\/requests\/[a-f0-9]{64}\.json$/.test(key) ||
    /^volatility-research\/requests\/[a-f0-9]{64}\.json$/.test(key) ||
    /^(?:insider-research|eurodollar-research|extremes-research|vrp-research|retail-research|valuation-research|tail-research|implied-research|fedwatch-research|fomc-research|cycle-research|nowcast-research|activity-research|sector-research|sector-tilt-research|money-volume-research|sector-fusion-research|sector-capital-research)\/requests\/[a-f0-9]{64}\.json$/.test(key) ||
    /^vintage\/(?:_index|[A-Z0-9_]+)\.json$/.test(key) ||
    /^ops\/releases\/[A-Za-z0-9_-]+\.json$/.test(key) ||
    /^[a-z0-9-]+-verification\.json$/.test(key);
}


// ── ops 3592: /gov — allowlisted read-only edge-fetch for geo-blocked gov
// primaries (KR customs / TW MOEA-DGBAS / CN PBoC-NBS block cloud-ASN runners;
// Cloudflare edge IPs get through). GET only, hostname-locked, size-capped,
// edge-cached 10min. NOT an open proxy.
const GOV_ALLOW = new Set([
  "www.mof.go.jp",
  "api.imf.org",
  "www.stat-search.boj.or.jp",
  "www.customs.go.kr", "tradedata.go.kr", "unipass.customs.go.kr",
  "www.moea.gov.tw", "eng.stat.gov.tw", "nstatdb.dgbas.gov.tw", "data.gov.tw",
  "www.pbc.gov.cn", "data.stats.gov.cn",
  // ops 3697: HK Civil Aviation Dept — publishes the monthly HKIA air-cargo
  // workbook (Stat Webpage.xlsx). CAD tarpits AWS-Lambda IPs (INIT_START
  // hang x3, proven ops 3669-3672) while edge/runner IPs fetch instantly,
  // so the air-cargo engine routes through here to become Lambda-native.
  "www.cad.gov.hk", "www.hongkongairport.com",
]);
async function handleGov(url) {
  const target = url.searchParams.get("u") || "";
  let tu;
  try { tu = new URL(target); } catch (e) {
    return new Response(JSON.stringify({ error: "bad u" }), { status: 400,
      headers: { "content-type": "application/json" } });
  }
  if (!GOV_ALLOW.has(tu.hostname) || (tu.protocol !== "https:" && tu.protocol !== "http:")) {
    return new Response(JSON.stringify({ error: "host not allowed" }), { status: 403,
      headers: { "content-type": "application/json" } });
  }
  const upstream = await fetch(tu.toString(), {
    method: "GET",
    headers: {
      "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126 Safari/537.36",
      "Accept-Language": "ko,zh;q=0.9,en;q=0.8",
      "Accept": "text/html,application/json;q=0.9,*/*;q=0.7",
    },
    redirect: "follow",
    cf: { cacheTtl: 600, cacheEverything: true },
  });
  const buf = await upstream.arrayBuffer();
  // ops 3697: binary datasets (xlsx/zip) need a larger cap than HTML pages —
  // the CAD air-cargo workbook alone is ~2.1MB and truncation silently
  // corrupts the zip central directory.
  const ctype = upstream.headers.get("content-type") || "";
  const isBin = /sheet|excel|zip|octet-stream/i.test(ctype)
    || /\.(xlsx|xls|zip)(\?|$)/i.test(tu.pathname);
  const CAP = isBin ? 8_000_000 : 1_500_000;
  const capped = buf.byteLength > CAP ? buf.slice(0, CAP) : buf;
  return new Response(capped, {
    status: upstream.status,
    headers: {
      "content-type": upstream.headers.get("content-type") || "text/html; charset=utf-8",
      "cache-control": "public, max-age=600",
      "access-control-allow-origin": "*",
      "x-gov-fetch": tu.hostname,
    },
  });
}

// ═══════════════════════════════════════════════════════════════════════════
// IDENTITY & ROLES (audit 2026-09-08 INST-01/02/04/06)
//
//   role "owner"   -- verified Supabase user whose email is in env.OWNER_EMAILS
//                     (comma list) or whose uid is in KV owner:uids. Owns the
//                     legacy single-user Brain/Journal stores.
//   role "user"    -- any other verified Supabase user; scoped to stores keyed
//                     by their OWN verified uid, never by a supplied id.
//   role "service" -- caller presenting X-JH-Service-Token equal to the
//                     ADMIN_TOKEN Worker secret (SSM /justhodl/api-admin/token).
//                     Used by justhodl-brain-sync / tv-notes-ingest and by ops
//                     maintenance. May select a store explicitly via ?uid=.
//   role "anon"    -- everything else. Private routes answer 401.
//
// A UUID is an identifier, not proof of authentication. No route below grants
// access from the shape or length of a uid any more.
// ═══════════════════════════════════════════════════════════════════════════
const OWNER_BRAIN_STORE_DEFAULT = "brain-930ffa48-60a1-4b11-8726-8848d1b827f9";
const OWNER_JOURNAL_LEGACY_STORE = "khalid";
globalThis.__jhTokCache = globalThis.__jhTokCache || new Map();

function timingSafeEqual(a, b) {
  a = String(a || ""); b = String(b || "");
  if (a.length !== b.length || !a.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

// Verified Supabase identity from Authorization: Bearer <access_token>.
// Returns {uid, email} or null. 120s in-memory cache per isolate.
async function verifyBearer(request, env) {
  try {
    const h = request.headers.get("Authorization") || "";
    if (!h.startsWith("Bearer ") || !env.SUPABASE_URL || !env.SUPABASE_SERVICE_KEY) return null;
    const tok = h.slice(7).trim();
    if (tok.length < 20) return null;
    const now = Date.now();
    const hit = globalThis.__jhTokCache.get(tok);
    if (hit && hit.exp > now) return { uid: hit.uid, email: hit.email };
    const r = await fetch(env.SUPABASE_URL + "/auth/v1/user", {
      headers: { "apikey": env.SUPABASE_SERVICE_KEY, "Authorization": "Bearer " + tok } });
    if (!r.ok) return null;
    const u = await r.json();
    const uid = u && u.id;
    if (!uid || typeof uid !== "string") return null;
    const email = (u.email || "").toLowerCase();
    if (globalThis.__jhTokCache.size > 500) globalThis.__jhTokCache.clear();
    globalThis.__jhTokCache.set(tok, { uid, email, exp: now + 120000 });
    return { uid, email };
  } catch (e) { return null; }
}

function isServiceCaller(request, env) {
  const t = request.headers.get("X-JH-Service-Token") || "";
  if (env.ADMIN_TOKEN_2 && t && timingSafeEqual(t, env.ADMIN_TOKEN_2)) return true;   // while the secret is being changed (door-pass.js)
  return !!(env.ADMIN_TOKEN && t && timingSafeEqual(t, env.ADMIN_TOKEN));
}

async function ownerBinding(env) {
  const emails = String(env.OWNER_EMAILS || "").split(",").map(s => s.trim().toLowerCase()).filter(Boolean);
  let uids = [];
  try { if (env.USER_DATA) uids = JSON.parse(await env.USER_DATA.get("owner:uids") || "[]"); } catch (e) { uids = []; }
  return { emails, uids: Array.isArray(uids) ? uids : [] };
}

// Resolve the caller to {role, uid, email}. Bearer identity wins over a
// service header so a signed-in owner is attributed as the owner.
async function resolveIdentity(request, env) {
  const who = await verifyBearer(request, env);
  if (who) {
    const b = await ownerBinding(env);
    const owner = (who.email && b.emails.includes(who.email)) || b.uids.includes(who.uid);
    return { role: owner ? "owner" : "user", uid: who.uid, email: who.email };
  }
  if (isServiceCaller(request, env)) return { role: "service", uid: null, email: null };
  return { role: "anon", uid: null, email: null };
}

// justhodl-ai control pointer -> Lambda Function URL (5 min in-isolate cache; shape-validated).
async function aiLambdaUrl() {
  const now = Date.now();
  const c = globalThis.__jhAiCtl;
  if (c && c.exp > now) return c.url;
  let u = "";
  try {
    const r = await fetch(BUCKET_BASE + "/data/ai/control.json?t=" + now, { cache: "no-store" });
    if (r.ok) {
      const j = await r.json();
      const cand = j && typeof j.function_url === "string" ? j.function_url : "";
      if (/^https:\/\/[a-z0-9]+\.lambda-url\.us-east-1\.on\.aws\/?$/.test(cand)) u = cand;
    }
  } catch (e) { u = ""; }
  globalThis.__jhAiCtl = { url: u, exp: now + (u ? 300000 : 30000) };
  return u;
}

function cleanUid(s) { return String(s || "").replace(/[^a-zA-Z0-9_\-]/g, "").slice(0, 64); }

// Which Brain store a caller may touch. Returns a store id or null (=401).
function brainStoreFor(id, url, env) {
  if (id.role === "owner") return env.BRAIN_OWNER_STORE || OWNER_BRAIN_STORE_DEFAULT;
  if (id.role === "user") return id.uid;                                  // own verified uid, nothing else
  if (id.role === "service") {                                           // explicit store, defaults to the owner store
    const u = cleanUid(url.searchParams.get("uid"));
    return u && u.length >= 8 ? u : (env.BRAIN_OWNER_STORE || OWNER_BRAIN_STORE_DEFAULT);
  }
  return null;
}

// Which Journal store a caller may touch. Owner + users are keyed by their own
// verified uid; the legacy "khalid" journal is merged into the owner's uid
// store on first owner read (see /journal). Service may select explicitly.
function journalStoreFor(id, url) {
  if (id.role === "owner" || id.role === "user") return id.uid;
  if (id.role === "service") {
    const u = cleanUid(url.searchParams.get("uid"));
    return u && u.length >= 8 ? u : OWNER_JOURNAL_LEGACY_STORE;
  }
  return null;
}

function unauthorized(reason) {
  return new Response(JSON.stringify({ error: "auth required", reason: reason || "sign in" }),
    { status: 401, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...corsHeaders() } });
}
function forbidden(reason) {
  return new Response(JSON.stringify({ error: "forbidden", reason: reason || "owner or service role required" }),
    { status: 403, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...corsHeaders() } });
}

// Server-side Stripe price -> plan allowlist. env.PRICE_PLAN_MAP is a JSON
// object {price_id: plan}. Unknown prices are never accepted at checkout and
// never change entitlement in the webhook.
function pricePlanMap(env) {
  try { const m = JSON.parse(env.PRICE_PLAN_MAP || "{}"); return (m && typeof m === "object") ? m : {}; } catch (e) { return {}; }
}
const ALLOWED_RETURN_HOSTS = new Set(["justhodl.ai", "www.justhodl.ai"]);
function safeReturnBase(raw) {
  try { const u = new URL(String(raw || "")); if (u.protocol === "https:" && ALLOWED_RETURN_HOSTS.has(u.hostname)) return u.origin; } catch (e) {}
  return "https://justhodl.ai";
}

async function boundedBody(request, limit) {
  if (!request.body) return '';
  const reader = request.body.getReader(), chunks = []; let length = 0;
  while (true) {
    const { value, done } = await reader.read(); if (done) break;
    length += value.byteLength;
    if (length > limit) { await reader.cancel(); return null; }
    chunks.push(value);
  }
  const bytes = new Uint8Array(length); let offset = 0;
  for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
  return new TextDecoder().decode(bytes);
}

async function accountRequest(env, name, operation, input) {
  if (!env.WORKSPACE_COORDINATOR) return jsonResp({ error: "durable account storage unavailable" }, 503);
  const stub = env.WORKSPACE_COORDINATOR.get(env.WORKSPACE_COORDINATOR.idFromName(name));
  const result = await stub.fetch(new Request('https://account.internal/' + operation, {
    method: 'POST', body: JSON.stringify(input), headers: { 'Content-Type': 'application/json' },
  }));
  return new Response(result.body, { status: result.status,
    headers: { ...corsHeaders(), 'Content-Type': 'application/json', 'Cache-Control': 'private, no-store', Vary: 'Authorization' } });
}

// These artifacts contain personal notes or decisions. Intercept every legacy
// proxy alias before consulting ANY edge cache. S3 anonymous-read denial is a
// required companion deployment control; IAM engine readers retain access.
const PRIVATE_ARTIFACTS = {
  'brain.json': 'brain', 'brain-history.json': 'brain-history', 'brain-constitution.json': 'brain-constitution',
  'journal-graded.json': 'journal-graded',
  'my-brief.json': 'my-brief', 'devils-advocate.json': 'devils-advocate',
  'notes-index.json': 'notes-index', 'notes-themes.json': 'notes-themes', 'playbook-rules.json': 'playbook-rules',
  'portfolio/snapshot.json':'portfolio-snapshot', 'portfolio/risk.json':'portfolio-risk',
  'portfolio/sizing.json':'portfolio-sizing', 'portfolio/catalysts.json':'portfolio-catalysts',
  'risk-sizer.json':'risk-sizer', 'risk/recommendations.json':'risk-sizer',
  'pm-decision.json':'pm-decision', 'pm-decision-history.json':'pm-decision-history',
  'behavior-mirror.json':'behavior-mirror', 'ai-brief.json':'ai-brief',
  'user-watchlist.json':'user-watchlist', 'vol-regime-private.json':'vol-regime-private',
  'user-trades.json':'personal-trades', 'user-trades-stats.json':'personal-trades-stats',
  'portfolio/catalyst-alert-history.json':'portfolio-catalyst-history',
  'portfolio/risk-alert-history.json':'portfolio-risk-history',
  'portfolio/sizing-alert-history.json':'portfolio-sizing-history',
  'history/behavior-mirror-history.json':'behavior-mirror-history',
  'portfolio-manager-brief.json':'portfolio-manager-brief',
  'tradingview-notes.json':'tradingview-notes', 'tv-sources.json':'tv-sources',
};
const SANITIZED_ARTIFACTS = new Set([
  'brain-compiler.json', 'tv-workbench.json', 'canary-warroom.json', 'tradingview.json',
  'domain-barometers.json', 'best-setups.json', 'master-allocation.json',
  'position-sizing.json', 'engine-conflicts.json', 'search/providers/tradingview_vault_live.json.gz', 'search/providers/tradingview-vault-live.json.gz', 'sizing.json', 'ai-commentary/portfolio.json', 'vol-regime.json',
  'wealth-plan-snapshot.json', 'tax-plan-snapshot.json', '_health/fleet.json', '_fleet-monitor.json', '_freshness-monitor.json', 'source-map.json',
  'etf-flows/daily.json', 'macro/regime.json',
]);
function sanitizedArtifact(path) {
  const normalized = path.replace(/^data\//, '');
  return SANITIZED_ARTIFACTS.has(normalized) || /^(?:equity-research|etf-flows\/history|macro\/history)\/.+\.json$/.test(normalized);
}
function artifactUpstreamUrl(path) {
  return `${BUCKET_BASE}/${path}` + (sanitizedArtifact(path) ? '?audit_privacy=20260909' : '');
}
function privateArtifact(path) {
  const normalized = path.replace(/^\/+/, '').replace(/^data\//, '');
  return Object.hasOwn(PRIVATE_ARTIFACTS, normalized) ? PRIVATE_ARTIFACTS[normalized] : null;
}
const PRIVATE_RAW_ARTIFACTS = new Set(['ai-brief.md', '_telegram-chat.json', 'portfolio/holdings.json', 'portfolio/pm-history.json', 'history/_fleet-monitor-history.jsonl']);
function privateArchive(path) {
  const normalized = path.replace(/^\/+/, '').replace(/^data\//, '');
  if (PRIVATE_RAW_ARTIFACTS.has(normalized) || ['_askdesk/', 'search/index/',
    'audit-private/', 'equity-research-history/', 'backtest/ledger/', 'ai-commentary/history/portfolio/']
    .some(prefix => normalized.startsWith(prefix))) return true;
  const archivePrefix = 'history/archive/feed/';
  if (!normalized.startsWith(archivePrefix)) return false;
  const archived = normalized.slice(archivePrefix.length).replace(/^data\//, '');
  return [...Object.keys(PRIVATE_ARTIFACTS), ...PRIVATE_RAW_ARTIFACTS]
    .some(key => archived === key || archived.startsWith(key + '/'));
}

export class WorkspaceCoordinator {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.accountQueue = Promise.resolve();
  }

  async fetch(request) {
    if (new URL(request.url).pathname === '/snapshot-publication') {
      const task = (this.snapshotQueue || Promise.resolve()).then(() => handleSnapshotPublication(this.state.storage, this.env, request));
      this.snapshotQueue = task.then(() => undefined, () => undefined);
      return task;
    }
    if (new URL(request.url).pathname === '/risk-publication') {
      // Serialize through external KV reads/digests as well as storage awaits.
      const task = (this.riskQueue || Promise.resolve()).then(() => handlePortfolioPublication(this.state.storage, this.env, request));
      this.riskQueue = task.then(() => undefined, () => undefined);
      return task;
    }
    if (['/journal', '/billing'].includes(new URL(request.url).pathname)) {
      // A DO can interleave requests at external awaits. Explicit per-object
      // serialization covers Stripe + profile writes, not only storage calls.
      const task = this.accountQueue.then(() => handleAccountState(this.state.storage, this.env, request));
      this.accountQueue = task.then(() => undefined, () => undefined);
      return task;
    }
    if (request.method === "GET") {
      const stored = await this.state.storage.get("workspace");
      return jsonResp(stored || { empty: true });
    }
    if (request.method !== "PUT") return jsonResp({ error: "method not allowed" }, 405);

    let incoming;
    try {
      incoming = await request.json();
    } catch (e) {
      return jsonResp({ error: "invalid json" }, 400);
    }

    return this.state.storage.transaction(async (txn) => {
      const current = await txn.get("workspace");
      const currentRevision = current ? Number(current.revision) || 0 : 0;
      if (incoming.baseRevision !== currentRevision || incoming.revision <= currentRevision) {
        return jsonResp({ error: "revision conflict", revision: currentRevision }, 409);
      }
      const stored = { ...incoming };
      delete stored.baseRevision;
      await txn.put("workspace", stored);
      return jsonResp({ ok: true, saved_at: Date.now(), revision: stored.revision });
    });
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.searchParams.has("rehearse")) env = await massiveRehearsal(url, env);   /* one request as if Massive were off; only a holder of FMP's key can ask (massive-standin.js) */
    // ops 6628 (Khalid 2026-10-23): self-declared crawlers get no data - GET/HEAD only, see crawler-gate.js. Browsers,
    // the runner's HeadlessChrome probes, scripts, engines, webhooks and user-initiated AI fetches pass unchanged.
    const refused = crawlerGate(request, url, corsHeaders());
    if (refused) return refused;
    // 2026-12-23 (Khalid: "Yes, add a sign-in"): the site is one person's. When the door is on, only the owner's cookie,
    // our own Workers, engines and the service role are answered (door-pass.js). Stripe's calls carry their own signature.
    await openBucket(env);
    const shut = await doorCheck(request, env, ctx, { name: "data", open: ["/stripe-webhook", "/data/desktop/JustHodl-Setup.exe"], headers: corsHeaders() });
    if (shut) return shut;
    if (url.pathname.startsWith('/api/v1/factory/')) return factoryGateway(request, env, url, { resolveIdentity, aiLambdaUrl, corsHeaders, boundedBody, jsonResp });
    // ops 5215: JustHodl Intelligence Network read API (fusion / signals / regime / opportunities)
    if (url.pathname === "/api/v1" || url.pathname.startsWith("/api/v1/")) { return handleFusionApi(request, env, ctx, url); }
    if (url.pathname === "/gov" && request.method !== "OPTIONS") { return handleGov(url); }   // a preflight comes past the door unasked, so it never gets an answer with content

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    // ─── PER-USER DATA SYNC (watchlists, flags, settings) ───
    // ── /journal — the Decision Journal: timestamped, locked decisions with the
    // reasoning + a price snapshot, graded later against what actually happened.
    // Authenticated, append-only personal track record of judgment. ──
    // audit-20260909-private-artifacts-v1: no anonymous mirror or cache fallback.
    const privateKind = privateArtifact(url.pathname);
    if (privateArchive(url.pathname)) {
      // Historical questions/responses are operational records, never a public
      // feed. Archive inspection requires IAM, even for a signed-in browser.
      return new Response(JSON.stringify({ error: 'private archive' }), {
        status: 403, headers: { ...corsHeaders(), 'Content-Type': 'application/json', 'Cache-Control': 'private, no-store' },
      });
    }
    if (privateKind || url.pathname === "/private-artifact") {
      const identity = await resolveIdentity(request, env);
      if (identity.role === "anon") return unauthorized("personal artifacts require sign-in");
      if (identity.role !== "owner" && identity.role !== "service") return forbidden("owner artifact");
      if (!env.USER_DATA) return jsonResp({ error: "private store unavailable" }, 503);
      const kind = privateKind || url.searchParams.get("kind");
      if (!Object.values(PRIVATE_ARTIFACTS).includes(kind)) return jsonResp({ error: "unknown artifact" }, 404);
      if (kind === 'portfolio-risk') {
        if (request.method !== 'GET' && request.method !== 'HEAD') {
          if (url.pathname !== '/private-artifact' || !['PUT', 'POST'].includes(request.method)) return jsonResp({ error: 'method not allowed' }, 405);
          if (identity.role !== 'service') return forbidden('service publisher required');
        }
        return routePortfolioPublication(request, env, corsHeaders());
      }
      if (kind === 'portfolio-snapshot') {
        if (request.method !== 'GET' && request.method !== 'HEAD') {
          if (url.pathname !== '/private-artifact' || !['PUT', 'POST'].includes(request.method)) return jsonResp({ error: 'method not allowed' }, 405);
          if (identity.role !== 'service') return forbidden('service publisher required');
        }
        return routeSnapshotPublication(request, env, corsHeaders());
      }
      const key = "private-artifact:" + kind;
      if (request.method === "PUT" && url.pathname === "/private-artifact") {
        if (identity.role !== "service") return forbidden("service publisher required");
        const raw = await boundedBody(request, 20000000);
        if (raw === null) return jsonResp({ error: "artifact too large" }, 413);
        let doc; try { doc = JSON.parse(raw); } catch (_) { return jsonResp({ error: "invalid artifact" }, 400); }
        if (!doc || typeof doc !== "object" || Array.isArray(doc)) return jsonResp({ error: "invalid artifact" }, 400);
        await env.USER_DATA.put(key, JSON.stringify(doc));
        return new Response(JSON.stringify({ ok: true }), { headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store" } });
      }
      if (request.method !== "GET" && request.method !== "HEAD") return jsonResp({ error: "method not allowed" }, 405);
      const raw = await env.USER_DATA.get(key);
      return new Response(request.method === "HEAD" ? null : raw || JSON.stringify({ error: "private artifact awaiting sync" }), {
        status: raw ? 200 : 503, headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization" },
      });
    }
    // 2026-12-25: a sign-in for the owner's allowed computer, asked for by the door Worker alone (owner-session.js)
    if (url.pathname === '/owner-session') return ownerSession(request, env, { same: timingSafeEqual, key: (await doorKeys(env)).key, ownerBinding });
    // 2026-12-24: his Sharadar data, for his own signed-in account only (sharadar-desk.js)
    if (url.pathname.startsWith('/owner-api/sharadar/')) return sharadarDesk(request, env, url, { resolveIdentity, corsHeaders });
    // 2026-12-27: the videos written out for his brain, for his own signed-in account only (brain-videos.js); the phone app may ask under /userstore/ only
    if (url.pathname === '/owner-api/brain-videos' || url.pathname === '/userstore/brain-videos') return brainVideos(request, env, url, { resolveIdentity, storeFor: brainStoreFor, corsHeaders, bodyOf: boundedBody });
    // 2026-12-27: problems for his coding AI out to his computers, answers back in, for his own signed-in account and our service (ai-practice.js)
    if (url.pathname === '/owner-api/ai-practice') return aiPractice(request, env, url, { resolveIdentity, corsHeaders, bodyOf: boundedBody });
    if (url.pathname.startsWith('/owner-api/')) {
      const match = /^\/owner-api\/(watchlist|trades)(\/(?:add|remove|replace|close|update|delete|mtm))?$/.exec(url.pathname);
      if (!match) return jsonResp({ error: 'unknown owner operation' }, 404);
      const identity = await resolveIdentity(request, env);
      if (identity.role === 'anon') return unauthorized('personal account sign-in required');
      if (!['owner', 'service'].includes(identity.role)) return forbidden('owner account');
      if (!['GET', 'POST'].includes(request.method)) return jsonResp({ error: 'method not allowed' }, 405);
      const operation = match[2] || '/';
      const allowed = match[1] === 'watchlist' ? ['/', '/add', '/remove', '/replace'] : ['/', '/add', '/close', '/update', '/delete', '/mtm'];
      if (!allowed.includes(operation) || (request.method === 'GET' && operation !== '/')) return jsonResp({ error: 'unknown owner operation' }, 404);
      if (!env.ADMIN_TOKEN) return jsonResp({ error: 'private account service unavailable' }, 503);
      const body = request.method === 'POST' ? await boundedBody(request, 1000000) : undefined;
      if (body === null) return jsonResp({ error: 'account request too large' }, 413);
      const base = match[1] === 'watchlist'
        ? 'https://kzwn6o5kbm7kqdqoioiw32hd4m0rzzsr.lambda-url.us-east-1.on.aws'
        : 'https://c6bhlnugikpdjulunpf6qeu66q0ugtbg.lambda-url.us-east-1.on.aws';
      try {
        const upstream = await fetch(base + operation, {method: request.method, body,
          headers: {'Content-Type':'application/json', 'X-JH-Service-Token':env.ADMIN_TOKEN},
          redirect: 'manual', cache: 'no-store'});   // Workers refuse redirect 'error' and throw: every answer was a 503
        if (upstream.status >= 300 && upstream.status < 400) throw new Error('redirected');
        return new Response(upstream.body, {status: upstream.status, headers: {...corsHeaders(),
          'Content-Type':'application/json', 'Cache-Control':'private, no-store', Vary:'Authorization'}});
      } catch (_) { return jsonResp({ error: 'private account service unavailable' }, 503); }
    }
    if (url.pathname === "/journal") {
      const jid = await resolveIdentity(request, env);
      let jwho = journalStoreFor(jid, url);
      let migrateOwnerLegacy = jid.role === 'owner';
      if (!jwho) return unauthorized("journal is private: sign in");
      if (jid.role === "service") {
        const owners = await ownerBinding(env);
        if (!url.searchParams.get("uid") && !owners.uids.length) return jsonResp({ error: "journal owner binding unavailable" }, 503);
        if (!url.searchParams.get("uid")) jwho = owners.uids[0];
        migrateOwnerLegacy = owners.uids.includes(jwho);
      }
      if (!["GET", "PUT", "POST"].includes(request.method)) return jsonResp({ error: "method not allowed" }, 405);
      let body = null;
      if (request.method !== "GET") {
        const raw = await boundedBody(request, 10000000);
        if (raw === null) return jsonResp({ error: "too large" }, 413);
        try { body = JSON.parse(raw); } catch (_) { return jsonResp({ error: "invalid json" }, 400); }
      }
      return accountRequest(env, "journal:" + jwho, "journal", {
        method: request.method, actor: { role: jid.role, uid: jid.uid }, store: jwho, body, migrateOwnerLegacy,
      });
    }

    // ── /brain — SHARDED storage: one KV key per note (bnote:<user>:<id>) + a
    // small index (bidx:<user>). Scales far past the 25MB single-value limit
    // (effectively unlimited / 500MB+), and each save writes only the ONE note
    // that changed — tiny, fast, no race, no size error.
    //   GET  /brain?uid=…                 → {notes:[…], scope}   (reads index + shards)
    //   PUT  /brain?uid=…  {note:{…}}      → upsert one note  (tiny write)
    //   PUT  /brain?uid=…  {delete:"<id>"} → delete one note
    //   PUT  /brain?uid=…  {notes:[…]}     → bulk replace (migration / import); shards it
    // ── /brain-debug — server-side truth: lists every brain identity in KV and
    // how many notes each holds. Lets us SEE where notes landed without the
    // browser. Read-only, no secrets exposed (ids are non-sensitive uuids). ──
    // ── /brain-purge — ADMIN maintenance: delete junk/test shards and prune the
    // index in bounded batches (the brain fragmented to 138k shards from test
    // loops, making reads exceed the subrequest limit). Gated by an admin token.
    // ?uid=<id>&token=<t>&max=<n>  → scans the index, deletes junk-pattern notes,
    // returns progress; call repeatedly until done. ──
    if (url.pathname === "/brain-purge") {
      if (!env.USER_DATA) return jsonResp({ error: "no kv" }, 503);
      // audit 2026-09-08 INST-01/06: maintenance is a ROLE (owner or service), not a query-string literal.
      const pid = await resolveIdentity(request, env);
      if (pid.role !== "owner" && pid.role !== "service") return pid.role === "anon" ? unauthorized("maintenance") : forbidden();
      const uid = pid.role === "owner" ? (env.BRAIN_OWNER_STORE || OWNER_BRAIN_STORE_DEFAULT) : cleanUid(url.searchParams.get("uid"));
      if (!uid) return jsonResp({ error: "uid required for service purge" }, 400);
      if (url.searchParams.get("reset") === "1") {
        try {
          await env.USER_DATA.put("bidx:" + uid, "[]");
          await env.USER_DATA.put("bcache:" + uid, "[]");                 // clear served cache
          await env.USER_DATA.delete("brain:" + uid).catch(() => {});      // legacy blob
          await env.USER_DATA.delete("bcache:" + uid + ":wip").catch(() => {});
          await env.USER_DATA.delete("bcache:" + uid + ":keepids").catch(() => {});
          await env.USER_DATA.delete("bcache:" + uid + ":seen").catch(() => {});
          return jsonResp({ ok: true, mode: "reset", uid, cleared: ["index", "cache", "wip", "legacy"] });
        } catch (e) { return jsonResp({ error: String(e).slice(0, 120) }, 500); }
      }
      const max = Math.min(parseInt(url.searchParams.get("max") || "400", 10) || 400, 800);
      const IDX = "bidx:" + uid, NP = "bnote:" + uid + ":";
      var stripGarble = url.searchParams.get("garble") === "1";
      function isGarble(t){
        t=(t||"").trim();
        if(t.length<20) return true;                       // too short to be a real note
        var letters=(t.match(/[a-zA-Z]/g)||[]).length;
        var alnumWords=(t.match(/\b[a-zA-Z]{3,}\b/g)||[]).length;  // real words (3+ letters)
        var ratio=letters/t.length;
        // OCR garble = low letter ratio OR very few real words for its length
        if(ratio<0.55) return true;                        // lots of symbols/digits/pipes
        if(alnumWords < Math.max(4, t.length/40)) return true; // sparse real words
        if(/[|©£@]{2,}/.test(t) || /\b[a-z]\b(\s+\b[a-z]\b){4,}/i.test(t)) return true; // table/char fragments
        return false;
      }
      function isJunk(t) {
        t = t || "";
        if ((t.split("MACRO NOTE.").length > 4) || t.startsWith("XXXX") ||
          /^(test|cors check|kv reset check|save path test|round-trip persistence test)$/.test(t) ||
          /^(multi note |batch note |real note |device save test)/.test(t) ||
          t.indexOf("no-preflight") >= 0 || t.indexOf("PERMANENCE TEST") >= 0) return true;
        if (stripGarble && isGarble(t)) return true;
        return false;
      }
      try {
        let ids = JSON.parse(await env.USER_DATA.get(IDX) || "[]");
        const offset = Math.max(0, parseInt(url.searchParams.get("offset") || "0", 10) || 0);
        const window = ids.slice(offset, offset + max);   // walk by offset (was re-scanning front)
        let deleted = 0;
        const raws = await Promise.all(window.map(id => env.USER_DATA.get(NP + id).then(v => [id, v]).catch(() => [id, null])));
        const deadSet = new Set();
        for (const [id, raw] of raws) {
          let junk = false, txt = "";
          if (raw) { try { txt = (JSON.parse(raw).text) || ""; } catch (e) {} }
          if (!raw || isJunk(txt)) { await env.USER_DATA.delete(NP + id).catch(() => {}); deadSet.add(id); deleted++; }
        }
        if (deleted) {
          ids = ids.filter(x => !deadSet.has(x));
          await env.USER_DATA.put(IDX, JSON.stringify(ids));
          await env.USER_DATA.delete("bcache:" + uid).catch(() => {});  // invalidate fast-read cache
        }
        const nextOffset = offset + window.length - deleted;
        return jsonResp({ ok: true, uid, scanned: window.length, deleted, total_now: ids.length, next_offset: nextOffset, more: nextOffset < ids.length });
      } catch (e) {
        return jsonResp({ error: String(e).slice(0, 150) }, 500);
      }
    }

    if (url.pathname === "/brain-debug") {
      if (!env.USER_DATA) return jsonResp({ error: "no kv" }, 503);
      // audit 2026-09-08 INST-01: identity enumeration is owner/service only.
      const did = await resolveIdentity(request, env);
      if (did.role !== "owner" && did.role !== "service") return did.role === "anon" ? unauthorized("debug") : forbidden();
      try {
        const out = { identities: [], device_ids: [], total_note_shards: 0 };
        let cursor = undefined;
        const indexes = [];
        do {
          const list = await env.USER_DATA.list({ prefix: "bidx:", cursor });
          for (const k of list.keys) indexes.push(k.name);
          cursor = list.list_complete ? undefined : list.cursor;
        } while (cursor);
        for (const idxKey of indexes) {
          const who = idxKey.slice("bidx:".length);
          let ids = [];
          try { ids = JSON.parse(await env.USER_DATA.get(idxKey) || "[]"); } catch (e) {}
          out.identities.push({ uid: who, kind: who.startsWith("dev-") ? "guest" : "account", notes: ids.length });
          out.total_note_shards += ids.length;
        }
        // also count raw note shards + legacy blobs
        let c2 = undefined, shardCount = 0, legacy = [];
        do {
          const list = await env.USER_DATA.list({ prefix: "bnote:", cursor: c2 });
          shardCount += list.keys.length;
          c2 = list.list_complete ? undefined : list.cursor;
        } while (c2);
        out.raw_note_shards = shardCount;
        let c3 = undefined;
        do {
          const list = await env.USER_DATA.list({ prefix: "brain:", cursor: c3 });
          for (const k of list.keys) legacy.push(k.name);
          c3 = list.list_complete ? undefined : list.cursor;
        } while (c3);
        out.legacy_blobs = legacy;
        return jsonResp(out);
      } catch (e) {
        return jsonResp({ error: String(e).slice(0, 150) }, 500);
      }
    }

    if (url.pathname === "/brain") {
      if (!env.USER_DATA) {
        return new Response(JSON.stringify({ error: "store unavailable" }),
          { status: 503, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      // audit 2026-09-08 INST-01: the store is chosen by ROLE from a verified
      // identity. ?uid= is honoured only for the service role. Anonymous -> 401
      // (brain.html then falls back to the read-only public mirror data/brain.json).
      const bid = await resolveIdentity(request, env);
      const who = brainStoreFor(bid, url, env);
      if (!who) return unauthorized("brain is private: sign in");
      const uidParam = who;
      const isMaint = (bid.role === "owner" || bid.role === "service");
      const IDX_KEY = "bidx:" + who;            // JSON array of note ids (order)
      const NOTE_PREFIX = "bnote:" + who + ":";
      const CACHE_KEY = "bcache:" + who;        // SINGLE key holding the full notes array → instant reads
      const LEGACY_KEY = "brain:" + who;        // old single-blob (for migration)
      const PIN_KEY = "brainpin:" + who;        // legacy marker only (pin_set for old clients); no longer an auth factor
      async function readIndex() {
        try { return JSON.parse(await env.USER_DATA.get(IDX_KEY) || "[]"); } catch (e) { return []; }
      }
      async function readAllNotes() {
        let ids = await readIndex();
        // one-time migration: if no index yet but a legacy blob exists, shard it
        if ((!ids || !ids.length)) {
          const legacy = await env.USER_DATA.get(LEGACY_KEY);
          // Only migrate a reasonably-sized legacy blob. A huge one is almost
          // certainly junk/corrupt and would time out the read — skip + drop it.
          if (legacy && legacy.length < 2000000) {
            try {
              const obj = JSON.parse(legacy);
              const notes = Array.isArray(obj.notes) ? obj.notes : [];
              if (notes.length) {
                const newIds = [];
                for (const n of notes) {
                  if (n && n.id) { await env.USER_DATA.put(NOTE_PREFIX + n.id, JSON.stringify(n)); newIds.push(n.id); }
                }
                await env.USER_DATA.put(IDX_KEY, JSON.stringify(newIds));
                ids = newIds;
              }
              await env.USER_DATA.delete(LEGACY_KEY);  // migrated → remove the blob
            } catch (e) { await env.USER_DATA.delete(LEGACY_KEY); }
          } else if (legacy) {
            await env.USER_DATA.delete(LEGACY_KEY);  // oversized/junk → drop it, don't migrate
          }
        }
        // Fetch all note shards in PARALLEL (serial awaits were slow/timed out
        // with many notes → 'Loading…' hung). Batch to stay within subrequest
        // limits, preserve index order.
        const notes = [];
        const BATCH = 250;
        for (let i = 0; i < ids.length; i += BATCH) {
          const slice = ids.slice(i, i + BATCH);
          const raws = await Promise.all(slice.map(id => env.USER_DATA.get(NOTE_PREFIX + id).catch(() => null)));
          for (const raw of raws) {
            if (raw) { try { notes.push(JSON.parse(raw)); } catch (e) {} }
          }
        }
        return notes;
      }

      // CHUNKED CACHE BUILD: assemble bcache:<uid> in offset windows so we never
      // fan-out all 854 shards in one invocation (that 500s). Call repeatedly with
      // ?build=1&offset=N until done. Admin-token gated.
      // DEDUP: walk the index in offset windows, drop notes whose normalized text
      // was already seen (keeps first occurrence). Carries the seen-set across calls
      // via a temp key. Call ?dedup=1&offset=N&token=... until done. Updates index+cache.
      // ONE-SHOT DEDUP: read the cache, dedup by normalized text in memory, write
      // back the deduped index+cache in a single call (works for brains ≤~10k).
      if (url.searchParams.get("dedupnow") === "1") {
        if (!isMaint) return forbidden("maintenance requires the owner or service role");
        try {
          function nz(t){ return String(t||"").toLowerCase().replace(/\s+/g," ").replace(/[^\w\s]/g,"").trim().slice(0,200); }
          let cache = [];
          try { cache = JSON.parse(await env.USER_DATA.get(CACHE_KEY) || "[]"); } catch(e){}
          const seen = new Set(); const keep = []; const keepIds = [];
          for (const n of cache) {
            if (!n || !n.id) continue;
            const k = nz(n.text);
            if (k.length >= 8 && seen.has(k)) continue;
            if (k.length >= 8) seen.add(k);
            keep.push(n); keepIds.push(n.id);
          }
          await env.USER_DATA.put(CACHE_KEY, JSON.stringify(keep));
          await env.USER_DATA.put(IDX_KEY, JSON.stringify(keepIds));
          return jsonResp({ ok: true, before: cache.length, after: keep.length, removed: cache.length - keep.length });
        } catch (e) { return jsonResp({ error: String(e).slice(0,150) }, 500); }
      }
      if (url.searchParams.get("dedup") === "1") {
        if (!isMaint) return forbidden("maintenance requires the owner or service role");
        try {
          function norm(t){ return String(t||"").toLowerCase().replace(/\s+/g," ").replace(/[^\w\s]/g,"").trim().slice(0,300); }
          let ids = JSON.parse(await env.USER_DATA.get(IDX_KEY) || "[]");
          const offset = Math.max(0, parseInt(url.searchParams.get("offset") || "0", 10) || 0);
          const win = 200;
          const SEEN = CACHE_KEY + ":dedupseen", KEEP = CACHE_KEY + ":dedupkeep";
          if (offset === 0) { await env.USER_DATA.put(SEEN, "{}"); await env.USER_DATA.put(KEEP, "[]"); }
          let seen = JSON.parse(await env.USER_DATA.get(SEEN) || "{}");
          let keep = JSON.parse(await env.USER_DATA.get(KEEP) || "[]");
          const slice = ids.slice(offset, offset + win);
          const raws = await Promise.all(slice.map(id => env.USER_DATA.get(NOTE_PREFIX + id).then(v=>[id,v]).catch(()=>[id,null])));
          let dropped = 0;
          for (const [id, raw] of raws) {
            if (!raw) { dropped++; continue; }
            let txt = ""; try { txt = JSON.parse(raw).text || ""; } catch (e) {}
            const k = norm(txt);
            if (k.length < 8) { keep.push(id); continue; }   // too short to dedup safely → keep
            if (seen[k]) { await env.USER_DATA.delete(NOTE_PREFIX + id).catch(()=>{}); dropped++; }
            else { seen[k] = 1; keep.push(id); }
          }
          await env.USER_DATA.put(SEEN, JSON.stringify(seen));
          await env.USER_DATA.put(KEEP, JSON.stringify(keep));
          const next = offset + win;
          const done = next >= ids.length;
          if (done) {
            await env.USER_DATA.put(IDX_KEY, JSON.stringify(keep));
            // rebuild cache from the deduped keep set
            const cacheRaws = [];
            for (let i = 0; i < keep.length; i += 200) {
              const part = await Promise.all(keep.slice(i, i+200).map(id => env.USER_DATA.get(NOTE_PREFIX + id).catch(()=>null)));
              for (const r of part) { if (r) { try { cacheRaws.push(JSON.parse(r)); } catch(e){} } }
            }
            await env.USER_DATA.put(CACHE_KEY, JSON.stringify(cacheRaws));
          }
          return jsonResp({ ok: true, kept: keep.length, dropped_total: "see kept vs index", scanned_to: next, total_index: ids.length, done });
        } catch (e) { return jsonResp({ error: String(e).slice(0, 150) }, 500); }
      }
      if (url.searchParams.get("build") === "1") {
        if (!isMaint) return forbidden("maintenance requires the owner or service role");
        try {
          // garble/junk filter so we keep ONLY real notes (index re-grew to 26k junk)
          function realNote(t){
            t=(t||"").trim();
            if(t.length<25) return false;
            if((t.split("MACRO NOTE.").length>4)||t.startsWith("XXXX")) return false;
            if(/^(test|cors check|kv reset check|save path test|round-trip persistence test)$/.test(t)) return false;
            if(/^(multi note |batch note |real note |device save test)/.test(t)) return false;
            if(t.indexOf("no-preflight")>=0||t.indexOf("PERMANENCE TEST")>=0) return false;
            // AI-assistant chat transcript / dev-log junk (polluted the brain)
            var tl=t.toLowerCase();
            if(/would you like me to|shall i|let me |here'?s (what|the|your)|✅|🔥|📈|📬|perfect —|you now have|i'?ll (build|create|add|start)|let'?s build|do you want me to/.test(tl)) return false;
            if(/^[\[{]/.test(t) && /[\]}]$/.test(t)) return false;          // JSON blob
            if(/\{"results"|"id":|→ returns|lambda|endpoint|backend|frontend|deploy|api key|\.json|http[s]?:\/\//.test(tl)) return false;  // code/dev
            if(/^(step \d|fix \d|ops \d|\d+\.\s)/.test(tl)) return false;   // numbered build steps
            var letters=(t.match(/[a-zA-Z]/g)||[]).length;
            var words=(t.match(/\b[a-zA-Z]{3,}\b/g)||[]).length;
            if(letters/t.length < 0.6) return false;
            if(words < Math.max(5, t.length/45)) return false;
            if(/[|©£@]{2,}/.test(t)) return false;
            return true;
          }
          let ids = JSON.parse(await env.USER_DATA.get(IDX_KEY) || "[]");
          const offset = Math.max(0, parseInt(url.searchParams.get("offset") || "0", 10) || 0);
          const win = 400;
          function normT(t){ return String(t||"").toLowerCase().replace(/\s+/g," ").replace(/[^\w\s]/g,"").trim().slice(0,250); }
          if (offset === 0) { await env.USER_DATA.put(CACHE_KEY + ":wip", "[]"); await env.USER_DATA.put(CACHE_KEY + ":keepids", "[]"); await env.USER_DATA.put(CACHE_KEY + ":seen", "{}"); }
          let acc = JSON.parse(await env.USER_DATA.get(CACHE_KEY + ":wip") || "[]");
          let keepIds = JSON.parse(await env.USER_DATA.get(CACHE_KEY + ":keepids") || "[]");
          let seen = JSON.parse(await env.USER_DATA.get(CACHE_KEY + ":seen") || "{}");
          const slice = ids.slice(offset, offset + win);
          const raws = await Promise.all(slice.map(id => env.USER_DATA.get(NOTE_PREFIX + id).then(v=>[id,v]).catch(() => [id,null])));
          for (const [id,raw] of raws) {
            if (!raw) continue;
            try {
              var n = JSON.parse(raw);
              if (!realNote(n.text)) continue;          // garble/junk → drop
              var k = normT(n.text);
              if (k.length >= 8 && seen[k]) continue;    // duplicate text → drop
              if (k.length >= 8) seen[k] = 1;
              acc.push(n); keepIds.push(id);
            } catch (e) {}
          }
          await env.USER_DATA.put(CACHE_KEY + ":wip", JSON.stringify(acc));
          await env.USER_DATA.put(CACHE_KEY + ":keepids", JSON.stringify(keepIds));
          await env.USER_DATA.put(CACHE_KEY + ":seen", JSON.stringify(seen));
          const next = offset + win;
          const done = next >= ids.length;
          if (done) {
            await env.USER_DATA.put(CACHE_KEY, JSON.stringify(acc));   // promote cache
            await env.USER_DATA.put(IDX_KEY, JSON.stringify(keepIds)); // COMPACT index → real notes only
          }
          return jsonResp({ ok: true, kept: acc.length, scanned_to: next, total_index: ids.length, done });
        } catch (e) { return jsonResp({ error: String(e).slice(0, 150) }, 500); }
      }
      if (request.method === "GET") {
        // CACHE-FIRST: read the single bcache:<uid> key (instant — no 854-shard
        // fan-out that was timing out). If missing, rebuild from shards once and
        // cache it. This is the audit's read-path fix.
        let notes = null;
        try {
          const cached = await env.USER_DATA.get(CACHE_KEY);
          if (cached) notes = JSON.parse(cached);
        } catch (e) {}
        if (notes === null) {
          // No cache yet. Do NOT fan-out 854 shards here (it 500s/times out).
          // Return empty fast with a flag; the cache is built via ?build=1.
          const idsLen = (JSON.parse(await env.USER_DATA.get(IDX_KEY) || "[]")).length;
          return new Response(JSON.stringify({ notes: [], pin_set: !!(await env.USER_DATA.get(PIN_KEY)), scope: bid.role, store: who, cache_building: true, index_count: idsLen }),
            { headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...corsHeaders() } });
        }
        if (url.searchParams.get("videos") !== "0") notes = notes.concat(await videoNotes(env, who));   // his written-out videos, marked kind "video" (2026-12-27)
        const hasPin = !!(await env.USER_DATA.get(PIN_KEY));
        return new Response(JSON.stringify({ notes, pin_set: hasPin, scope: bid.role, store: who, cached: true }),
          { headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...corsHeaders() } });
      }

      if (request.method === "PUT" || request.method === "POST") {
        const rawText = await request.text();
        let body = null; try { body = JSON.parse(rawText); } catch (e) {}
        if (body && body._pin) delete body._pin;   // PIN retired as an auth factor (audit 2026-09-08)
        if (await takeVideoWrites(env, who, body) && !body.note && !body.delete && !(body.notes_upsert || []).length && !Array.isArray(body.notes)) return jsonResp({ ok: true, mode: "video" });
        try {
          if (!body) throw new Error("invalid json");
          // ── WRITE-TIME JUNK GUARD: reject AI-chat transcripts, code/dev-logs,
          // garble, and oversized bulk writes so the brain can NEVER re-pollute. ──
          function _isJunk(t){
            t=(t||"").trim();
            if(t.length<25) return true;
            var tl=t.toLowerCase();
            if((t.split("MACRO NOTE.").length>4)||t.startsWith("XXXX")) return true;
            if(/would you like me to|shall i|here'?s (what|the|your)|✅|🔥|📈|📬|🧬|🚨|➗|perfect —|you now have|i'?ll (build|create|add|start)|let'?s build|do you want me to|or just a zip|upload to vercel/.test(tl)) return true;
            if(/^[\[{]/.test(t) && /[\]}]$/.test(t)) return true;
            if(/\{"results"|"id":|→ returns|lambda|endpoint|\bbackend\b|\bfrontend\b|\bdeploy\b|api key|\.json\b|http[s]?:\/\//.test(tl)) return true;
            if(/^(step \d|fix \d|ops \d|\d+\.\s)/.test(tl)) return true;
            var letters=(t.match(/[a-zA-Z]/g)||[]).length;
            var words=(t.match(/\b[a-zA-Z]{3,}\b/g)||[]).length;
            if(letters/t.length < 0.55) return true;
            if(words < Math.max(4, t.length/45)) return true;
            if(/[|©£@]{2,}/.test(t)) return true;
            return false;
          }
          // strip junk from incoming notes
          if (Array.isArray(body.notes_upsert)) body.notes_upsert = body.notes_upsert.filter(n => n && n.id && !_isJunk(n.text));
          if (Array.isArray(body.notes)) body.notes = body.notes.filter(n => n && n.id && !_isJunk(n.text));
          if (body.note && _isJunk(body.note.text)) return jsonResp({ ok: true, mode: "rejected-junk", id: body.note.id });
          // hard cap: a single bulk write can't carry more than 500 notes (stops the
          // 20k-array re-save that kept re-inflating the brain)
          if (Array.isArray(body.notes) && body.notes.length > 500) return jsonResp({ error: "bulk too large — max 500/write", got: body.notes.length }, 413);
          if (Array.isArray(body.notes_upsert) && body.notes_upsert.length > 500) return jsonResp({ error: "batch too large — max 500/write", got: body.notes_upsert.length }, 413);
          // CONTENT-DEDUP at write time: drop incoming notes whose normalized text
          // already exists in the brain (stops re-imports from re-duplicating).
          if ((body.note && body.note.id) || (Array.isArray(body.notes_upsert) && body.notes_upsert.length)) {
            try {
              function _nrm(t){ return String(t||"").toLowerCase().replace(/\s+/g," ").replace(/[^\w\s]/g,"").trim().slice(0,200); }
              const cacheArr = await (async()=>{ try{ var v=await env.USER_DATA.get(CACHE_KEY); return v?JSON.parse(v):[]; }catch(e){ return []; } })();
              const existingText = new Set(cacheArr.map(n => _nrm(n.text)).filter(k => k.length >= 8));
              if (body.note && existingText.has(_nrm(body.note.text))) {
                return jsonResp({ ok: true, mode: "dedup-skip", id: body.note.id });
              }
              if (Array.isArray(body.notes_upsert)) {
                const seenInBatch = new Set();
                body.notes_upsert = body.notes_upsert.filter(n => {
                  const k = _nrm(n && n.text);
                  if (k.length < 8) return true;
                  if (existingText.has(k) || seenInBatch.has(k)) return false;
                  seenInBatch.add(k); return true;
                });
              }
            } catch (e) {}
          }
          // CAPACITY CEILING raised to 15000 (real notes shouldn't be blocked); the
          // write-time dedup above prevents the duplicate-flood that hit the old 3000.
          if (body.note || (Array.isArray(body.notes_upsert) && body.notes_upsert.length)) {
            try {
              const curLen = (JSON.parse(await env.USER_DATA.get(IDX_KEY) || "[]")).length;
              const incoming = body.note ? 1 : body.notes_upsert.length;
              if (curLen + incoming > 15000) return jsonResp({ error: "brain at capacity (15000)", index: curLen }, 429);
            } catch (e) {}
          }
          // helpers to keep bcache:<uid> (the fast-read copy) in sync
          async function cacheGet(){ try{ var v=await env.USER_DATA.get(CACHE_KEY); return v?JSON.parse(v):null; }catch(e){ return null; } }
          async function cachePut(arr){ try{ await env.USER_DATA.put(CACHE_KEY, JSON.stringify(arr)); }catch(e){} }
          // (a0) BATCH upsert — many notes in one request (parallel KV writes).
          if (Array.isArray(body.notes_upsert) && body.notes_upsert.length) {
            const valid = body.notes_upsert.filter(n => n && n.id);
            const B = 40;
            for (let i = 0; i < valid.length; i += B) {
              await Promise.all(valid.slice(i, i + B).map(n => env.USER_DATA.put(NOTE_PREFIX + n.id, JSON.stringify(n)).catch(() => {})));
            }
            let ids = await readIndex();
            const have = new Set(ids);
            for (const n of valid) { if (!have.has(n.id)) { ids.unshift(n.id); have.add(n.id); } }
            await env.USER_DATA.put(IDX_KEY, JSON.stringify(ids));
            // cache sync: prepend new, replace existing
            let cache = await cacheGet(); if (cache === null) cache = await readAllNotes();
            const cmap = new Map(cache.map(n => [n.id, n]));
            for (const n of valid) cmap.set(n.id, n);
            // preserve index order
            await cachePut(ids.map(id => cmap.get(id)).filter(Boolean));
            return new Response(JSON.stringify({ ok: true, mode: "batch", count: valid.length }), { headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          // (a) upsert a single note
          if (body.note && body.note.id) {
            const n = body.note;
            const s = JSON.stringify(n);
            if (s.length > 20000000) return new Response(JSON.stringify({ error: "single note too large" }), { status: 413, headers: { "Content-Type": "application/json", ...corsHeaders() } });
            await env.USER_DATA.put(NOTE_PREFIX + n.id, s);
            let ids = await readIndex();
            if (!ids.includes(n.id)) { ids.unshift(n.id); await env.USER_DATA.put(IDX_KEY, JSON.stringify(ids)); }
            let cache = await cacheGet(); if (cache === null) cache = await readAllNotes();
            const idx = cache.findIndex(x => x.id === n.id);
            if (idx >= 0) cache[idx] = n; else cache.unshift(n);
            await cachePut(cache);
            return new Response(JSON.stringify({ ok: true, mode: "upsert", id: n.id }), { headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          // (b) delete a single note
          if (body.delete) {
            await env.USER_DATA.delete(NOTE_PREFIX + body.delete);
            let ids = (await readIndex()).filter(x => x !== body.delete);
            await env.USER_DATA.put(IDX_KEY, JSON.stringify(ids));
            let cache = await cacheGet(); if (cache === null) cache = await readAllNotes();
            await cachePut(cache.filter(x => x.id !== body.delete));
            return new Response(JSON.stringify({ ok: true, mode: "delete", id: body.delete }), { headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          // Defensive: array → bulk
          if (Array.isArray(body)) { body = { notes: body }; }
          if (Array.isArray(body.notes)) {
            const oldIds = await readIndex();
            const newIds = [];
            for (const n of body.notes) {
              if (n && n.id) { await env.USER_DATA.put(NOTE_PREFIX + n.id, JSON.stringify(n)); newIds.push(n.id); }
            }
            const newSet = new Set(newIds);
            for (const oid of oldIds) { if (!newSet.has(oid)) await env.USER_DATA.delete(NOTE_PREFIX + oid); }
            await env.USER_DATA.put(IDX_KEY, JSON.stringify(newIds));
            await cachePut(body.notes.filter(n => n && n.id));   // cache = exactly the new set
            try { await env.USER_DATA.delete(LEGACY_KEY); } catch (e) {}
            return new Response(JSON.stringify({ ok: true, mode: "bulk", count: newIds.length }), { headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          // If a notes_upsert/notes array was present but filtered to empty by the
          // junk guard, that's a successful no-op (not a 400). Avoids the cosmetic
          // error in the save log when a batch was all junk.
          if ("notes_upsert" in body || "notes" in body) {
            return jsonResp({ ok: true, mode: "noop", filtered: true });
          }
          return new Response(JSON.stringify({ error: "send {note}, {delete}, or {notes:[…]}", received_keys: Object.keys(body || {}) }), { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
        } catch (e) {
          return new Response(JSON.stringify({ error: "save failed", detail: String(e).slice(0, 100) }), { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
        }
      }
      return new Response("method not allowed", { status: 405, headers: corsHeaders() });
    }


    // ── Supabase JWT verification (ops 3156) ────────────────────────────
    // Returns the verified supabase user id for Authorization: Bearer <jwt>,
    // or null. 120s in-memory cache per isolate keeps latency ~0 on bursts.
    async function verifySupabaseUser() {
      const who = await verifyBearer(request, env);
      return who ? who.uid : null;
    }

    // ── /userstore/<kind> — per-account chart state (2026-10-06) ──────────────
    // GET  /userstore/chart-watchlist            → {doc, updated_at} | {doc:null}
    // PUT  /userstore/chart-watchlist            ← {doc, updated_at}  (≤ 3 MB)
    // GET  /userstore/chart-files                → index of imported files
    // PUT  /userstore/chart-files                ← index (≤ 300 KB)
    // GET  /userstore/chart-file?id=<id>         → one imported file (rows)
    // PUT  /userstore/chart-file?id=<id>         ← file (≤ 6 MB) or {"delete":true}
    // The account id comes only from the verified Supabase bearer token; no path or body identity is read.
    if (url.pathname.startsWith("/userstore/")) {
      const kind = url.pathname.slice("/userstore/".length);
      const LIMITS = { "chart-watchlist": 3000000, "chart-files": 300000, "chart-file": 6000000 };
      if (!LIMITS[kind]) return jsonResp({ error: "unknown store" }, 404);
      if (request.method !== "GET" && request.method !== "PUT") return jsonResp({ error: "method not allowed" }, 405);
      if (!env.USER_DATA) return jsonResp({ error: "user store unavailable" }, 503);
      const storeUid = await verifySupabaseUser();
      if (!storeUid) return jsonResp({ error: "auth required" }, 401);
      let key = "userstore:" + storeUid + ":" + kind;
      if (kind === "chart-file") {
        const fid = String(url.searchParams.get("id") || "");
        if (!/^[A-Za-z0-9_.:-]{1,80}$/.test(fid)) return jsonResp({ error: "invalid file id" }, 400);
        key += ":" + fid;
      }
      const priv = { "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization", ...corsHeaders() };
      if (request.method === "GET") {
        const raw = await env.USER_DATA.get(key);
        return new Response(raw || JSON.stringify({ doc: null }), { status: 200, headers: priv });
      }
      const raw = await boundedBody(request, LIMITS[kind]);
      if (raw === null) return jsonResp({ error: "payload too large", limit: LIMITS[kind] }, 413);
      let body; try { body = JSON.parse(raw); } catch (_) { return jsonResp({ error: "invalid json" }, 400); }
      if (!body || typeof body !== "object" || Array.isArray(body)) return jsonResp({ error: "store body must be an object" }, 400);
      if (kind === "chart-file" && body.delete === true) {
        await env.USER_DATA.delete(key);
        return new Response(JSON.stringify({ ok: true, deleted: true }), { headers: priv });
      }
      if (!("doc" in body)) return jsonResp({ error: "send {doc, updated_at}" }, 400);
      const stamp = Number(body.updated_at) || Date.now();
      await env.USER_DATA.put(key, JSON.stringify({ doc: body.doc, updated_at: stamp, saved_at: Date.now() }));
      return new Response(JSON.stringify({ ok: true, updated_at: stamp, bytes: raw.length }), { headers: priv });
    }

    // GET /workspace/home — load the signed-in user's home workspace.
    // PUT /workspace/home — replace it atomically (JSON, 500KB maximum).
    // The user id is derived exclusively from a verified Supabase Bearer token;
    // no path or body identity is accepted.
    if (url.pathname === "/workspace/home") {
      if (request.method !== "GET" && request.method !== "PUT") {
        return new Response("method not allowed", {
          status: 405,
          headers: { "Allow": "GET, PUT, OPTIONS", ...corsHeaders() },
        });
      }
      if (!env.WORKSPACE_COORDINATOR) return jsonResp({ error: "workspace store unavailable" }, 503);
      const workspaceUid = await verifySupabaseUser();
      if (!workspaceUid) return jsonResp({ error: "auth required" }, 401);
      const coordinatorId = env.WORKSPACE_COORDINATOR.idFromName(workspaceUid);
      const coordinator = env.WORKSPACE_COORDINATOR.get(coordinatorId);

      if (request.method === "GET") {
        const stored = await coordinator.fetch("https://workspace.internal/state");
        return new Response(stored.body, {
          status: stored.status,
          headers: {
            "Content-Type": "application/json",
            "Cache-Control": "private, no-store",
            ...corsHeaders(),
          },
        });
      }

      const declaredLength = Number(request.headers.get("Content-Length") || 0);
      if (declaredLength > 500000) return jsonResp({ error: "payload too large" }, 413);
      let bodyText;
      let body;
      try {
        bodyText = await request.text();
        if (new TextEncoder().encode(bodyText).byteLength > 500000) {
          return jsonResp({ error: "payload too large" }, 413);
        }
        body = JSON.parse(bodyText);
        if (!body || typeof body !== "object" || Array.isArray(body)) {
          return jsonResp({ error: "workspace must be a JSON object" }, 400);
        }
        if (!Array.isArray(body.cards) || body.cards.length > 500) {
          return jsonResp({ error: "workspace card limit is 500" }, 400);
        }
        if (!Number.isSafeInteger(body.revision) || body.revision < 1
            || !Number.isSafeInteger(body.baseRevision) || body.baseRevision < 0) {
          return jsonResp({ error: "workspace revision required" }, 400);
        }
      } catch (e) {
        return jsonResp({ error: "invalid json" }, 400);
      }
      const saved = await coordinator.fetch("https://workspace.internal/state", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      return new Response(saved.body, {
        status: saved.status,
        headers: {
          "Content-Type": "application/json",
          "Cache-Control": "private, no-store",
          ...corsHeaders(),
        },
      });
    }

    // GET /plan/self — durable, versioned Stripe projection is the only authority.
    // No KV/profile/auth-metadata fallback can elevate a user's entitlement.
    if ((url.pathname === "/plan/self" || url.pathname === "/plan/service") && request.method === "GET") {
      let pUid = null;
      if (url.pathname === "/plan/service") {
        if (!isServiceCaller(request, env)) return unauthorized("service identity required");
        pUid = cleanUid(url.searchParams.get("uid"));
      } else pUid = await verifySupabaseUser();
      if (!pUid) return unauthorized("verified user required");
      return accountRequest(env, "billing:" + pUid, "billing", { action: "plan", uid: pUid });
    }

    // ── /admin/* -- SERVICE-ROLE maintenance (audit 2026-09-08). Driven by ops
    // scripts on the GitHub runner with the SSM admin token; never by browsers.
    if (url.pathname.startsWith("/admin/")) {
      if (!isServiceCaller(request, env)) return unauthorized("service token required");
      if (!env.USER_DATA) return jsonResp({ error: "no kv" }, 503);
      const adminHeaders = { "apikey": env.SUPABASE_SERVICE_KEY, "Authorization": "Bearer " + env.SUPABASE_SERVICE_KEY };
      const canSupabase = !!(env.SUPABASE_URL && env.SUPABASE_SERVICE_KEY);

      // GET /admin/users -> Supabase accounts (id, email, timestamps) for owner binding.
      if (url.pathname === "/admin/users" && request.method === "GET") {
        if (!canSupabase) return jsonResp({ error: "supabase not configured" }, 503);
        const page = Math.max(1, parseInt(url.searchParams.get("page") || "1", 10) || 1);
        const r = await fetch(`${env.SUPABASE_URL}/auth/v1/admin/users?page=${page}&per_page=200`, { headers: adminHeaders });
        const d = await r.json().catch(() => null);
        if (!r.ok || !d) return jsonResp({ error: "supabase admin users failed", status: r.status }, 502);
        const users = (d.users || []).map(u => ({ id: u.id, email: u.email || null, created_at: u.created_at, last_sign_in_at: u.last_sign_in_at, provider: (u.app_metadata || {}).provider || null }));
        return jsonResp({ ok: true, page, n: users.length, users });
      }

      // GET /admin/owner -> current binding; POST {uid?, email?} -> add to binding.
      if (url.pathname === "/admin/owner") {
        const b = await ownerBinding(env);
        if (request.method === "GET") return jsonResp({ ok: true, owner_emails: b.emails, owner_uids: b.uids, brain_store: env.BRAIN_OWNER_STORE || OWNER_BRAIN_STORE_DEFAULT });
        if (request.method === "POST") {
          let body = {}; try { body = await request.json(); } catch (e) {}
          const uid = cleanUid(body.uid);
          if (!uid || uid.length < 20) return jsonResp({ error: "uid (verified supabase id) required" }, 400);
          const uids = Array.from(new Set(b.uids.concat([uid])));
          await env.USER_DATA.put("owner:uids", JSON.stringify(uids));
          return jsonResp({ ok: true, owner_uids: uids, owner_emails: b.emails });
        }
        return jsonResp({ error: "method not allowed" }, 405);
      }

      // POST /admin/userdata-migrate?cursor= -> move legacy u:<uid> blobs whose uid is NOT a
      // Supabase account into anon:<uid>. Ownership proof = Supabase admin lookup 404.
      if (url.pathname === "/admin/userdata-migrate" && request.method === "POST") {
        if (!canSupabase) return jsonResp({ error: "supabase not configured" }, 503);
        const dry = url.searchParams.get("dry") === "1";
        const cursor = url.searchParams.get("cursor") || undefined;
        const list = await env.USER_DATA.list({ prefix: "u:", cursor, limit: 100 });
        const out = { ok: true, scanned: 0, accounts: 0, migrated: 0, already: 0, errors: 0, dry, next_cursor: list.list_complete ? null : list.cursor, rows: [] };
        for (const k of list.keys) {
          const uid = k.name.slice(2);
          out.scanned++;
          if (!/^[0-9a-fA-F-]{20,64}$/.test(uid) && !/^[a-zA-Z0-9_\-]{8,64}$/.test(uid)) { out.errors++; continue; }
          let isAccount = null;
          try {
            const r = await fetch(`${env.SUPABASE_URL}/auth/v1/admin/users/${uid}`, { headers: adminHeaders });
            if (r.status === 200) isAccount = true;
            else if (r.status === 404 || r.status === 400 || r.status === 422) isAccount = false;   // not a user id
          } catch (e) { isAccount = null; }
          if (isAccount === null) { out.errors++; out.rows.push({ uid: uid.slice(0, 8) + "…", status: "lookup_failed" }); continue; }
          if (isAccount) { out.accounts++; continue; }
          const anonKey = "anon:" + uid;
          if (await env.USER_DATA.get(anonKey)) { out.already++; continue; }
          if (!dry) {
            const blob = await env.USER_DATA.get(k.name);
            if (blob) await env.USER_DATA.put(anonKey, blob);
          }
          out.migrated++;
          out.rows.push({ uid: uid.slice(0, 8) + "…", status: dry ? "would_migrate" : "migrated" });
        }
        return jsonResp(out);
      }
      return jsonResp({ error: "unknown admin route" }, 404);
    }

    // GET  /userdata/:uid           → returns stored JSON blob for user
    // PUT  /userdata/:uid {json}    → stores JSON blob for user
    // Keyed by anonymous device UID generated client-side. Backed by KV.
    if (url.pathname.startsWith("/userdata/")) {
      const uid = url.pathname.slice("/userdata/".length).replace(/[^a-zA-Z0-9_\-]/g, "");
      // ops 3367: "self" is the signed-in alias (drawer SYNC_URL). It must
      // reach the Bearer-verify below — the length gate was rejecting it
      // with 400 BEFORE auth ran, silently no-oping account favorites sync.
      if (uid !== "self" && (!uid || uid.length < 8 || uid.length > 64)) {
        return new Response(JSON.stringify({ error: "invalid uid" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      if (!env.USER_DATA) {
        return new Response(JSON.stringify({ error: "user store unavailable" }),
          { status: 503, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      // ops 3156: authenticated requests bind to the VERIFIED supabase uid —
      // the path uid can no longer touch another user's blob. Anonymous
      // (device-id) traffic is isolated in its own namespace.
      const verifiedUid = await verifySupabaseUser();
      const authed = !!verifiedUid;
      if (!authed && (request.headers.get("Authorization") || "").startsWith("Bearer ")) {
        return new Response(JSON.stringify({ error: "invalid token" }),
          { status: 401, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      // ops 3367: "self" is meaningless without a verified user — 401, never
      // an anon:self shared bucket.
      if (uid === "self" && !authed) {
        return new Response(JSON.stringify({ error: "auth required" }),
          { status: 401, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const kvKey = authed ? `u:${verifiedUid}` : `anon:${uid}`;
      // audit 2026-09-08 INST-02: anonymous callers never read u:<uid>. Legacy
      // pre-3156 anonymous blobs are moved to anon:<uid> by the service-only
      // /admin/userdata-migrate route after Supabase confirms the uid is NOT an
      // account -- an ownership proof, not a fallback.
      if (request.method === "GET") {
        const stored = await env.USER_DATA.get(kvKey);
        return new Response(stored || JSON.stringify({ empty: true }),
          { headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...corsHeaders() } });
      }
      if (request.method === "PUT" || request.method === "POST") {
        try {
          const bodyText = await request.text();
          if (bodyText.length > 500000) {  // 500KB cap per user
            return new Response(JSON.stringify({ error: "payload too large" }),
              { status: 413, headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          // Validate JSON
          JSON.parse(bodyText);
          await env.USER_DATA.put(kvKey, bodyText);
          return new Response(JSON.stringify({ ok: true, saved_at: Date.now() }),
            { headers: { "Content-Type": "application/json", ...corsHeaders() } });
        } catch (e) {
          return new Response(JSON.stringify({ error: "invalid json", detail: String(e) }),
            { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
        }
      }
      return new Response("method not allowed", { status: 405, headers: corsHeaders() });
    }


    if (url.pathname === "/" || url.pathname === "/health") {
      return new Response(
        JSON.stringify({
          name:           "justhodl-data-proxy",
          version:        "2.1.0",
          status:         "ok",
          upstream:       BUCKET_BASE,
          cache_rules:    CACHE_RULES.length,
          default_ttl_s:  DEFAULT_TTL,
          gzip:           "automatic via Cloudflare edge",
          fallback:       "tries /data/<file> if /<file> 404s and path has no slash",
        }, null, 2),
        { headers: { "Content-Type": "application/json", ...corsHeaders() } }
      );
    }

    // ─── BATCH QUOTES ROUTE ───
    // GET /quotes?tickers=AAPL,MSFT,NVDA → live snapshot via Polygon
    // Returns {tickers: {AAPL: {price, change, changePct, volume, ...}}}
    // Cached 30s at edge. Polygon key from worker env (server-side, secure).
    if (url.pathname === "/aff-click") {
      // Privacy-safe affiliate click counter (no PII). Increments a KV counter.
      try {
        const p = (url.searchParams.get("p") || "unknown").slice(0, 40);
        if (env.USER_DATA) {
          const k = "affclick:" + p + ":" + new Date().toISOString().slice(0, 10);
          const cur = parseInt(await env.USER_DATA.get(k) || "0", 10) || 0;
          await env.USER_DATA.put(k, String(cur + 1), { expirationTtl: 60 * 60 * 24 * 120 });
        }
        return new Response("ok", { headers: corsHeaders() });
      } catch (e) {
        return new Response("ok", { headers: corsHeaders() });
      }
    }

    if (url.pathname === "/billing-portal" && request.method === "POST") {
      // Stripe customer portal for the VERIFIED user (manage/cancel plan).
      if (!env.STRIPE_SECRET || !env.SUPABASE_URL || !env.SUPABASE_SERVICE_KEY)
        return jsonResp({ error: "billing not configured" }, 503);
      const vUid = await verifySupabaseUser();
      if (!vUid) return jsonResp({ error: "auth required" }, 401);
      try {
        const bindingResponse = await accountRequest(env, "billing:" + vUid, "billing", { action: "portal", uid: vUid });
        if (!bindingResponse.ok) return bindingResponse;
        const binding = await bindingResponse.json();
        const cust = binding.customer;
        if (!cust) return jsonResp({ error: "no billing profile" }, 404);
        const form = new URLSearchParams();
        form.set("customer", cust);
        form.set("return_url", "https://justhodl.ai/settings.html");
        const r = await fetch("https://api.stripe.com/v1/billing_portal/sessions", {
          method: "POST",
          headers: { "Authorization": "Bearer " + env.STRIPE_SECRET,
                     "Content-Type": "application/x-www-form-urlencoded" },
          body: form.toString() });
        const d = await r.json();
        return jsonResp({ url: d.url || null }, r.ok ? 200 : 502);
      } catch (e) { return jsonResp({ error: String(e).slice(0, 80) }, 500); }
    }

    if (url.pathname === "/create-checkout" && request.method === "POST") {
      // Create a Stripe Checkout session for a signed-in user. Body: {priceId,
      // userId, email, returnUrl}. Requires STRIPE_SECRET env (test or live).
      if (!env.STRIPE_SECRET) return jsonResp({ error: "billing not configured" }, 503);
      try {
        // audit 2026-09-08 INST-04: the buyer is the VERIFIED user; the plan is
        // derived on the server from an allowlisted price; return hosts are pinned.
        const buyer = await verifyBearer(request, env);
        if (!buyer) return unauthorized("sign in to start checkout");
        const b = await request.json().catch(() => ({}));
        const priceId = String(b.priceId || "").trim();
        const priceMap = pricePlanMap(env);
        if (!priceId || !priceMap[priceId]) return jsonResp({ error: "unknown price", price_id: priceId || null }, 400);
        const userId = buyer.uid;
        const email = buyer.email || "";
        const base = safeReturnBase(b.returnUrl);
        const bindingResponse = await accountRequest(env, "billing:" + userId, "billing", { action: "customer", uid: userId, email });
        if (!bindingResponse.ok) return bindingResponse;
        const binding = await bindingResponse.json();
        const form = new URLSearchParams();
        form.set("mode", "subscription");
        form.set("line_items[0][price]", priceId);
        form.set("line_items[0][quantity]", "1");
        form.set("success_url", base + "/settings.html?checkout=success");
        form.set("cancel_url", base + "/pricing.html?checkout=cancel");
        form.set("client_reference_id", userId);          // ties session → our user
        form.set("metadata[user_id]", userId);
        form.set("subscription_data[metadata][user_id]", userId);
        const plan = String(priceMap[priceId]).toLowerCase().replace(/[^a-z]/g, "").slice(0, 12) || "pro";
        form.set("metadata[plan]", plan);
        form.set("metadata[plan_source]", "server_price_map");
        form.set("subscription_data[metadata][plan]", plan);
        form.set("customer", binding.customer);
        const r = await fetch("https://api.stripe.com/v1/checkout/sessions", {
          method: "POST",
          headers: { "Authorization": "Bearer " + env.STRIPE_SECRET,
                     "Content-Type": "application/x-www-form-urlencoded" },
          body: form.toString(),
        });
        const sess = await r.json();
        if (sess.error) return jsonResp({ error: sess.error.message }, 400);
        return jsonResp({ url: sess.url, id: sess.id });
      } catch (e) {
        return jsonResp({ error: String(e).slice(0, 140) }, 500);
      }
    }

    if (url.pathname === "/stripe-webhook" && request.method === "POST") {
      // On checkout.session.completed / subscription changes, flip the user's
      // plan in Supabase via the service-role key. Verifies Stripe signature.
      if (!env.STRIPE_WEBHOOK_SECRET || !env.SUPABASE_SERVICE_KEY) {
        return new Response("not configured", { status: 503 });
      }
      try {
        const sig = request.headers.get("stripe-signature") || "";
        const payload = await request.text();
        const ok = await verifyStripeSig(payload, sig, env.STRIPE_WEBHOOK_SECRET);
        if (!ok) return new Response("bad signature", { status: 400 });
        const evt = JSON.parse(payload);
        const type = evt.type;
        const obj = evt.data && evt.data.object || {};
        const supported = ["checkout.session.completed", "customer.subscription.deleted", "customer.subscription.updated", "customer.subscription.created"];
        if (!supported.includes(type)) return jsonResp({ ok: true, ignored: true });
        const userId = type === "checkout.session.completed" ? obj.client_reference_id || obj.metadata?.user_id : obj.metadata?.user_id;
        const customer = typeof obj.customer === "string" ? obj.customer : obj.customer?.id;
        if (!userId || !customer || !evt.id) return jsonResp({ error: "billing event lacks bound owner/customer/id" }, 400);
        return accountRequest(env, "billing:" + userId, "billing", { action: "event", uid: userId, customer, event_id: evt.id });
      } catch (e) {
        // audit 2026-09-08 INST-05: a failure is a failure. 500 makes Stripe retry with backoff
        // instead of silently dropping a paid entitlement.
        return new Response("err " + String(e).slice(0, 100), { status: 500 });
      }
    }

    if (url.pathname === "/ai" || url.pathname.startsWith("/ai/")) {
      // ops 5300 -- AI engine (justhodl-ai): the SageMaker front window. Owner/service only. The
      // Lambda Function URL is read from the engine's own control pointer (data/ai/control.json,
      // written by the engine), never hard-coded here; the Lambda only ever sees the service token.
      if (request.method === "OPTIONS") return new Response("{}", { headers: corsHeaders() });
      const identity = await resolveIdentity(request, env);
      if (identity.role === 'anon') return unauthorized('the AI desk requires sign-in');
      if (identity.role !== 'owner' && identity.role !== 'service') return forbidden('owner AI desk');
      if (!['GET', 'POST'].includes(request.method)) return jsonResp({ error: 'method not allowed' }, 405);
      if (!env.ADMIN_TOKEN) return jsonResp({ error: 'AI service unavailable' }, 503);
      const sub = url.pathname === "/ai" ? "/status" : url.pathname.slice(3);
      if (!/^\/[a-z0-9/-]{1,40}$/.test(sub) || sub.includes("//")) return jsonResp({ error: 'unknown ai action' }, 404);
      const base = String(env.AI_LAMBDA_URL || "") || await aiLambdaUrl();
      if (!base) return jsonResp({ error: 'AI engine not launched yet (no control pointer)' }, 503);
      const body = request.method === 'POST' ? await boundedBody(request, 1000000) : undefined;
      if (body === null) return jsonResp({ error: 'request too large' }, 413);
      try {
        // same fetch shape as the proven /ask bridge (no cache/redirect options: those throw on some runtimes)
        const init = { method: request.method, headers: { 'Content-Type': 'application/json', 'X-JH-Service-Token': env.ADMIN_TOKEN } };
        if (body !== undefined) init.body = body;
        const upstream = await fetch(base.replace(/\/$/, '') + sub + (url.search || ''), init);
        const txt = await upstream.text();
        return new Response(txt, { status: upstream.status, headers: { ...corsHeaders(), 'Content-Type': 'application/json', 'Cache-Control': 'private, no-store', Vary: 'Authorization' } });
      } catch (e) { return jsonResp({ error: 'AI engine unavailable', detail: String(e).slice(0, 140) }, 502); }
    }

    if (url.pathname === "/ask-desk") {
      return handleAskDesk(request, env, {resolveIdentity, corsHeaders, boundedBody, jsonResp, unauthorized, forbidden});
    }

    if (url.pathname === "/ask") {
      // Proxy natural-language questions to the justhodl-ask Lambda Function URL.
      const ASK_URL = "https://mxfefd5s3l4kp7ywx4ztlboqui0jrmkc.lambda-url.us-east-1.on.aws/";
      if (request.method === "OPTIONS") return new Response("{}", { headers: corsHeaders() });
      const identity = await resolveIdentity(request, env);
      if (identity.role === 'anon') return unauthorized('personal research requires sign-in');
      if (identity.role !== 'owner' && identity.role !== 'service') return forbidden('owner research context');
      if (!env.ADMIN_TOKEN) return jsonResp({ error: 'private research service unavailable' }, 503);
      try {
        const body = await request.text();
        const r = await fetch(ASK_URL, { method: "POST", headers: { "Content-Type": "application/json", 'X-JH-Service-Token': env.ADMIN_TOKEN }, body });
        const txt = await r.text();
        return new Response(txt, { status: r.status, headers: { "Content-Type": "application/json", ...corsHeaders(), 'Cache-Control': 'private, no-store', Vary: 'Authorization' } });
      } catch (e) {
        return new Response(JSON.stringify({ error: "ask unavailable", detail: String(e).slice(0, 120) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/register-push" && request.method === "POST") {
      // Store a mobile push token for alert delivery (KV, 90-day TTL).
      try {
        const body = await request.json();
        const token = (body.token || "").slice(0, 400);
        if (!token) return new Response(JSON.stringify({ ok: false, error: "no token" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
        if (env.USER_DATA) {
          await env.USER_DATA.put("push:" + token,
            JSON.stringify({ platform: body.platform || "mobile", ts: Date.now() }),
            { expirationTtl: 60 * 60 * 24 * 90 });
        }
        return new Response(JSON.stringify({ ok: true }),
          { headers: { "Content-Type": "application/json", ...corsHeaders() } });
      } catch (e) {
        return new Response(JSON.stringify({ ok: false, error: String(e).slice(0, 120) }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/stream") {
      // Real-time quote stream. Browser opens a WebSocket; the worker polls
      // Polygon snapshot server-side every ~3s and pushes deltas. Compatible
      // with the equities REST plan (no Polygon WS tier needed).
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("expected websocket", { status: 426, headers: corsHeaders() });
      }
      const polygonKey = env.POLYGON_KEY || ""   /* audit 2026-09-08 INST-06: secret only, no literal fallback */;
      const pair = new WebSocketPair();
      const client = pair[0], server = pair[1];
      server.accept();
      let tickers = [];
      let alive = true;
      let last = {};
      server.addEventListener("message", (ev) => {
        try { const m = JSON.parse(ev.data); if (Array.isArray(m.tickers)) tickers = m.tickers.map(t => String(t).toUpperCase()).filter(Boolean).slice(0, 60); } catch (e) {}
      });
      server.addEventListener("close", () => { alive = false; });
      server.addEventListener("error", () => { alive = false; });
      const pump = async () => {
        let cycles = 0;
        while (alive && cycles < 600) {  // ~30 min cap then client reconnects
          cycles++;
          if (tickers.length) {
            try {
              const snapUrl = `https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers?tickers=${tickers.join(",")}&apiKey=${polygonKey}`;
              const d = await snapshotTickers(snapUrl, tickers, env);   /* Massive while it answers; FMP's quotes when it refuses (massive-standin.js) */
              const delta = {};
              for (const t of (d.tickers || [])) {
                const day = t.day || {}, prev = t.prevDay || {}, lt = t.lastTrade || {}, min = t.min || {};
                const price = lt.p || min.c || day.c || prev.c || 0;
                const pc = prev.c || 0;
                const changePct = pc ? ((price - pc) / pc * 100) : (t.todaysChangePerc || 0);
                if (last[t.ticker] !== price) {
                  last[t.ticker] = price;
                  delta[t.ticker] = { price, changePct, change: pc ? price - pc : 0, volume: day.v || 0 };
                }
              }
              if (Object.keys(delta).length && alive) server.send(JSON.stringify({ type: "quotes", t: Date.now(), quotes: delta }));
            } catch (e) {}
          }
          await new Promise(res => setTimeout(res, 3000));
        }
        try { server.close(1000, "cycle-limit"); } catch (e) {}
      };
      ctx.waitUntil(pump());
      return new Response(null, { status: 101, webSocket: client });
    }

    if (url.pathname === "/aggTrades" || url.pathname === "/api/trades") {
      const symbol = String(url.searchParams.get("symbol") || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
      const limit = Math.min(1000, Math.max(1, Number(url.searchParams.get("limit") || 500) || 500));
      if (!symbol) return jsonResp({ error: "missing symbol" }, 400);
      const hosts = ["https://api.binance.com", "https://data-api.binance.vision"];
      let raw = null, book = null, hostUsed = "";
      for (const host of hosts) {
        const r = await fetch(host + "/api/v3/aggTrades?symbol=" + encodeURIComponent(symbol) + "&limit=" + limit, { cf: { cacheTtl: 2 } });
        if (!r.ok) continue;
        raw = await r.json();
        hostUsed = host;
        try {
          const b = await fetch(host + "/api/v3/ticker/bookTicker?symbol=" + encodeURIComponent(symbol), { cf: { cacheTtl: 2 } });
          if (b.ok) book = await b.json();
        } catch (e) {}
        break;
      }
      if (!Array.isArray(raw) || !raw.length) {
        return jsonResp({ source: "unavailable", symbol, trades: [], note: "no public prints" }, 200);
      }
      const trades = raw.map((row) => ({
        t: Number(row.T) || 0,
        px: +row.p,
        sz: +row.q,
        side: row.m ? "sell" : "buy",
        id: String(row.a || row.T),
      })).filter((x) => x.t && Number.isFinite(x.px) && x.sz > 0);
      let pv = 0, vv = 0, buyVol = 0, sellVol = 0;
      for (const x of trades) {
        pv += x.px * x.sz; vv += x.sz;
        if (x.side === "buy") buyVol += x.sz; else sellVol += x.sz;
      }
      return jsonResp({
        source: "binance",
        host: hostUsed,
        symbol,
        trades,
        vwap: vv ? pv / vv : null,
        buyVol, sellVol, delta: buyVol - sellVol,
        bid: book ? +book.bidPrice : null,
        ask: book ? +book.askPrice : null,
        bidSz: book ? +book.bidQty : null,
        askSz: book ? +book.askQty : null,
      }, 200, { "cache-control": "public, max-age=2" });
    }
    if (url.pathname === "/quotes") {
      const tickersParam = (url.searchParams.get("tickers") || "").trim();
      if (!tickersParam) {
        return new Response(JSON.stringify({ error: "missing tickers param" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const tickers = tickersParam.toUpperCase().split(",")
        .map(t => t.trim()).filter(Boolean).slice(0, 60);  // cap 60
      const polygonKey = env.POLYGON_KEY || ""   /* audit 2026-09-08 INST-06: secret only, no literal fallback */;

      // Edge cache key per ticker set
      const qCacheKey = new Request(`https://quotes.cache/${massiveCacheSpace(env)}${tickers.sort().join(",")}`, { method: "GET" });
      const qCache = caches.default;
      let qResp = await qCache.match(qCacheKey);
      if (qResp) {
        const cached = await qResp.json();
        return new Response(JSON.stringify(cached),
          { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } });
      }

      try {
        const snapUrl = `https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers?tickers=${tickers.join(",")}&apiKey=${polygonKey}`;
        const snapData = await snapshotTickers(snapUrl, tickers, env, { cf: { cacheTtl: 30, cacheEverything: true } });   /* Massive, or FMP's quotes when it refuses */
        const out = { tickers: {}, ts: Date.now() };
        for (const t of (snapData.tickers || [])) {
          const day = t.day || {};
          const prevDay = t.prevDay || {};
          const lastTrade = t.lastTrade || {};
          const min = t.min || {};
          const price = lastTrade.p || min.c || day.c || prevDay.c || 0;
          const prevClose = prevDay.c || 0;
          const change = prevClose ? (price - prevClose) : (t.todaysChange || 0);
          const changePct = prevClose ? (change / prevClose * 100) : (t.todaysChangePerc || 0);
          out.tickers[t.ticker] = {
            price: price,
            change: change,
            changePct: changePct,
            volume: day.v || min.v || 0,
            high: day.h || 0,
            low: day.l || 0,
            open: day.o || 0,
            prevClose: prevClose,
            // additive (2026-10-06): lets the watchlist show the session close separately from extended-hours trades
            dayClose: day.c || 0,
            lastTradeTs: lastTrade.t ? Math.round(lastTrade.t / 1e6) : 0,
            updatedTs: t.updated ? Math.round(t.updated / 1e6) : 0,
          };
        }
        const respBody = JSON.stringify(out);
        const finalResp = new Response(respBody, {
          headers: {
            "Content-Type": "application/json",
            "Cache-Control": "public, max-age=30, s-maxage=30",
            "X-Cache": "MISS",
            ...corsHeaders(),
          },
        });
        ctx.waitUntil(qCache.put(qCacheKey, new Response(respBody, {
          headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=30" },
        })));
        return finalResp;
      } catch (e) {
        return new Response(JSON.stringify({ error: "quotes fetch failed", detail: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    // Stocks Starter + Options Starter + ETF Global — live per-ticker so the
    // chart data-type desk actually spends the Massive plan, not Yahoo-only.
    if (url.pathname.startsWith("/poly/")) {
      const kind = url.pathname.slice(6).split("/")[0];
      const ticker = (url.searchParams.get("ticker") || url.searchParams.get("symbol") || "").trim().toUpperCase();
      const polygonKey = env.POLYGON_KEY || "";
      if (!polygonKey) {
        return new Response(JSON.stringify({ error: "no polygon key", kind, ticker }),
          { status: 503, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      if (!ticker || !/^[A-Z0-9.\-:]{1,16}$/.test(ticker)) {
        return new Response(JSON.stringify({ error: "invalid ticker", kind }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const hosts = ["https://api.massive.com", "https://api.polygon.io"];
      const cache = caches.default;
      const ck = new Request(`https://poly.cache/${massiveCacheSpace(env)}${kind}/${ticker}`, { method: "GET" });
      const hit = await cache.match(ck);
      if (hit) {
        const b = await hit.text();
        return new Response(b, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } });
      }
      const paths = {
        news: `/v2/reference/news?ticker=${ticker}&limit=20&order=desc&sort=published_utc`,
        dividends: `/v3/reference/dividends?ticker=${ticker}&limit=20&order=desc`,
        splits: `/v3/reference/splits?ticker=${ticker}&limit=12&order=desc`,
        ticker: `/v3/reference/tickers/${ticker}`,
        related: `/v1/related-companies/${ticker}`,
        events: `/vX/reference/tickers/${ticker}/events?limit=20`,
        snapshot: `/v2/snapshot/locale/us/markets/stocks/tickers/${ticker}`,
        rsi: `/v1/indicators/rsi/${ticker}?timespan=day&window=14&limit=30&order=desc`,
        sma: `/v1/indicators/sma/${ticker}?timespan=day&window=50&limit=30&order=desc`,
        ema: `/v1/indicators/ema/${ticker}?timespan=day&window=20&limit=30&order=desc`,
        macd: `/v1/indicators/macd/${ticker}?timespan=day&limit=30&order=desc`,
        vwap: `/v1/indicators/vwap/${ticker}?timespan=day&limit=5&order=desc`,
        short: `/stocks/v1/short-interest?ticker=${ticker}&limit=8&sort=settlement_date.desc`,
        options: `/v3/snapshot/options/${ticker}?limit=40`,
        contracts: `/v3/reference/options/contracts?underlying_ticker=${ticker}&expired=false&limit=20&sort=expiration_date`,
        etfFlows: `/etf-global/v1/fund-flows?composite_ticker=${ticker}&sort=processed_date.desc&limit=1000`,
        etfProfile: `/etf-global/v1/profiles?composite_ticker=${ticker}&sort=processed_date.desc&limit=4`,
        etfHold: `/etf-global/v1/constituents?composite_ticker=${ticker}&sort=processed_date.desc&limit=80`,
      };
      async function poly(path) {
        let last = { error: "no host" };
        const abs = /^https?:\/\//.test(path);
        const hostsToTry = abs ? [""] : (massiveOff(env) ? [] : hosts);
        for (const host of hostsToTry) {
          try {
            let u = abs ? path : (host + path);
            if (!u.includes("apiKey=")) u += (u.includes("?") ? "&" : "?") + "apiKey=" + polygonKey;
            const r = await fetch(u, {
              cf: { cacheTtl: abs ? 3600 : 120, cacheEverything: true }
            });
            const j = await r.json();
            if (r.ok) return { ok: true, host: host || (new URL(u)).origin, status: r.status, body: j };
            last = { ok: false, host, status: r.status, body: j };
          } catch (e) {
            last = { ok: false, error: String(e).slice(0, 120) };
          }
        }
        if (!abs && (massiveOff(env) || massiveRefused(last.status))) {   /* Massive refused (or is switched off): FMP in Massive's shape, where FMP has it */
          const alt = await standInReference(path, env);
          if (alt) return alt;
        }
        return last;
      }
      async function allFundFlows(sym) {
        const rows = [];
        let path = `/etf-global/v1/fund-flows?composite_ticker=${encodeURIComponent(sym)}&sort=processed_date.asc&limit=50000`;
        let pages = 0;
        let hostUsed = "";
        while (path && pages < 40) {
          const got = await poly(path);
          const chunk = ((got.body && got.body.results) || []);
          if (got.host) hostUsed = got.host;
          if (!got.ok) {
            if (pages === 0 && String(path).indexOf("limit=50000") >= 0) {
              path = `/etf-global/v1/fund-flows?composite_ticker=${encodeURIComponent(sym)}&sort=processed_date.asc&limit=1000`;
              continue;
            }
            break;
          }
          for (let i = 0; i < chunk.length; i++) rows.push(chunk[i]);
          pages++;
          const nxt = got.body && got.body.next_url;
          if (!nxt || !chunk.length) break;
          path = nxt;
        }
        const seen = new Map();
        for (const r of rows) {
          const d = String((r && (r.processed_date || r.effective_date)) || "").slice(0, 10);
          if (!d) continue;
          seen.set(d, r);
        }
        const dates = [...seen.keys()].sort();
        return { rows: dates.map(d => seen.get(d)), pages, host: hostUsed };
      }
      try {
        let out = { ticker, kind, source: "massive" };
        if (kind === "etf-flow-hist") {
          const got = await allFundFlows(ticker);
          const rows = got.rows || [];
          if (!rows.length) {
            return new Response(JSON.stringify({ error: "no fund_flow tape", ticker, kind, pages: got.pages }),
              { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          out.n = rows.length;
          out.pages = got.pages;
          out.host = got.host;
          out.source = "Massive ETF Global fund-flows";
          out.from = rows[0] && (rows[0].processed_date || rows[0].effective_date);
          out.to = rows.length ? (rows[rows.length - 1].processed_date || rows[rows.length - 1].effective_date) : null;
          out.d = rows.map(r => r.processed_date || r.effective_date);
          out.f = rows.map(r => r.fund_flow);
          out.n_nav = rows.map(r => r.nav);
          const body = JSON.stringify(out);
          const fr = new Response(body, {
            headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600", "X-Cache": "MISS", ...corsHeaders() }
          });
          ctx.waitUntil(cache.put(ck, new Response(body, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600" } })));
          return fr;
        } else if (kind === "etf") {
          const [fl, pr, ho] = await Promise.all([poly(paths.etfFlows), poly(paths.etfProfile), poly(paths.etfHold)]);
          const holds = ((ho.body && ho.body.results) || []).slice().sort((a, b) => (b.weight || 0) - (a.weight || 0));
          out.flows = fl.body;
          out.profile = pr.body;
          out.holdings = Object.assign({}, ho.body || {}, { results: holds.slice(0, 40) });
          out.http = { flows: fl.status, profile: pr.status, holdings: ho.status };
        } else if (kind === "tech" || kind === "indicators") {
          const [rsi, sma, ema, macd] = await Promise.all([poly(paths.rsi), poly(paths.sma), poly(paths.ema), poly(paths.macd)]);
          out.rsi = rsi.body;
          out.sma = sma.body;
          out.ema = ema.body;
          out.macd = macd.body;
        } else if (kind === "ref") {
          const [tk, dv, sp, nw, rel, snap] = await Promise.all([
            poly(paths.ticker), poly(paths.dividends), poly(paths.splits), poly(paths.news),
            poly(paths.related), poly(paths.snapshot)
          ]);
          out.tickerDetail = tk.body;
          out.dividends = dv.body;
          out.splits = sp.body;
          out.news = nw.body;
          out.related = rel.body;
          out.snapshot = snap.body;
        } else {
          const p = paths[kind];
          if (!p) {
            return new Response(JSON.stringify({ error: "unknown kind", kind }),
              { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
          }
          const got = await poly(p);
          out = Object.assign(out, got.body || {}, { http: got.status, host: got.host });
        }
        const body = JSON.stringify(out);
        const fr = new Response(body, {
          headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=120", "X-Cache": "MISS", ...corsHeaders() }
        });
        ctx.waitUntil(cache.put(ck, new Response(body, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=120" } })));
        return fr;
      } catch (e) {
        return new Response(JSON.stringify({ error: "poly fetch failed", detail: String(e).slice(0, 160), kind, ticker }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/yf-ohlc") {
      // GET /yf-ohlc?symbol=BTC-USD&range=max → Yahoo Finance chart.
      // nowarehouse=1 skips the katlin/tv bank so the engine can merge 2014+ Yahoo
      // onto the 2020 crypto warehouse. Equities still prefer the warehouse.
      const symbol = (url.searchParams.get("symbol") || "").trim();
      const range = (url.searchParams.get("range") || "1y").trim();
      const interval = ["1d","1wk","1mo"].includes((url.searchParams.get("interval") || "1d").trim()) ? (url.searchParams.get("interval") || "1d").trim() : "1d";
      const forceYahoo = url.searchParams.get("nowarehouse") === "1" || url.searchParams.get("force") === "yahoo";
      if (!symbol || !/^[A-Za-z0-9.=^\-]{1,20}$/.test(symbol)) {
        return new Response(JSON.stringify({ error: "invalid symbol" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      if (!forceYahoo) {
        try {
          const warm = await warehouseOHLC(BUCKET_BASE, symbol, {"1d":"day","1wk":"week","1mo":"month"}[interval],1,env.SYMDIR_URL || "");
          if (warm) {
            /* 2026-11-21: an intraday interval asked of this route was answered with the coin's DAILY banked bars, which the chart then drew on its hourly view (ops 6882). */
            const askedInterval = (url.searchParams.get("interval") || "1d").trim();
            if (isCryptoWarehouse(warm.warehouse_key) && !["1d","1wk","1mo"].includes(askedInterval)) {
              return new Response(JSON.stringify({symbol, bars:[], count:0, source:"no intraday bars on this route", asked_interval:askedInterval}), {headers:{"Content-Type":"application/json", "Cache-Control":"no-store", "X-Source":"no intraday bars on this route", ...corsHeaders()}});
            }
            /* 2026-12-15: a currency, future or index bank that stopped (EURUSD=X at 2026-10-02) gets the newer days from Yahoo when Yahoo matches it (src/stale-tail.js). */
            /* 2026-12-22: a stock or fund that changed its ticker (BK is BNY since 2026-05-21) goes on under the new one (src/ticker-changes.js). */
            const ext = await carryOn(BUCKET_BASE, symbol, interval === "1d" ? await staleTail(symbol, await extendCryptoDaily(symbol, warm)) : warm, interval);
            return new Response(JSON.stringify({symbol, ...ext, count:ext.bars.length}), {headers:{"Content-Type":"application/json", "X-Source":ext.source || "warehouse", ...corsHeaders()}});
          }
        } catch (e) {
          return new Response(JSON.stringify({error:"warehouse lookup failed"}), {status:502,headers:{"Content-Type":"application/json",...corsHeaders()}});
        }
      }
      const yCacheKey = new Request(`https://yf.cache/${forceYahoo ? "nowarehouse" : "warehouse"}-v1/${symbol}/${range}/${interval}`, { method: "GET" });
      const yc = caches.default;
      const yhit = await yc.match(yCacheKey);
      if (yhit) { const b = await yhit.text(); return new Response(b, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } }); }
      try {
        const yUrl = range === "max"
          ? `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${interval}&period1=0&period2=${Math.floor(Date.now() / 1000)}`
          : `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${interval}&range=${encodeURIComponent(range)}`;
        const resp = await fetch(yUrl, {
          headers: YF_UA,
          cf: { cacheTtl: 300, cacheEverything: true },
        });
        const data = await resp.json();
        let bars = yahooResultToBars(data), changed = null;
        // 2026-12-31: a few days of a future come back empty from Yahoo, a month does not (short-range.js)
        bars = await shortRange(data, bars, range, async () => yahooResultToBars(await (await fetch(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${interval}&range=1mo`, { headers: YF_UA, cf: { cacheTtl: 300, cacheEverything: true } })).json()));
        if (bars.length < 2 && !forceYahoo) { changed = await carryOn(BUCKET_BASE, symbol, null, interval); if (changed) bars = changed.bars; }
        const out = JSON.stringify({ symbol, ...(changed || {}), bars, count: bars.length, source: "yahoo" });
        const finalResp = new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=300", "X-Cache": "MISS", "X-Source": "yahoo", ...corsHeaders() } });
        ctx.waitUntil(yc.put(yCacheKey, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=300" } })));
        return finalResp;
      } catch (e) {
        return new Response(JSON.stringify({ error: "yf fetch failed", detail: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/dbnomics-search") {
      // GET /dbnomics-search?q=inflation → search 90+ macro providers
      const qq = (url.searchParams.get("q") || "").trim();
      if (!qq) return new Response(JSON.stringify({ series: [] }), { headers: { "Content-Type": "application/json", ...corsHeaders() } });
      try {
        const dUrl = `https://api.db.nomics.world/v22/search?q=${encodeURIComponent(qq)}&limit=30`;
        const resp = await fetch(dUrl, { cf: { cacheTtl: 1800, cacheEverything: true } });
        const data = await resp.json();
        const docs = (data.results && data.results.docs) || [];
        const series = docs.map(d => ({
          id: `${d.provider_code}/${d.dataset_code}/${d.series_code}`,
          name: d.series_name || d.name,
          provider: d.provider_code, dataset: d.dataset_name || d.dataset_code,
        }));
        return new Response(JSON.stringify({ series }),
          { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=1800", ...corsHeaders() } });
      } catch (e) {
        return new Response(JSON.stringify({ series: [], error: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/dbnomics") {
      // GET /dbnomics?series=PROVIDER/DATASET/CODE → observations
      const sid = (url.searchParams.get("series") || "").trim();
      if (!sid || sid.split("/").length !== 3) {
        return new Response(JSON.stringify({ error: "invalid series id (need PROVIDER/DATASET/CODE)" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const dCacheKey = new Request(`https://dbn.cache/${sid}`, { method: "GET" });
      const dc = caches.default;
      const dhit = await dc.match(dCacheKey);
      if (dhit) { const b = await dhit.text(); return new Response(b, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } }); }
      try {
        const [prov, ds, code] = sid.split("/");
        const dUrl = `https://api.db.nomics.world/v22/series/${prov}/${ds}/${encodeURIComponent(code)}?observations=1`;
        const resp = await fetch(dUrl, { cf: { cacheTtl: 3600, cacheEverything: true } });
        const data = await resp.json();
        const doc = (data.series && data.series.docs && data.series.docs[0]) || {};
        const periods = doc.period || [];
        const values = doc.value || [];
        const bars = [];
        for (let i = 0; i < periods.length; i++) {
          const v = values[i];
          if (v == null || v === "NA") continue;
          const t = Math.floor(new Date(periods[i].length === 4 ? periods[i] + "-12-31" : periods[i].length === 7 ? periods[i] + "-01" : periods[i]).getTime() / 1000);
          if (isFinite(t) && isFinite(v)) bars.push({ time: t, value: +v, date: periods[i] });
        }
        bars.sort((a, b) => a.time - b.time);
        const out = JSON.stringify({ series: sid, name: doc.series_name || "", bars, count: bars.length });
        const finalResp = new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600", "X-Cache": "MISS", ...corsHeaders() } });
        ctx.waitUntil(dc.put(dCacheKey, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600" } })));
        return finalResp;
      } catch (e) {
        return new Response(JSON.stringify({ error: "dbnomics fetch failed", detail: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/fred") {
      // GET /fred?series=DGS10&obs=600 → FRED observations as {bars:[{time,value}]}
      const series = (url.searchParams.get("series") || "").trim().toUpperCase();
      const obs = Math.min(parseInt(url.searchParams.get("obs") || "600", 10) || 600, 5000);
      if (!series || !/^[A-Z0-9._\-]{1,40}$/.test(series)) {
        return new Response(JSON.stringify({ error: "invalid series" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const fredKey = env.FRED_KEY || ""   /* audit 2026-09-08 INST-06: secret only, no literal fallback */;
      const fCacheKey = new Request(`https://fred.cache/${series}/${obs}`, { method: "GET" });
      const fc = caches.default;
      const hit = await fc.match(fCacheKey);
      if (hit) {
        const body = await hit.text();
        return new Response(body, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } });
      }
      try {
        const fredUrl = `https://api.stlouisfed.org/fred/series/observations?series_id=${series}&api_key=${fredKey}&file_type=json&sort_order=desc&limit=${obs}`;
        const resp = await fetch(fredUrl, { cf: { cacheTtl: 3600, cacheEverything: true } });
        const data = await resp.json();
        const obsArr = (data.observations || [])
          .filter(o => o.value !== "." && o.value != null)
          .map(o => ({ time: Math.floor(new Date(o.date).getTime() / 1000), value: parseFloat(o.value), date: o.date }))
          .filter(o => isFinite(o.value))
          .sort((a, b) => a.time - b.time);
        const out = JSON.stringify({ series, bars: obsArr, count: obsArr.length });
        const finalResp = new Response(out, {
          headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600", "X-Cache": "MISS", ...corsHeaders() },
        });
        ctx.waitUntil(fc.put(fCacheKey, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600" } })));
        return finalResp;
      } catch (e) {
        return new Response(JSON.stringify({ error: "fred fetch failed", detail: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/fred-search") {
      // GET /fred-search?text=inflation → FRED full-text series search (800k+ series)
      const text = (url.searchParams.get("text") || "").trim();
      if (!text) {
        return new Response(JSON.stringify({ series: [] }),
          { headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const fredKey = env.FRED_KEY || ""   /* audit 2026-09-08 INST-06: secret only, no literal fallback */;
      try {
        const sUrl = `https://api.stlouisfed.org/fred/series/search?search_text=${encodeURIComponent(text)}&api_key=${fredKey}&file_type=json&limit=30&order_by=popularity&sort_order=desc`;
        const resp = await fetch(sUrl, { cf: { cacheTtl: 1800, cacheEverything: true } });
        const data = await resp.json();
        const series = (data.seriess || []).map(s => ({
          id: s.id, title: s.title, units: s.units_short || s.units,
          frequency: s.frequency_short || s.frequency, popularity: s.popularity,
          obs_start: s.observation_start, obs_end: s.observation_end,
        }));
        return new Response(JSON.stringify({ series }),
          { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=1800", ...corsHeaders() } });
      } catch (e) {
        return new Response(JSON.stringify({ series: [], error: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/ohlc") {
      // GET /ohlc?ticker=AAPL&mult=1&span=day&days=180 → Polygon aggregates (any interval)
      const ticker = (url.searchParams.get("ticker") || "").trim().toUpperCase();
      const days = Math.min(parseInt(url.searchParams.get("days") || "180", 10) || 180, 12000);
      const mult = Math.min(parseInt(url.searchParams.get("mult") || "1", 10) || 1, 60);
      const span = (url.searchParams.get("span") || "day").trim();
      const validSpans = ["minute", "hour", "day", "week", "month"];
      if (!ticker || !/^[A-Z0-9.\-]{1,12}$/.test(ticker) || !validSpans.includes(span)) {
        return new Response(JSON.stringify({ error: "invalid params" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const tail = url.searchParams.get("tail") === "1";
      if (tail && (span !== "day" || mult !== 1)) {
        return new Response(JSON.stringify({error:"forming tail requires span=day and mult=1"}), {status:400,headers:{"Content-Type":"application/json",...corsHeaders()}});
      }
      if (tail && !formingSession()) {
        return new Response(JSON.stringify({ticker,span,mult,bars:[],count:0,source:"no forming session"}), {headers:{"Content-Type":"application/json",...corsHeaders()}});
      }
      if (!tail) {
        try {
          const warm = await warehouseOHLC(BUCKET_BASE,ticker,span,mult,env.SYMDIR_URL || "");
          if (warm) {
            const ext = (span === "day" && mult === 1) ? await extendCryptoDaily(ticker, warm) : warm;
            return new Response(JSON.stringify({ticker,...ext,count:ext.bars.length}), {headers:{"Content-Type":"application/json","X-Source":ext.source || "warehouse",...corsHeaders()}});
          }
        } catch (e) {
          return new Response(JSON.stringify({error:"warehouse lookup failed"}), {status:502,headers:{"Content-Type":"application/json",...corsHeaders()}});
        }
      }
      /* 2026-11-21: a banked coin's hourly and minute bars (fetchCryptoIntraday). Anything it cannot answer falls through exactly as before. */
      if (!tail && (span === "minute" || span === "hour") && /^[A-Z0-9]{1,10}-USD$/.test(ticker)) {
        const cryptoKey = new Request(`https://ohlc.cache/crypto-intraday-v1/${ticker}/${mult}${span}/${days}`, { method: "GET" });
        const cryptoHit = await caches.default.match(cryptoKey);
        if (cryptoHit) return new Response(await cryptoHit.text(), { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } });
        let intraday = null;
        try { intraday = await fetchCryptoIntraday(ticker, span, mult, days, env); } catch (eI) { intraday = null; }
        if (intraday && intraday.unavailable) {
          /* Nothing else carries a coin's intraday bars: say so, uncached, rather than fall through to an answer that is empty for a minute. */
          return new Response(JSON.stringify({ ticker, span, mult, bars: [], count: 0, source: "crypto intraday unavailable", note: "No same-coin venue answered just now; asked again on the next request." }),
            { headers: { "Content-Type": "application/json", "Cache-Control": "no-store", "X-Source": "crypto intraday unavailable", ...corsHeaders() } });
        }
        if (intraday) {
          const cryptoBody = JSON.stringify({ ticker, span, mult, ...intraday, count: intraday.bars.length }), cryptoAge = span === "minute" ? 30 : 60;
          ctx.waitUntil(caches.default.put(cryptoKey, new Response(cryptoBody, { headers: { "Content-Type": "application/json", "Cache-Control": `public, max-age=${cryptoAge}` } })));
          return new Response(cryptoBody, { headers: { "Content-Type": "application/json", "Cache-Control": `public, max-age=${cryptoAge}`, "X-Cache": "MISS", "X-Source": intraday.source, ...corsHeaders() } });
        }
      }
      const polygonKey = env.POLYGON_KEY || ""   /* audit 2026-09-08 INST-06: secret only, no literal fallback */;
      const to = new Date();
      const from = new Date(to.getTime() - (tail ? 1 : days) * 86400000);
      const fmt = (d) => d.toISOString().slice(0, 10);
      const ttl = span === "minute" ? 60 : span === "hour" ? 120 : 300;
      const ohlcKey = new Request(`https://ohlc.cache/${massiveCacheSpace(env)}warehouse-v1/${ticker}/${mult}${span}/${tail ? 'tail2' : days}`, { method: "GET" });
      const oc = caches.default;
      let cached = await oc.match(ohlcKey);
      if (cached) {
        const body = await cached.text();
        return new Response(body, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } });
      }
      try {
        const aggUrl = `https://api.polygon.io/v2/aggs/ticker/${ticker}/range/${mult}/${span}/${fmt(from)}/${fmt(to)}?adjusted=true&sort=asc&limit=50000&apiKey=${polygonKey}`;
        const data = await massiveBars(aggUrl, { ticker, mult, span, from: fmt(from), to: fmt(to), tail }, env, { cf: { cacheTtl: ttl, cacheEverything: true } });   /* Massive, or FMP's bars when it refuses */
        const bars = (tail ? (data.results || []).slice(-2) : (data.results || [])).map(b => ({
          time: Math.floor(b.t / 1000), open: b.o, high: b.h, low: b.l, close: b.c, value: b.v,
        }));
        const out = JSON.stringify({ ticker, span, mult, bars, count: bars.length, source: tail ? "forming-session tail" : (data.stand_in ? "polygon stand-in: fmp (warehouse empty)" : data.older ? "polygon (warehouse empty) + " + data.older.source + " " + data.older.from + " to " + data.older.to : "polygon (warehouse empty)"), older: data.older   /* the chart reads volume only from a source it knows; the stand-in keeps the polygon path's handling and says what it is. 2026-12-16: older = FMP's bars put in front of a cut Massive answer (massive-standin.js olderFromFmp) */ });
        const finalResp = new Response(out, {
          headers: { "Content-Type": "application/json", "Cache-Control": `public, max-age=${ttl}`, "X-Cache": "MISS", ...corsHeaders() },
        });
        ctx.waitUntil(oc.put(ohlcKey, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": `public, max-age=${ttl}` } })));
        return finalResp;
      } catch (e) {
        return new Response(JSON.stringify({ error: "ohlc fetch failed", detail: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    // GET /fmp?ep=<allowlisted>&symbol=AAPL[&period=annual|quarter][&limit=N][&year=&quarter=]
    // Read-through for the symbol page; only the endpoints listed here, symbol validated, 6h edge cache.
    if (url.pathname === "/fmp") {
      const EPS = {
        "income-statement": 1, "balance-sheet-statement": 1, "cash-flow-statement": 1, "ratios": 1, "key-metrics": 1,
        "profile": 0, "etf/info": 0, "etf/holdings": 0, "etf/sector-weightings": 0, "etf/country-weightings": 0,
        "etf/asset-exposure": 0, "dividends": 0, "institutional-ownership/symbol-positions-summary": 2,
        "shares-float": 0, "grades-consensus": 0, "ratios-ttm": 0, "key-metrics-ttm": 0, "earnings": 0,
        "revenue-product-segmentation": 1, "revenue-geographic-segmentation": 1,
      };
      const ep = String(url.searchParams.get("ep") || "");
      const sym = String(url.searchParams.get("symbol") || "").trim().toUpperCase();
      if (!(ep in EPS)) return jsonResp({ error: "endpoint not allowed" }, 400);
      if (!/^[A-Z0-9.\-^]{1,15}$/.test(sym)) return jsonResp({ error: "invalid symbol" }, 400);
      const qs = new URLSearchParams({ symbol: sym });
      if (EPS[ep] === 1) {
        const per = url.searchParams.get("period") === "quarter" ? "quarter" : "annual";
        qs.set("period", per); qs.set("limit", String(Math.max(1, Math.min(40, Number(url.searchParams.get("limit")) || 10))));
      }
      if (EPS[ep] === 2) {
        const y = Number(url.searchParams.get("year")), q = Number(url.searchParams.get("quarter"));
        if (y >= 2000 && y <= 2100) qs.set("year", String(y));
        if (q >= 1 && q <= 4) qs.set("quarter", String(q));
      }
      if (ep === "earnings") qs.set("limit", "12");
      const ck = new Request("https://fmp.cache/" + ep + "?" + qs.toString(), { method: "GET" });
      const cache = caches.default;
      const hit = await cache.match(ck);
      if (hit) return new Response(await hit.text(), { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } });
      qs.set("apikey", env.FMP_KEY || "");
      let status = 502, text = "";
      try {
        const r = await fetch("https://financialmodelingprep.com/stable/" + ep + "?" + qs.toString(), { cf: { cacheTtl: 3600 } });
        status = r.status; text = await r.text();
      } catch (e) { return jsonResp({ error: "provider fetch failed", detail: String(e).slice(0, 120) }, 502); }
      let data = null; try { data = JSON.parse(text); } catch (_) {}
      if (status !== 200 || data === null) {
        const msg = (data && (data["Error Message"] || data.error || data.message)) || text.slice(0, 160);
        return jsonResp({ error: "provider " + status, detail: String(msg).replace(/apikey=[^&\s"]+/gi, "apikey=***").slice(0, 200), ep, symbol: sym }, status === 200 ? 502 : (status >= 400 && status < 500 ? 424 : 502));
      }
      const out = JSON.stringify({ ep, symbol: sym, source: "Financial Modeling Prep /stable/" + ep, fetched_at: new Date().toISOString(), data });
      ctx.waitUntil(cache.put(ck, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=21600" } })));
      return new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=3600", "X-Cache": "MISS", ...corsHeaders() } });
    }

    if (url.pathname === "/fundamentals") {
      // GET /fundamentals?ticker=AAPL → key quote + profile + ratios snapshot (FMP)
      const ticker = (url.searchParams.get("ticker") || "").trim().toUpperCase();
      if (!ticker || !/^[A-Z0-9.\-]{1,12}$/.test(ticker)) {
        return new Response(JSON.stringify({ error: "invalid ticker" }),
          { status: 400, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const fmpKey = env.FMP_KEY || "";   /* audit 2026-09-08 INST-06: Worker secret from SSM, no literal */
      const fKey = new Request(`https://fund.cache/v2/${ticker}`, { method: "GET" });
      const fc = caches.default;
      const hit = await fc.match(fKey);
      if (hit) { const b = await hit.text(); return new Response(b, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } }); }
      try {
        const [q, p, rm, km, est, pts] = await Promise.all([
          fetch(`https://financialmodelingprep.com/stable/quote?symbol=${ticker}&apikey=${fmpKey}`, { cf: { cacheTtl: 600 } }).then(r => r.ok ? r.json() : []),
          fetch(`https://financialmodelingprep.com/stable/profile?symbol=${ticker}&apikey=${fmpKey}`, { cf: { cacheTtl: 3600 } }).then(r => r.ok ? r.json() : []),
          fetch(`https://financialmodelingprep.com/stable/ratios-ttm?symbol=${ticker}&apikey=${fmpKey}`, { cf: { cacheTtl: 3600 } }).then(r => r.ok ? r.json() : []),
          fetch(`https://financialmodelingprep.com/stable/key-metrics-ttm?symbol=${ticker}&apikey=${fmpKey}`, { cf: { cacheTtl: 3600 } }).then(r => r.ok ? r.json() : []),
          fetch(`https://financialmodelingprep.com/stable/analyst-estimates?symbol=${ticker}&period=annual&limit=3&apikey=${fmpKey}`, { cf: { cacheTtl: 21600 } }).then(r => r.ok ? r.json() : []),
          fetch(`https://financialmodelingprep.com/stable/price-target-summary?symbol=${ticker}&apikey=${fmpKey}`, { cf: { cacheTtl: 21600 } }).then(r => r.ok ? r.json() : []),
        ]);
        const quote = Array.isArray(q) ? (q[0] || {}) : (q || {});
        const prof = Array.isArray(p) ? (p[0] || {}) : (p || {});
        const ratios = Array.isArray(rm) ? (rm[0] || {}) : (rm || {});
        const metrics = Array.isArray(km) ? (km[0] || {}) : (km || {});
        const pick = (...keys) => { for (const k of keys) { if (ratios[k] != null) return ratios[k]; if (metrics[k] != null) return metrics[k]; } return null; };
        const out = JSON.stringify({
          ticker,
          name: prof.companyName, sector: prof.sector, industry: prof.industry,
          exchange: prof.exchange || quote.exchange, ceo: prof.ceo, country: prof.country,
          description: (prof.description || "").slice(0, 400),
          price: quote.price, changesPct: quote.changePercentage || quote.changesPercentage,
          marketCap: quote.marketCap || prof.marketCap, volume: quote.volume, avgVolume: quote.avgVolume,
          pe: quote.pe || pick("priceToEarningsRatioTTM", "peRatioTTM"), eps: quote.eps,
          yearHigh: quote.yearHigh, yearLow: quote.yearLow,
          beta: prof.beta, dividendYield: pick("dividendYieldTTM", "dividendYielPercentageTTM", "dividendYieldPercentageTTM"),
          pb: pick("priceToBookRatioTTM", "pbRatioTTM"), ps: pick("priceToSalesRatioTTM", "priceSalesRatioTTM"),
          roe: pick("returnOnEquityTTM", "roeTTM", "returnOnEquity"), netMargin: pick("netProfitMarginTTM", "netProfitMargin"),
          debtToEquity: pick("debtToEquityRatioTTM", "debtEquityRatioTTM"),
          currentRatio: pick("currentRatioTTM"), grossMargin: pick("grossProfitMarginTTM"),
          opMargin: pick("operatingProfitMarginTTM"), fcfYield: pick("freeCashFlowYieldTTM"),
          peg: pick("priceToEarningsGrowthRatioTTM", "pegRatioTTM", "forwardPriceToEarningsGrowthRatioTTM"),
          evToEbitda: pick("enterpriseValueMultipleTTM", "evToEBITDATTM"), evToSales: pick("evToSalesTTM"),
          cusip: prof.cusip || null, isin: prof.isin || null, isEtf: !!prof.isEtf, isFund: !!prof.isFund,
          image: prof.image || null, website: prof.website || null, ipoDate: prof.ipoDate || null,
          lastDividend: prof.lastDividend != null ? prof.lastDividend : (prof.lastDiv != null ? prof.lastDiv : null),
          sharesOutstanding: quote.sharesOutstanding || null, employees: prof.fullTimeEmployees || null,
          estimates: (Array.isArray(est) ? est : []).slice(0, 3).map(e => ({
            year: (e.date || "").slice(0, 4), revenueAvg: e.revenueAvg || e.estimatedRevenueAvg,
            epsAvg: e.epsAvg || e.estimatedEpsAvg })),
          analystPT: (() => { const a = Array.isArray(pts) ? (pts[0] || {}) : (pts || {}); return {
            avg: a.lastMonthAvgPriceTarget || a.allTimeAvgPriceTarget, high: a.allTimeHighPriceTarget,
            low: a.allTimeLowPriceTarget, n: a.lastMonthCount || a.allTimeCount }; })(),
        });
        const fr = new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=600", "X-Cache": "MISS", ...corsHeaders() } });
        ctx.waitUntil(fc.put(fKey, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=600" } })));
        return fr;
      } catch (e) {
        return new Response(JSON.stringify({ error: "fundamentals fetch failed", detail: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    if (url.pathname === "/news") {
      // GET /news?ticker=AAPL → recent headlines via FMP (commercial-licensed)
      const ticker = (url.searchParams.get("ticker") || "").trim().toUpperCase();
      if (!ticker || !/^[A-Z0-9.\-]{1,12}$/.test(ticker)) {
        return new Response(JSON.stringify({ news: [] }),
          { headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      const fmpKey = env.FMP_KEY || "";   /* audit 2026-09-08 INST-06: Worker secret from SSM, no literal */
      const flow = url.searchParams.get("src") === "yahoo";   /* 2027-01-01: the news flow of a whole watchlist asks Yahoo's feed only, never FMP */
      const nKey = new Request(`https://news.cache/${flow ? "flow/" : ""}${ticker}`, { method: "GET" });
      const nc = caches.default;
      const hit = await nc.match(nKey);
      if (hit) { const b = await hit.text(); return new Response(b, { headers: { "Content-Type": "application/json", "X-Cache": "HIT", ...corsHeaders() } }); }
      try {
        const u = `https://financialmodelingprep.com/stable/news/stock?symbols=${ticker}&limit=20&apikey=${fmpKey}`;
        let rows = flow ? [] : await (await fetch(u, { cf: { cacheTtl: 600, cacheEverything: true } })).json();
        if (!Array.isArray(rows)) rows = [];
        if (!rows.length) rows = await yahooHeadlines(ticker);   /* 2027-01-01: FMP's allowance was used up, so Yahoo's feed stands in */
        const news = rows.slice(0, 20).map(n => ({
          title: n.title, site: n.publisher || n.site, date: n.publishedDate || n.date,
          url: n.url, text: (n.text || "").slice(0, 200), image: n.image || "",
        }));
        const out = JSON.stringify({ ticker, news });
        const fr = new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=600", "X-Cache": "MISS", ...corsHeaders() } });
        if (news.length) ctx.waitUntil(nc.put(nKey, new Response(out, { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=600" } })));
        return fr;
      } catch (e) {
        return new Response(JSON.stringify({ news: [], error: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    // ops 5116: symbol directory + series service (justhodl-symdir) behind the
    // justhodl domain. The browser never talks to *.lambda-url.on.aws directly
    // (ad-blockers / corporate proxies kill that host, see equity-research
    // fallback above). Endpoint is discovered from S3 so the worker can ship
    // before the function exists; SYMDIR_URL var overrides when set.
    //   /symsearch?q=   -> /search   (native-bounded edge cache, at most 120s)
    //   /browse?ds=&q=  -> /browse   (edge 300s)
    //   /series?id=     -> /series   (edge 900s; full-history observations)
    //   /quote?ids=     -> /quote    (edge 600s; watchlist last/prev/chg)
    if (url.pathname === "/symsearch" || url.pathname === "/browse" || url.pathname === "/explorer" ||
        url.pathname === "/series" || url.pathname === "/quote" || url.pathname === "/symdir-health") {
      const routeMap = { "/symsearch": "/search", "/browse": "/browse", "/explorer": "/explorer", "/series": "/series", "/quote": "/quote", "/symdir-health": "/health" };
      const ttlMap = { "/symsearch": 120, "/browse": 300, "/explorer": 300, "/series": 900, "/quote": 600, "/symdir-health": 30 };
      const isSearch = url.pathname === "/symsearch";
      const upath = routeMap[url.pathname];
      const ttl = ttlMap[url.pathname];
      let base = (env && env.SYMDIR_URL) ? String(env.SYMDIR_URL).replace(/\/+$/, "") : "";
      if (!base) {
        try {
          const ep = await fetch(`${BUCKET_BASE}/data/symdir/endpoint.json`, { cf: { cacheTtl: 300, cacheEverything: true } });
          if (ep.ok) base = String((await ep.json()).url || "").replace(/\/+$/, "");
        } catch (_) { /* fall through */ }
      }
      if (!base) {
        return new Response(JSON.stringify({ error: "symbol directory endpoint not published yet", rows: [], obs: [] }),
          { status: 503, headers: { "Content-Type": "application/json", ...(isSearch ? { "Cache-Control": "no-store" } : {}), ...corsHeaders() } });
      }
      const nocache = url.searchParams.get("nocache") === "1";
      const SYMDIR_VER = isSearch ? "resident-20261001" : "v5116a";
      const cacheKey = new Request(`${url.origin}/__symdir_${SYMDIR_VER}__${upath}?${url.searchParams.toString()}`, { method: "GET" });
      const cache = caches.default;
      let resp = nocache ? null : await cache.match(cacheKey);
      if (resp && isSearch && !searchCacheSeconds(resp, Date.now(), ttl)) resp = null;
      let status = "HIT";
      if (!resp) {
        status = "MISS";
        let up;
        const started = Date.now();
        try {
          up = await orSaved(await fetch(base + upath + url.search, { headers: { "User-Agent": "justhodl-data-proxy" } }), upath, url, BUCKET_BASE);   /* its saved answers while the engine is switched off (saved-copies.js) */
        } catch (e) {
          return new Response(JSON.stringify({ error: "symdir fetch failed", detail: String(e), rows: [], obs: [] }),
            { status: 502, headers: { "Content-Type": "application/json", ...(isSearch ? { "Cache-Control": "no-store" } : {}), ...corsHeaders() } });
        }
        const body = await up.arrayBuffer();
        resp = new Response(body, { status: up.status, headers: {
          "Content-Type": "application/json",
          "Cache-Control": isSearch ? "no-store" : `public, max-age=${Math.min(ttl, 60)}, s-maxage=${ttl}`,
          ...(isSearch ? { "X-Symdir-Cached-At": String(started), "X-Symdir-Cache-Until": String(nocache ? started : searchDeadline(up, started, ttl)) } : {}),
          "X-Symdir-Upstream": up.status === 200 ? "ok" : String(up.status),
          ...corsHeaders() } });
        const remaining = isSearch ? searchCacheSeconds(resp, Date.now(), ttl) : ttl;
        if (isSearch) resp.headers.set("Cache-Control", searchCacheControl(remaining));
        if (up.ok && !nocache && remaining > 0) ctx.waitUntil(cache.put(cacheKey, resp.clone()));
      }
      const h = new Headers(resp.headers);
      h.set("X-Edge-Cache", status);
      if (isSearch) {
        h.set("Cache-Control", searchCacheControl(searchCacheSeconds(resp, Date.now(), ttl)));
        h.delete("X-Symdir-Cached-At"); h.delete("X-Symdir-Cache-Until");
      }
      return new Response(resp.body, { status: resp.status, headers: h });
    }

    if (url.pathname === "/tv-search") {
      // GET /tv-search?text=AAPL → proxy TradingView symbol search (full universe)
      const text = (url.searchParams.get("text") || "").trim();
      const type = (url.searchParams.get("type") || "").trim();
      const exchange = (url.searchParams.get("exchange") || "").trim();
      if (!text) {
        return new Response(JSON.stringify({ symbols: [] }),
          { headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
      try {
        const tvUrl = `https://symbol-search.tradingview.com/symbol_search/?text=${encodeURIComponent(text)}&hl=1&lang=en&type=${encodeURIComponent(type)}&exchange=${encodeURIComponent(exchange)}&domain=production`;
        const tvResp = await fetch(tvUrl, {
          headers: {
            "Origin": "https://www.tradingview.com",
            "Referer": "https://www.tradingview.com/",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
          },
          cf: { cacheTtl: 300, cacheEverything: true },
        });
        const raw = await tvResp.json();
        const clean = (s) => String(s || "").replace(/<\/?[^>]+>/g, "");
        const arr = Array.isArray(raw) ? raw : (raw.symbols || []);
        const symbols = arr.slice(0, 30).map(s => ({
          symbol: clean(s.symbol),
          description: clean(s.description),
          type: s.type || "",
          exchange: s.exchange || s.exchange_name || "",
          currency: s.currency_code || "",
          full: (s.prefix || s.exchange) ? `${(s.prefix || s.exchange)}:${clean(s.symbol)}` : clean(s.symbol),
        }));
        return new Response(JSON.stringify({ symbols }),
          { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=300", ...corsHeaders() } });
      } catch (e) {
        return new Response(JSON.stringify({ symbols: [], error: String(e) }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } });
      }
    }

    // Everything below is the read-only S3 data proxy — GET/HEAD only.
    // (POST routes like /create-checkout, /stripe-webhook, /ask, /register-push
    // are all handled above this line.)
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("method not allowed", { status: 405, headers: corsHeaders() });
    }

    const safePath = publicObjectPath(url.pathname);
    if (safePath === null) {
      return new Response("invalid path", { status: 400, headers: corsHeaders() });
    }
    // Exact inspection is a read-only request for this object identity. It
    // cannot use legacy key aliases, old alias-populated cache entries or
    // trigger a cold research-generation request.
    const exactArtifact = url.searchParams.get("exact") === "1";
    // GitHub Pages does not interpret _redirects. The public research brief
    // has one root S3 object; this explicit alias never applies to exact reads.
    const cissAlias = !exactArtifact && safePath === "data/ciss.json";
    const crisisAlias = !exactArtifact && safePath === "data/defcon.json";
    const artifactKey = crisisAlias ? "data/crisis-composite.json" : cissAlias ? "data/ciss-stress.json" : !exactArtifact && safePath === "data/intelligence-report.json"
      ? "intelligence-report.json" : safePath;
    const researchBrief = artifactKey === "intelligence-report.json";
    const freshArtifact = exactArtifact || researchBrief || mutablePublication(safePath);

    // ops 4526: native cache-clear — no CLOUDFLARE_API_TOKEN needed, this
    // runs inside the Worker with direct caches.default access. Clears a
    // specific already-cached entry stuck under a stale TTL (the zone-wide
    // purge_cache REST endpoint 401s — token lacks that scope, confirmed
    // ops 3309/3338/4523 — this sidesteps it entirely). GET only, path
    // allowlisted to /data/ to prevent abuse as an open cache-buster.
    if (safePath === "__cache-clear" ) {
      const targets = (url.searchParams.get("paths") || "")
        .split(",").map(s => s.trim()).filter(Boolean);
      const cache = caches.default;
      const results = [];
      for (const tp of targets) {
        if (!tp.startsWith("data/")) { results.push({ path: tp, skipped: "not under data/" }); continue; }
        const key = new Request(`${url.origin}/${tp}`, { method: "GET" });
        const deleted = await cache.delete(key);
        results.push({ path: tp, deleted });
      }
      return jsonResp({ ok: true, results });
    }

    const reviewed = reviewedArtifact(safePath);
    if (reviewed) return serveReviewedArtifact(request, reviewed, BUCKET_BASE, corsHeaders());

    // ops 5053: forward Range. Tier-1 series blocks are read by asking
    // for a byte window of a large .jsonl -- without this the proxy
    // answers 200 with the WHOLE object and the entire point of the
    // block index (one ~400KB read instead of an 80MB download) is
    // lost. Ranged requests bypass the edge cache deliberately: a 206
    // must never populate, or be served from, the full-object entry.
    const rangeHdr = request.headers.get("Range");
    if (rangeHdr) {
      let rr;
      try {
        rr = await fetch(artifactUpstreamUrl(artifactKey), {
          headers: { "Range": rangeHdr,
                     "User-Agent": "justhodl-data-proxy" },
          ...(sanitizedArtifact(safePath) || freshArtifact ? { cache: 'no-store' } : { cf: { cacheEverything: false } })
        });
      } catch (e) {
        return new Response(
          JSON.stringify({ error: "range fetch failed",
                           detail: String(e), path: safePath }),
          { status: 502, headers: { "Content-Type": "application/json",
                                    ...corsHeaders() } });
      }
      const rh = new Headers(corsHeaders());
      for (const k of ["Content-Range", "Content-Length", "Content-Type",
                       "ETag", "Last-Modified"]) {
        const v = rr.headers.get(k);
        if (v) rh.set(k, v);
      }
      rh.set("Accept-Ranges", "bytes");
      rh.set("Access-Control-Expose-Headers",
             "Content-Range, Content-Length, Accept-Ranges");
      rh.set("Cache-Control", sanitizedArtifact(safePath) || freshArtifact ? "no-store" : "public, max-age=86400");
      if (researchBrief) rh.set("X-JH-Artifact-Key", artifactKey);
      rh.set("X-JH-Range", "passthrough");
      return new Response(rr.body, { status: rr.status, headers: rh });
    }

    // These feeds previously copied private note text. Do not let an edge
    // generation populated before the S3 scrub survive that scrub, even if
    // the account cannot perform a zone purge. Read the protected origin fresh.
    const ttl = sanitizedArtifact(safePath) || freshArtifact ? 0 : ttlFor(safePath);
    // ops 4528: version-keyed cache — bumping CACHE_VER orphans every
    // stale entry on EVERY Cloudflare PoP at once (per-colo caches meant
    // Khalid's PoP kept serving a pre-fix 6h entry while the runner's PoP
    // verified fresh; query-param busting is useless since we strip it).
    const CACHE_VER = "v20260909-private-containment";
    const cacheKey = new Request(`${url.origin}/__${CACHE_VER}${exactArtifact ? '-exact-v1' : ''}__/${safePath}`, { method: "GET" });
    const cache = caches.default;
    let response = ttl > 0 ? await cache.match(cacheKey) : null;
    let cacheStatus = "HIT";
    // ops 6551: revalidated edge copy (see REVALIDATE_MIN_BYTES). Only mutable publications; never exact reads,
    // the research brief or the retired aliases, and only for a request that came through the Cloudflare edge.
    const revalidate = !!request.cf && ttl === 0 && !exactArtifact && !researchBrief
      && !cissAlias && !crisisAlias && mutablePublication(safePath);
    const revKey = new Request(`${url.origin}/__${CACHE_VER}-rev-v1__/${safePath}`, { method: "GET" });
    let stale = null;
    if (revalidate) { try { stale = await cache.match(revKey); } catch (_) { stale = null; } }

    if (!response) {
      cacheStatus = "MISS";
      let upstreamUrl = artifactUpstreamUrl(artifactKey);
      let upstream;
      try {
        upstream = await fetchUpstream(upstreamUrl, ttl, stale ? storedValidators(stale) : null);
      } catch (e) {
        return new Response(
          JSON.stringify({ error: "upstream fetch failed", detail: String(e), path: safePath }),
          { status: 502, headers: { "Content-Type": "application/json", ...corsHeaders() } }
        );
      }

      // ops 6551: S3 confirmed the stored copy is the current object - reuse its bytes, no body crossed the wire.
      if (stale && upstream.status === 304) {
        const kept = new Headers(stale.headers);
        kept.set("Cache-Control", "no-store");
        kept.set("X-Edge-Cache", "REVALIDATED");
        kept.set("X-Edge-TTL", "0");
        return new Response(stale.body, { status: 200, headers: kept });
      }

      // Backward-compat fallback for callers using legacy paths.
      // S3 returns 403 (AccessDenied) — not 404 — for a missing key when
      // ListBucket is denied, so retry under /data/ on BOTH.
      if (!exactArtifact && !researchBrief && !upstream.ok && (upstream.status === 404 || upstream.status === 403) && !safePath.includes("/")) {
        const fallbackUrl = artifactUpstreamUrl(`data/${safePath}`);
        try {
          const fallback = await fetchUpstream(fallbackUrl, ttl);
          if (fallback.ok) { upstream = fallback; upstreamUrl = fallbackUrl; }
        } catch (_) { /* keep original status */ }
      }

      // Equity-research cold-ticker fallback: on an S3 miss for equity-research/<TICKER>.json,
      // generate the report by calling the research Lambda SERVER-SIDE (worker -> Lambda).
      // This keeps the browser on the justhodl.ai/Cloudflare domain only — the raw
      // *.lambda-url.on.aws domain is routinely blocked by ad-blockers / privacy extensions /
      // corporate firewalls, which surfaced as "Failed to fetch" for any non-pre-cached ticker.
      if (!upstream.ok && (upstream.status === 404 || upstream.status === 403) &&
          safePath.startsWith("equity-research/") && safePath.endsWith(".json")) {
        const tkr = safePath.slice("equity-research/".length, -5)
                            .toUpperCase().replace(/[^A-Z0-9.\-]/g, "");
        const noGen    = exactArtifact || url.searchParams.get("nogen") === "1";   // pure read, never re-trigger
        const asyncGen = url.searchParams.get("async") === "1";   // trigger: kick off in background, return 202
        if (tkr && !noGen) {
          const RESEARCH_LAMBDA = "https://6nkrwmk2ntjx54okqvtzokosb40whvfb.lambda-url.us-east-1.on.aws/";
          const genUrl = `${RESEARCH_LAMBDA}?ticker=${encodeURIComponent(tkr)}`;
          if (asyncGen) {
            // Trigger generation via the Lambda's kickoff mode: it does an AWS-native
            // Event self-invoke (guaranteed to run to completion and write S3 even during
            // the AI-synthesis outage) and returns 202 in ~1s. We await that fast call so
            // the Event invoke is definitely queued, then tell the browser to poll ?nogen=1.
            // (More reliable than ctx.waitUntil, which this plan cuts before a ~220s gen.)
            await fetch(`${genUrl}&kickoff=1`, { headers: { "User-Agent": "justhodl-data-proxy" } })
              .catch(() => {});
            return new Response(
              JSON.stringify({ status: "generating", ticker: tkr }),
              { status: 202, headers: { "Content-Type": "application/json", ...corsHeaders() } }
            );
          }
          try {
            const gen = await fetch(genUrl, { headers: { "User-Agent": "justhodl-data-proxy" } });
            if (gen.ok) { upstream = gen; upstreamUrl = `lambda:equity-research/${tkr}`; }
          } catch (_) { /* fall through to the not-ok error below */ }
        }
      }

      if (!upstream.ok) {
        return new Response(
          JSON.stringify({ error: "upstream not ok", status: upstream.status, path: safePath }),
          { status: upstream.status, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...corsHeaders() } }
        );
      }

      const upstreamCT = upstream.headers.get("Content-Type") || "application/json";
      const lastMod    = upstream.headers.get("Last-Modified");
      const etag       = upstream.headers.get("ETag");
      const body       = await upstream.arrayBuffer();

      const respHeaders = {
        "Content-Type":   upstreamCT,
        "Cache-Control":  ttl > 0 ? `public, max-age=${Math.min(ttl, 60)}, s-maxage=${ttl}` : "no-store",
        "X-Edge-TTL":     String(ttl),
        "X-Upstream":     upstreamUrl,
        ...(exactArtifact || researchBrief || cissAlias || crisisAlias ? { "X-JH-Artifact-Key": artifactKey } : {}),
        ...corsHeaders(),
      };
      if (lastMod) respHeaders["Last-Modified"] = lastMod;
      if (etag)    respHeaders["ETag"]          = etag;

      response = new Response(body, { status: 200, headers: respHeaders });
      if (ttl > 0) ctx.waitUntil(cache.put(cacheKey, response.clone()));
      else if (revalidate && (etag || lastMod) && body.byteLength >= REVALIDATE_MIN_BYTES && ctx && ctx.waitUntil) {
        // keep the bytes for the next request's conditional GET; the client still receives no-store
        const keep = new Headers(respHeaders);
        keep.set("Cache-Control", "public, max-age=86400");
        try { ctx.waitUntil(Promise.resolve(cache.put(revKey, new Response(body, { status: 200, headers: keep }))).catch(() => {})); } catch (_) { /* a failed store only costs the next 200 */ }
      }
    }

    const headers = new Headers(response.headers);
    headers.set("X-Edge-Cache", cacheStatus);
    return new Response(response.body, { status: response.status, headers });
  },
};
