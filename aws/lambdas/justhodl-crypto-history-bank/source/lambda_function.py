"""justhodl-crypto-history-bank 1.1.0 - DefiLlama and Deribit histories as named series.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. DefiLlama and
Deribit feed several crypto desks, but those engines keep only today's figures, so their provider pages had nothing to list.
This engine keeps their free public daily histories:

  DefiLlama (api.llama.fi, stablecoins.llama.fi; free, no key)
    total DeFi value locked (TVL) since 2018 and the TVL of the 40 largest chains
    TVL of the 30 largest protocols
    stablecoins: all USD-pegged supply, each peg type, and the 25 largest coins
    DEX volume, fees, revenue, options and perpetuals volume (daily totals)
    DEX volume on each blockchain (1.1.0, 2026-12-22): 24 hours, 7 and 30 days for the 120 busiest, daily history for the 40 largest
  Deribit (www.deribit.com public API; free, no key)
    DVOL implied volatility index for bitcoin and ether (and any other currency Deribit answers for), daily close, high, low

  FILES  data/warm/defillama/series.json.gz   every DefiLlama series (read by provider series as "defillama")
         data/warm/deribit/series.json.gz     every Deribit series (provider "deribit")
         data/crypto-history-bank.json        summary
         data/dex-by-chain.json               DEX volume by blockchain, with weekly history
         data/warm/crypto-history-bank/_state.json  lease, errors
  Each source is asked once per run; a source that fails keeps its last good series.
"""
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

ENGINE = "justhodl-crypto-history-bank"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BUDGET_S = int(os.environ.get("CHB_BUDGET_S", "800") or 800)
ROOT = "data/warm/crypto-history-bank/"
STATE = ROOT + "_state.json"
OUT = {"defillama": "data/warm/defillama/series.json.gz", "deribit": "data/warm/deribit/series.json.gz"}
SUMMARY = "data/crypto-history-bank.json"
DEX = "data/dex-by-chain.json"
UA = {"User-Agent": "JustHodl research crypto-history-bank/" + VERSION, "Accept": "application/json"}
LLAMA, STABLE, DERIBIT = "https://api.llama.fi", "https://stablecoins.llama.fi", "https://www.deribit.com/api/v2/public"
N_CHAINS, N_PROTOCOLS, N_STABLES = 40, 30, 25
N_DEX, N_DEX_HIST = 120, 40
DVOL_CCY = ("BTC", "ETH", "SOL", "XRP")
OVERVIEWS = (("dexs", "dailyVolume", "DEX trading volume"), ("fees", "dailyFees", "Fees paid by users"),
             ("fees", "dailyRevenue", "Protocol revenue"), ("options", "dailyNotionalVolume", "Options notional volume"),
             ("options", "dailyPremiumVolume", "Options premium volume"))
# DefiLlama's derivatives (perpetuals) overview is a paid endpoint since Dec 2026 (answers 402), so it is not read
_t0 = [time.time()]
_s3 = [None]


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def left():
    return BUDGET_S - (time.time() - _t0[0])


def now():
    return datetime.now(timezone.utc)


def jget(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def jput(key, obj):
    body = json.dumps(obj, separators=(",", ":"), default=str).encode()
    if key.endswith(".gz"):
        s3().put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6), ContentType="application/gzip", CacheControl="no-cache")
    else:
        s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="no-cache")


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                return json.loads(raw)
        except urllib.error.HTTPError as e:
            last = "%s answered %s" % (url.split("?")[0], e.code)
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # noqa: BLE001
            last = "%s: %s" % (url.split("?")[0], str(e)[:120])
        time.sleep(3 * (k + 1))
    raise RuntimeError(last or "no answer")


def day(v):
    """unix seconds or milliseconds (number or text) or an ISO date -> YYYY-MM-DD, or None."""
    try:
        if isinstance(v, str) and re.match(r"^\d{4}-\d{2}-\d{2}", v):
            return v[:10]
        x = float(v)
        if x > 1e11:
            x /= 1000.0
        if x < 946684800:                                    # before 2000: not a date this engine reads
            return None
        return datetime.fromtimestamp(x, timezone.utc).strftime("%Y-%m-%d")
    except Exception:  # noqa: BLE001
        return None


def obs_of(pairs):
    m = {}
    for d, v in pairs:
        d = day(d)
        if d is None or v is None:
            continue
        try:
            f = float(v)
        except Exception:  # noqa: BLE001
            continue
        if f != f:
            continue
        m[d] = f                                             # the last value of a day wins
    return [[d, m[d]] for d in sorted(m)]


def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", str(s or "").lower()).strip("-") or "x"


def sum_pegs(d):
    if isinstance(d, dict):
        vals = [float(v) for v in d.values() if isinstance(v, (int, float))]
        return sum(vals) if vals else None
    return d if isinstance(d, (int, float)) else None


def series(sid, name, unit, cat, cat_name, obs, freq="D"):
    return {"id": sid, "name": name, "unit": unit, "freq": freq, "cat": cat, "cat_name": cat_name, "obs": obs}


# ---------------------------------------------------------------- DefiLlama
def llama(fetch, errors):
    out = []

    def ask(url, what):
        if left() < 40:
            errors.append("%s: out of time" % what)
            return None
        try:
            return fetch(url)
        except Exception as e:  # noqa: BLE001
            errors.append("%s: %s" % (what, str(e)[:160]))
            return None

    tot = ask(LLAMA + "/v2/historicalChainTvl", "total TVL")
    if isinstance(tot, list):
        o = obs_of((r.get("date"), r.get("tvl")) for r in tot if isinstance(r, dict))
        if len(o) > 2:
            out.append(series("tvl.total", "Total value locked in DeFi, all chains", "US dollars", "tvl", "Value locked (TVL)", o))
    chains = ask(LLAMA + "/v2/chains", "chain list")
    if isinstance(chains, list):
        top = sorted((c for c in chains if isinstance(c, dict) and c.get("name") and isinstance(c.get("tvl"), (int, float))),
                     key=lambda c: -c["tvl"])[:N_CHAINS]
        for c in top:
            h = ask(LLAMA + "/v2/historicalChainTvl/" + urllib.parse.quote(c["name"]), "TVL of " + c["name"])
            o = obs_of((r.get("date"), r.get("tvl")) for r in (h or []) if isinstance(r, dict)) if isinstance(h, list) else []
            if len(o) > 2:
                out.append(series("tvl.chain." + slug(c["name"]), "Value locked on %s" % c["name"], "US dollars", "tvl-chains",
                                  "Value locked by chain", o))
    protos = ask(LLAMA + "/protocols", "protocol list")
    if isinstance(protos, list):
        top = sorted((p for p in protos if isinstance(p, dict) and p.get("slug") and isinstance(p.get("tvl"), (int, float))
                      and str(p.get("category") or "").upper() != "CEX"), key=lambda p: -p["tvl"])[:N_PROTOCOLS]
        for p in top:
            h = ask(LLAMA + "/protocol/" + urllib.parse.quote(p["slug"]), "TVL of " + p["slug"])
            rows = (h or {}).get("tvl") if isinstance(h, dict) else None
            o = obs_of((r.get("date"), r.get("totalLiquidityUSD")) for r in (rows or []) if isinstance(r, dict))
            if len(o) > 2:
                cat = p.get("category") or "Other"
                out.append(series("tvl.protocol." + slug(p["slug"]), "Value locked in %s (%s)" % (p.get("name") or p["slug"], cat), "US dollars",
                                  "tvl-protocols", "Value locked by protocol", o))
    allst = ask(STABLE + "/stablecoincharts/all", "stablecoin supply")
    if isinstance(allst, list):
        o = obs_of((r.get("date"), sum_pegs(r.get("totalCirculatingUSD"))) for r in allst if isinstance(r, dict))
        if len(o) > 2:
            out.append(series("stablecoins.total", "Stablecoin supply, all pegs, in US dollars", "US dollars", "stablecoins", "Stablecoins", o))
        pegs = sorted({k for r in allst if isinstance(r, dict) for k in (r.get("totalCirculatingUSD") or {})})
        for peg in pegs:
            o = obs_of((r.get("date"), (r.get("totalCirculatingUSD") or {}).get(peg)) for r in allst if isinstance(r, dict))
            if len(o) > 2:
                nice = peg.replace("pegged", "") or peg
                out.append(series("stablecoins.peg." + slug(nice), "Stablecoins pegged to %s, supply in US dollars" % nice, "US dollars",
                                  "stablecoins", "Stablecoins", o))
    lst = ask(STABLE + "/stablecoins?includePrices=false", "stablecoin list")
    assets = (lst or {}).get("peggedAssets") if isinstance(lst, dict) else None
    if isinstance(assets, list):
        top = sorted((a for a in assets if isinstance(a, dict) and a.get("id") is not None),
                     key=lambda a: -(sum_pegs(a.get("circulating")) or 0))[:N_STABLES]
        for a in top:
            h = ask(STABLE + "/stablecoincharts/all?stablecoin=%s" % urllib.parse.quote(str(a["id"])), "supply of " + str(a.get("symbol")))
            o = obs_of((r.get("date"), sum_pegs(r.get("totalCirculatingUSD"))) for r in (h or []) if isinstance(r, dict)) if isinstance(h, list) else []
            if len(o) > 2:
                out.append(series("stablecoins.coin." + slug(a.get("symbol") or a["id"]), "%s (%s) supply in US dollars" % (a.get("name"), a.get("symbol")),
                                  "US dollars", "stablecoin-coins", "Stablecoins by coin", o))
    for kind, dtype, label in OVERVIEWS:
        h = ask(LLAMA + "/overview/%s?excludeTotalDataChart=false&excludeTotalDataChartBreakdown=true&dataType=%s" % (kind, dtype), label)
        rows = (h or {}).get("totalDataChart") if isinstance(h, dict) else None
        o = obs_of((r[0], r[1]) for r in (rows or []) if isinstance(r, (list, tuple)) and len(r) >= 2)
        if len(o) > 2:
            out.append(series("activity.%s.%s" % (kind, slug(dtype)), label + ", all protocols, daily", "US dollars", "activity", "Volume, fees and revenue", o))
    return out


def dex_chains(fetch, errors):
    """DEX volume on each chain: (series for the 40 largest, table rows for the 120 busiest)."""
    from concurrent.futures import ThreadPoolExecutor
    q = "excludeTotalDataChart=%s&excludeTotalDataChartBreakdown=true&dataType=dailyVolume"
    try:
        names = (fetch(LLAMA + "/overview/dexs?" + q % "true") or {}).get("allChains") or []
    except Exception as e:  # noqa: BLE001
        errors.append("DEX chains: %s" % str(e)[:160])
        return [], []

    def one(c):
        if left() < 60:
            return None
        try:
            return c, fetch(LLAMA + "/overview/dexs/" + urllib.parse.quote(str(c)) + "?" + q % "false")
        except Exception as e:  # noqa: BLE001
            errors.append("DEX volume on %s: %s" % (c, str(e)[:80]))
            return None
    with ThreadPoolExecutor(4) as ex:                               # DefiLlama lists the busiest chains first
        got = [x for x in ex.map(one, names[:N_DEX]) if x and isinstance(x[1], dict)]
    rows = []
    for c, d in got:
        o = obs_of((r[0], r[1]) for r in d.get("totalDataChart") or [] if isinstance(r, (list, tuple)) and len(r) >= 2)
        if o and o[-1][0] == now().strftime("%Y-%m-%d"):
            o = o[:-1]                                              # today is not over
        if len(o) < 3:
            continue
        v = [x[1] for x in o]
        yr = sum(v[-395:-365]) if len(v) >= 395 else None
        m30 = sum(v[-30:])
        rows.append({"chain": c, "d1": v[-1], "d7": sum(v[-7:]), "d30": m30, "p30": sum(v[-60:-30]) if len(v) >= 60 else None, "y30": yr or None,
                     "date": o[-1][0], "from": o[0][0], "obs": o})
    rows.sort(key=lambda r: -r["d30"])
    out = [series("dex.chain." + slug(r["chain"]), "DEX trading volume on %s, daily" % r["chain"], "US dollars", "dex-chains", "DEX volume by chain", r["obs"])
           for r in rows[:N_DEX_HIST]]
    return out, rows


def dex_doc(rows):
    """The page's document: every chain's totals, and 7-day volume each Sunday for the 40 largest."""
    from datetime import date
    out = []
    for i, r in enumerate(rows):
        w = []
        if i < N_DEX_HIST:
            o = r["obs"]
            w = [[o[k][0], round(sum(x[1] for x in o[k - 6:k + 1]))] for k in range(6, len(o)) if date.fromisoformat(o[k][0]).weekday() == 6 or k == len(o) - 1]
        out.append(dict({k: (round(v) if isinstance(v, float) else v) for k, v in r.items() if k != "obs"}, w=w))
    return {"engine": ENGINE, "version": VERSION, "generated_at": now().isoformat(timespec="seconds"), "source": "DefiLlama", "link": "https://defillama.com/dexs/chains",
            "total30": round(sum(r["d30"] for r in rows)), "chains": out}


# ---------------------------------------------------------------- Deribit DVOL
def deribit(fetch, errors):
    out = []
    start_ms = int(datetime(2021, 3, 1, tzinfo=timezone.utc).timestamp() * 1000)
    end_all = int(time.time() * 1000)
    step = 700 * 86400000
    for ccy in DVOL_CCY:
        rows, t = [], start_ms
        while t < end_all and left() > 30:
            e = min(t + step, end_all)
            try:
                d = fetch("%s/get_volatility_index_data?currency=%s&start_timestamp=%d&end_timestamp=%d&resolution=1D" % (DERIBIT, ccy, t, e))
            except Exception as ex:  # noqa: BLE001
                if ccy in ("BTC", "ETH"):
                    errors.append("DVOL %s: %s" % (ccy, str(ex)[:160]))
                break
            data = ((d or {}).get("result") or {}).get("data") or []
            rows += [r for r in data if isinstance(r, (list, tuple)) and len(r) >= 5]
            t = e + 1
        if not rows:
            continue
        for i, what in ((4, "close"), (2, "daily high"), (3, "daily low")):
            o = obs_of((r[0], r[i]) for r in rows)
            if len(o) > 2:
                out.append(series("dvol.%s.%s" % (ccy.lower(), slug(what)), "Deribit %s implied volatility index (DVOL), %s" % (ccy, what),
                                  "Percent, annualized", "dvol", "Implied volatility (DVOL)", o))
    return out


SOURCES = {"defillama": (llama, "DefiLlama public API (api.llama.fi, stablecoins.llama.fi)", "https://defillama.com/docs/api"),
           "deribit": (deribit, "Deribit public API, DVOL volatility index", "https://docs.deribit.com/")}


def lambda_handler(event=None, context=None, fetch=None):
    event = event or {}
    _t0[0] = time.time()
    fetch = fetch or http_json
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 60
    jput(STATE, state)
    summary = {"engine": ENGINE, "version": VERSION, "generated_at": now().isoformat(timespec="seconds"), "sources": {}}
    only = event.get("sources") or list(SOURCES)
    for name in only:
        fn, src, link = SOURCES[name]
        errors = []
        try:
            got = fn(fetch, errors)
            if name == "defillama":
                more, rows = dex_chains(fetch, errors)
                got += more
                if len(rows) >= 10:
                    jput(DEX, dex_doc(rows))
        except Exception as e:  # noqa: BLE001
            got, errors = [], errors + ["%s" % str(e)[:200]]
        old = jget(OUT[name]) or {}
        old_ids = {s["id"] for s in old.get("series") or []}
        if got:
            keep = [s for s in old.get("series") or [] if s["id"] not in {x["id"] for x in got}] if errors else []   # a failed part keeps its last series
            doc = {"engine": ENGINE, "version": VERSION, "provider": name, "source": src, "link": link,
                   "generated_at": now().isoformat(timespec="seconds"), "series": got + keep}
            jput(OUT[name], doc)
        n = len(got) + (len([s for s in old.get("series") or [] if s["id"] not in {x["id"] for x in got}]) if errors else 0) if got else len(old_ids)
        summary["sources"][name] = {"series": n, "fresh": len(got), "errors": errors[:20], "source": src, "link": link}
    state.update(lease_until=0, updated_at=now().isoformat(timespec="seconds"), last=summary["sources"])
    jput(STATE, state)
    jput(SUMMARY, summary)
    return summary
