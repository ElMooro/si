"""justhodl-coinmetrics 1.0.0 - Coin Metrics community data: every free daily network and market measure for every coin
that has more than a trading volume figure, as named series for the data library (provider "coinmetrics").

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. The library had
only a few Coin Metrics files. Coin Metrics' community API answers without a key (ops 7680): catalog-v2/asset-metrics lists
3,637 assets and 32 free measures (active addresses, transactions, hash rate, fees, issuance, supply, market cap, MVRV,
exchange inflows and outflows, reference rates, price), daily, bitcoin from 2009-01-03, in one call per coin. The free
data is licensed CC BY-NC 4.0 (non-commercial use, credit Coin Metrics); JustHodl is personal and has no paid tiers.

  BANK    data/warm/coinmetrics/a/<asset>.json.gz  {"m": {metric: [[YYYY-MM-DD, value], ...]}, "at": ...} full history;
                                                   later runs ask only the last LOOKBACK days and merge
  SERIES  data/warm/coinmetrics/series.json.gz     index {"parts": [keys], ...}; each part series-<i>.json.gz holds
                                                   {"series": [...]} - read by provider series as "coinmetrics"
                                                   ids "<asset>.<Metric>", one category per coin
  SUMMARY data/coinmetrics.json                    coins, series, points, latest bitcoin figures
  STATE   data/warm/coinmetrics/_state.json        lease, catalogue counts

Coins with only Coin Metrics' exchange-reported trading volume (most of the 3,637) are counted and left out: one volume line
for a small token is not worth a page row. The selection is capped at POINT_CAP points, coins with the most measures first.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

ENGINE = "justhodl-coinmetrics"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BUDGET_S = int(os.environ.get("CM_BUDGET_S", "780") or 780)
ROOT = "data/warm/coinmetrics/"
BANK = ROOT + "a/%s.json.gz"
INDEX = ROOT + "series.json.gz"
PART = ROOT + "series-%d.json.gz"
STATE = ROOT + "_state.json"
SUMMARY = "data/coinmetrics.json"
API = "https://community-api.coinmetrics.io/v4/"
LINK = "https://coinmetrics.io/community-network-data/"
LICENSE = "CC BY-NC 4.0 (Coin Metrics community data)"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research coinmetrics/1.0)", "Accept": "application/json"}
WORKERS = 4
LOOKBACK = 10
POINT_CAP = int(os.environ.get("CM_POINT_CAP", "10000000") or 10000000)
PART_POINTS = 1500000
SKIP_METRICS = {"AssetCompletionTime", "AssetEODCompletionTime", "ReferenceRate"}   # timing stamps; ReferenceRate == ReferenceRateUSD
VOLUME = "volume_reported_spot_usd_1d"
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
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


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


def http_json(url, timeout=60, tries=4):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # noqa: BLE001
            last = str(e)[:120]
        time.sleep(3 * (k + 1))
    raise RuntimeError(last or "no answer")


def paged(fetch, url, cap=200):
    """All rows of a Coin Metrics answer, following next_page_url."""
    rows = []
    for _ in range(cap):
        j = fetch(url) or {}
        rows.extend(j.get("data") or [])
        url = j.get("next_page_url")
        if not url:
            break
    return rows


def num(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    if x != x or x in (float("inf"), float("-inf")):
        return None
    return float("%.10g" % x)


def daily_catalogue(rows):
    """catalog-v2/asset-metrics rows -> {asset: {metric: (min_day, max_day)}} for daily community measures."""
    out = {}
    for r in rows:
        a = r.get("asset")
        for m in r.get("metrics") or []:
            name = m.get("metric")
            if not a or not name or name in SKIP_METRICS:
                continue
            for f in m.get("frequencies") or []:
                if f.get("frequency") == "1d" and f.get("community", True):
                    out.setdefault(a, {})[name] = ((f.get("min_time") or "")[:10], (f.get("max_time") or "")[:10])
    return out


def days_between(a, b):
    try:
        return (datetime.strptime(b, "%Y-%m-%d") - datetime.strptime(a, "%Y-%m-%d")).days + 1
    except Exception:  # noqa: BLE001
        return 0


def select(cat, cap=POINT_CAP):
    """Coins with more than the volume figure, most measures first, until the point cap. -> (chosen, volume_only, over_cap)"""
    ranked = []
    vol_only = 0
    for a, ms in cat.items():
        real = [m for m in ms if m != VOLUME]
        if not real:
            vol_only += 1
            continue
        pts = sum(days_between(*ms[m]) for m in ms)
        span = max(days_between(*ms[m]) for m in ms)
        ranked.append((-len(real), -span, a, pts))
    ranked.sort()
    chosen, total, over = [], 0, 0
    for _n, _s, a, pts in ranked:
        if total + pts > cap:
            over += 1
            continue
        chosen.append(a)
        total += pts
    return chosen, vol_only, over


def fetch_asset(fetch, asset, metrics, start=None):
    q = {"assets": asset, "metrics": ",".join(sorted(metrics)), "frequency": "1d", "page_size": "10000",
         "ignore_unsupported_errors": "true", "ignore_forbidden_errors": "true"}
    if start:
        q["start_time"] = start
    rows = paged(fetch, API + "timeseries/asset-metrics?" + urllib.parse.urlencode(q))
    out = {}
    for r in rows:
        d = (r.get("time") or "")[:10]
        if not d:
            continue
        for m in metrics:
            v = num(r.get(m))
            if v is not None:
                out.setdefault(m, {})[d] = v
    return out


def merge(old, new):
    m = {k: dict(v) for k, v in (old or {}).items()}
    for k, dv in new.items():
        m.setdefault(k, {}).update(dv)
    return m


def to_lists(m):
    return {k: sorted([d, v] for d, v in dv.items()) for k, dv in m.items() if dv}


def from_lists(m):
    return {k: {d: v for d, v in obs} for k, obs in (m or {}).items()}


def unit_of(info, asset):
    u = (info.get("unit") or "").strip()
    if u.lower() in ("native units", "native unit", "native"):
        return asset.upper()
    return u or None


def lambda_handler(event=None, context=None, fetch=None):
    event = event or {}
    _t0[0] = time.time()
    fetch = fetch or http_json
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 60
    jput(STATE, state)

    cat = daily_catalogue(paged(fetch, API + "catalog-v2/asset-metrics?page_size=10000"))
    info = {r.get("metric"): r for r in paged(fetch, API + "catalog/asset-metrics") if r.get("metric")}
    names = {}
    try:
        for r in paged(fetch, API + "reference-data/assets?page_size=10000"):
            if r.get("asset"):
                names[r["asset"]] = r.get("full_name") or r.get("name")
    except Exception:  # noqa: BLE001
        pass
    chosen, vol_only, over = select(cat, int(event.get("point_cap") or POINT_CAP))
    filled = set(state.get("filled") or [])
    since = (datetime.now(timezone.utc) - timedelta(days=LOOKBACK)).strftime("%Y-%m-%d")
    todo = [a for a in chosen if a not in filled] + [a for a in chosen if a in filled]   # first fills first
    errors, done = {}, []

    def one(a):
        full = a not in filled or event.get("full")
        try:
            new = fetch_asset(fetch, a, list(cat[a]), None if full else since)
        except Exception as e:  # noqa: BLE001
            return a, False, str(e)[:120]
        old = None if full else from_lists((jget(BANK % a) or {}).get("m"))
        m = to_lists(merge(old, new))
        if not m:
            return a, False, "no figures"
        jput(BANK % a, {"asset": a, "at": now(), "m": m})
        return a, True, None

    i = 0
    while i < len(todo) and left() > 120:
        batch = todo[i:i + WORKERS * 4]
        i += len(batch)
        with ThreadPoolExecutor(WORKERS) as ex:
            for a, ok, err in ex.map(one, batch):
                if ok:
                    filled.add(a)
                    done.append(a)
                else:
                    errors[a] = err
    state["filled"] = sorted(filled)

    # assemble the series parts from the bank (every chosen coin that has been filled)
    parts, cur, cur_pts, total_pts, n_series, coins = [], [], 0, 0, 0, 0
    btc = {}

    def flush():
        if cur:
            key = PART % len(parts)
            jput(key, {"series": list(cur)})
            parts.append(key)
            cur.clear()

    for a in chosen:
        if a not in filled or left() < 30:
            continue
        doc = jget(BANK % a) or {}
        mm = doc.get("m") or {}
        if not mm:
            continue
        coins += 1
        nm = names.get(a) or a.upper()
        cname = "%s (%s)" % (nm, a.upper()) if nm.upper() != a.upper() else a.upper()
        for metric in sorted(mm):
            obs = mm[metric]
            if len(obs) < 2:
                continue
            mi = info.get(metric) or {}
            cur.append({"id": "%s.%s" % (a, metric), "name": "%s - %s" % (nm, mi.get("full_name") or metric),
                        "unit": unit_of(mi, a), "freq": "D", "cat": a, "cat_name": cname, "obs": obs})
            cur_pts += len(obs)
            total_pts += len(obs)
            n_series += 1
            if a == "btc":
                btc[metric] = obs[-1]
        if cur_pts >= PART_POINTS:
            flush()
            cur_pts = 0
    flush()
    index = {"engine": ENGINE, "version": VERSION, "provider": "coinmetrics", "generated_at": now(),
             "source": "Coin Metrics community API (community-api.coinmetrics.io)", "link": LINK, "license": LICENSE,
             "parts": parts, "coins": coins, "series": n_series, "points": total_pts,
             "metrics": {k: {"name": v.get("full_name"), "unit": v.get("unit"), "category": v.get("category"),
                             "description": (v.get("description") or "")[:400]} for k, v in info.items() if k not in SKIP_METRICS}}
    if parts:
        jput(INDEX, index)
    summary = {"engine": ENGINE, "version": VERSION, "generated_at": now(), "source": index["source"], "link": LINK,
               "license": LICENSE, "catalogue_assets": len(cat), "volume_only_left_out": vol_only, "over_point_cap": over,
               "chosen": len(chosen), "filled": len([a for a in chosen if a in filled]), "coins": coins,
               "series": n_series, "points": total_pts, "parts": len(parts), "fetched_this_run": len(done),
               "left": len([a for a in chosen if a not in filled]), "errors": dict(list(sorted(errors.items()))[:20]),
               "bitcoin_latest": {k: btc[k] for k in ("PriceUSD", "CapMrktCurUSD", "CapMVRVCur", "HashRate", "AdrActCnt") if k in btc}}
    jput(SUMMARY, summary)
    state.update(lease_until=0, updated_at=now(), last={k: summary[k] for k in ("chosen", "filled", "series", "points", "left")})
    jput(STATE, state)
    return summary
