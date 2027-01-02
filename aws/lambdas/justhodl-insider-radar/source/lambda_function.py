"""
justhodl-insider-radar v1.0 — Form-4 open-market buys, cluster + decline logic
==============================================================================
Finviz Module 4, desk-grade. Source ladder (every rung lands in DIAG):
  0. the FMP walker's banked insider-trading/latest feed, 35 days deep (v1.2.0, bank fusion 2026-10-26)
  1. FMP /stable insider endpoints (may be plan-gated — captured honestly)
  2. existing desk SEC briefs on S3 (probed)
  3. honest 'unavailable' brief
Signals computed when data flows:
  • latest open-market BUYS (P-type), officer-rank weighted
  • CLUSTERS: ≥2 distinct insiders, same ticker, ≤14 days
  • BUYS-AFTER-DECLINE: ticker −25%+ over 60d (from upside rings) + insider buy
    — the highest-value pattern; cluster∩decline logs to the closed loop.
"""

try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json, os, time, gzip, urllib.request
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import boto3
import insider_feed  # one Form 4 line counts once: the banked day files repeat lines
import insider_hygiene
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3 = boto3.client("s3", region_name="us-east-1")
DDB = boto3.resource("dynamodb", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/insider-radar.json"
UP_STATE = "data/_upside/state.json.gz"
FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
POLYGON_KEY = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))
VERSION = "1.4.0"
DIAG = []
RANK = (("CEO", 3.0), ("CHIEF EXECUTIVE", 3.0), ("CFO", 2.8), ("CHIEF FINANCIAL", 2.8),
         ("PRESIDENT", 2.4), ("COO", 2.2), ("CHAIR", 2.2), ("DIRECTOR", 1.8),
         ("10%", 1.5), ("OFFICER", 1.5))


def jget(url, timeout=35):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl Research admin@justhodl.ai"})
    return json.loads(urllib.request.urlopen(req, timeout=timeout).read())


def f(x):
    try:
        return float(x)
    except Exception:
        return None


_PX60 = {}
def poly_ret60(t):
    if t in _PX60:
        return _PX60[t]
    from datetime import date
    end = datetime.now(timezone.utc).date().isoformat()
    start = (datetime.now(timezone.utc) - timedelta(days=95)).date().isoformat()
    val = None
    try:
        u = (f"https://api.polygon.io/v2/aggs/ticker/{t}/range/1/day/{start}/{end}"
             f"?adjusted=true&sort=asc&limit=200&apiKey={POLYGON_KEY}")
        rows = [float(r["c"]) for r in (jget(u, timeout=15).get("results") or [])]
        if len(rows) > 40:
            base = rows[-61] if len(rows) > 61 else rows[0]
            val = round((rows[-1] / base - 1) * 100, 1)
    except Exception as e:
        DIAG.append(f"poly_ret60 {t}: {str(e)[:40]}")
    _PX60[t] = val
    return val


try:  # v1.2.0 (2026-10-26, bank fusion): the FMP walker banks the WHOLE insider-trading/latest feed per day since 2024
    import fmp_bank as _bank  # (data/warm/fmp/insider-trading-latest/<YYYY>/<date>.json.gz) - 30 days of it beat one live page of 1,000 rows
except Exception:  # noqa: BLE001
    _bank = None
FEED_FIELDS = ("symbol", "ticker", "companyCik", "reportingName", "reportingCik", "insiderName", "typeOfOwner", "title", "transactionType", "type",
               "transactionDate", "filingDate", "date", "securitiesTransacted", "shares", "price", "transactionPrice", "value", "securitiesOwned", "url", "link")
BANK_FEED_DAYS = int(os.environ.get("INSIDER_BANK_FEED_DAYS", "31"))   # the desk window is 30 days; v1.2.2 streams day by day
try:  # v1.2.1: the factor book's tape returns (ret_63d ~ 60 trading days) answer the decline join for every US-listed name
    import bank_enrich as _book  # in one matrix-index read per container; live Polygon is the last rung and is capped
except Exception:  # noqa: BLE001
    _book = None
LIVE_RET_CAP = int(os.environ.get("INSIDER_LIVE_RET_CAP", "40"))      # live Polygon 60-day reads per run, at most
LIVE_RET_BUDGET_S = float(os.environ.get("INSIDER_LIVE_RET_BUDGET_S", "60"))


def _trades(sym):
    """Does the price book know this ticker? (the feed keeps a company's old tickers: MNK, MNKKQ, MNKPF)"""
    try:
        return bool(_book is not None and _book.available() and _book.lookup(sym, ["ret_63d"]))
    except Exception:  # noqa: BLE001
        return False


def fetch_bank_feed(days=None, cutoff=None):
    """The banked insider feed for the last `days` calendar days, NORMALIZED day by day (newest first); only rows dated on
    or after `cutoff` (YYYY-MM-DD) are kept and each day's raw page is dropped before the next is read - the whole feed is
    ~3,000 Form-4 rows a day, and holding 35 raw days + a normalized copy saturated the 512 MB container (v1.2.1 timed out
    at 300 s).  ([] , 0) when the bank has none of them."""
    if _bank is None:
        return [], 0
    held, got, n_raw = [], 0, 0
    today = datetime.now(timezone.utc).date()
    for i in range(days or BANK_FEED_DAYS):
        day = (today - timedelta(days=i)).isoformat()
        try:
            page = _bank.walker("insider-trading-latest", day=day)
        except Exception:  # noqa: BLE001
            page = None
        if isinstance(page, list) and page:
            got += 1
            n_raw += len(page)
            for r in page:                                  # purchases and sales in the window, with only the fields the desk uses
                if not isinstance(r, dict) or str(r.get("transactionType") or r.get("type") or "")[:1].upper() not in ("P", "S"):
                    continue
                if cutoff is None or str(r.get("transactionDate") or r.get("filingDate") or r.get("date") or "")[:10] >= cutoff:
                    held.append({k: r[k] for k in FEED_FIELDS if k in r})
            del page
    lines = insider_feed.fold(held, _trades)
    rows = normalize(lines)
    if len(held) != len(lines):
        DIAG.append(f"bank/insider-trading-latest: {len(held) - len(lines)} of {len(held)} lines were repeats of a filing already read")
    if got:
        DIAG.append(f"bank/insider-trading-latest: {n_raw} rows over {got} banked days (of {days or BANK_FEED_DAYS}); {len(rows)} in the window")
    else:
        DIAG.append("bank/insider-trading-latest: no banked days")
    return rows, got


def fetch_fmp():
    rows = []
    for label, url in (
        ("fmp/search", f"https://financialmodelingprep.com/stable/insider-trading/search?page=0&limit=1000&apikey={FMP_KEY}"),
        ("fmp/latest", f"https://financialmodelingprep.com/stable/insider-trading/latest?page=0&limit=1000&apikey={FMP_KEY}"),
    ):
        try:
            j = jget(url)
            if isinstance(j, list) and j:
                DIAG.append(f"{label}: {len(j)} rows")
                rows = j
                break
            DIAG.append(f"{label}: empty/shape {str(j)[:60]}")
        except Exception as e:
            DIAG.append(f"{label}: {str(e)[:70]}")
    return rows


def fetch_s3_fallback():
    try:
        r = S3.list_objects_v2(Bucket=BUCKET, Prefix="data/sec-filings")
        keys = [o["Key"] for o in r.get("Contents", [])]
        DIAG.append(f"s3 sec-filings keys: {keys[:4]}")
        for k in keys:
            try:
                j = json.loads(S3.get_object(Bucket=BUCKET, Key=k)["Body"].read())
                for field in ("insider_trades", "insider", "form4", "trades"):
                    arr = j.get(field) if isinstance(j, dict) else None
                    if isinstance(arr, list) and arr:
                        DIAG.append(f"s3 {k}.{field}: {len(arr)} rows")
                        return arr
            except Exception:
                continue
    except Exception as e:
        DIAG.append(f"s3 fallback: {str(e)[:60]}")
    return []


def normalize(raw):
    out = []
    for r in raw:
        tick = r.get("symbol") or r.get("ticker")
        typ = str(r.get("transactionType") or r.get("type") or "")
        d = str(r.get("transactionDate") or r.get("filingDate") or r.get("date") or "")[:10]
        if not tick or not d:
            continue
        sh = f(r.get("securitiesTransacted") or r.get("shares"))
        px = f(r.get("price") or r.get("transactionPrice"))
        val = f(r.get("value")) or ((sh or 0) * (px or 0) or None)
        out.append({"ticker": str(tick).upper(), "date": d,
                     "insider": (r.get("reportingName") or r.get("insiderName") or "?")[:40],
                     "title": (r.get("typeOfOwner") or r.get("title") or "")[:50],
                     "type": typ, "shares": sh, "price": px, "value": val})
    return out


def believable(buys, refs):
    """(rows whose price the tape can carry, rows set aside with the reason). A price five times off the tape is a filing
    typed in pesos or with a slipped decimal point: 15.9 million shares "at $203" of a $0.15 stock led the list at $3.2bn."""
    kept, aside, _ = insider_hygiene.screen([{**b, "insider_name": b.get("insider"), "txn_date": b.get("date")} for b in buys], refs)
    aside = [{**a, "insider": a.get("insider_name"), "date": a.get("txn_date")} for a in aside]
    good = []
    for r in kept:
        far = r.get("tape_ratio")
        if r.get("price_check") == "off_tape" and far and (far >= 5 or far <= 0.2):
            aside.append({**r, "reason": "the price in the filing is %s the market price" % insider_hygiene._times(far)})
        else:
            good.append(r)
    return good, aside


def weight(title):
    t = (title or "").upper()
    for k, w in RANK:
        if k in t:
            return w
    return 1.0


def ps_ttm_map(tickers, cap=25):
    """Per-ticker P/S TTM for small lists (clusters/decline buys): the factor book first (FMP ratios-ttm-bulk banked after the
    close, one matrix read), the live FMP ratios-ttm endpoint only for the names the book lacks (v1.2.1)."""
    out = {}
    want = list(dict.fromkeys(tickers))[:cap]
    if _book is not None and _book.available():
        for t in want:
            row = _book.lookup(t, ["ps"])
            v = (row or {}).get("ps")
            if isinstance(v, (int, float)) and v > 0:
                out[t] = round(float(v), 2)
        if out:
            DIAG.append("ps_ttm: %d/%d from the factor book" % (len(out), len(want)))
    for t in want:
        if t in out:
            continue
        try:
            j = jget(f"https://financialmodelingprep.com/stable/ratios-ttm?symbol={t}"
                      f"&apikey={FMP_KEY}", timeout=10)
            if isinstance(j, list) and j:
                for k in ("priceToSalesRatioTTM", "priceToSalesTTM", "priceToSalesRatio"):
                    v = j[0].get(k)
                    if isinstance(v, (int, float)) and v > 0:
                        out[t] = round(v, 2)
                        break
        except Exception:
            pass
        time.sleep(0.08)
    DIAG.append(f"ps_ttm: {len(out)}/{min(len(set(tickers)), cap)} fetched")
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    DIAG.clear()
    cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).date().isoformat()
    rows, bank_days = fetch_bank_feed(cutoff=cutoff)          # already normalized + windowed (v1.2.2)
    source = "fmp-walker bank (%d days)" % bank_days if rows else None
    if not rows:
        raw = fetch_fmp()
        source = "fmp" if raw else None
        if not raw:
            raw = fetch_s3_fallback()
            source = "s3_sec_briefs" if raw else "unavailable"
        rows = normalize(insider_feed.fold(raw, _trades))
    buys = [r for r in rows if r["date"] >= cutoff and r["type"].upper().startswith("P")]
    aside = []
    if _book is not None and _book.available():
        refs = {t: _book.lookup(t, list(insider_hygiene.REF_FIELDS)) for t in {b["ticker"] for b in buys}}
        buys, aside = believable(buys, {t: r for t, r in refs.items() if r})
        DIAG.append("prices the tape can't carry: %d of %d rows set aside" % (len(aside), len(aside) + len(buys)))
    sells_n = sum(1 for r in rows if r["date"] >= cutoff and r["type"].upper().startswith("S"))
    for b in buys:
        b["w"] = weight(b["title"])
        b["score"] = round((b["w"] * ( (b["value"] or 0) ** 0.5 )) / 100, 1)
    buys.sort(key=lambda x: -(x["value"] or 0))

    # rings for decline join + baseline px
    rings = {}
    try:
        up = json.loads(gzip.decompress(S3.get_object(Bucket=BUCKET, Key=UP_STATE)["Body"].read()))
        rings = up.get("rings") or {}
        DIAG.append(f"rings: {len(rings)}")
    except Exception as e:
        DIAG.append(f"rings: {str(e)[:50]}")

    # 60-day return per ticker, computed once: universe rings -> factor book (Polygon tape, bank close) -> live Polygon
    # (capped: the first light of v1.2.0 spent 300 s on one live call per insider ticker and timed out three times).
    book_ok = _book is not None and _book.available()
    ret_cache, ret_basis, live_n, t_live0 = {}, {"rings": 0, "factor_book": 0, "polygon_live": 0, "none": 0}, [0], time.time()

    def ret60(t):
        if t in ret_cache:
            return ret_cache[t]
        val, basis = None, "none"
        r = rings.get(t)
        if r and len(r) > 61 and r[-61]:
            val, basis = round((r[-1] / r[-61] - 1) * 100, 1), "rings"
        elif book_ok:
            row = _book.lookup(t, ["ret_63d"])
            if row and row.get("ret_63d") is not None:
                try:
                    val, basis = round(float(row["ret_63d"]), 1), "factor_book"     # the book's ret_* are already percent
                except (TypeError, ValueError):
                    val = None
        if val is None and live_n[0] < LIVE_RET_CAP and (time.time() - t_live0) < LIVE_RET_BUDGET_S:
            live_n[0] += 1
            val = poly_ret60(t)
            basis = "polygon_live" if val is not None else "none"
        ret_basis[basis] += 1
        ret_cache[t] = val
        return val

    # clusters: ≥2 distinct insiders / ticker / ≤14d span
    byt = {}
    for b in buys:
        byt.setdefault(b["ticker"], []).append(b)
    clusters = []
    for t, arr in byt.items():
        names = {a["insider"] for a in arr}
        if len(names) < 2:
            continue
        ds = sorted(a["date"] for a in arr)
        span = (datetime.strptime(ds[-1], "%Y-%m-%d") - datetime.strptime(ds[0], "%Y-%m-%d")).days
        if span > 14:
            continue
        tv = sum(a["value"] or 0 for a in arr)
        clusters.append({"ticker": t, "n_insiders": len(names), "n_buys": len(arr),
                          "total_value": round(tv), "span_days": span,
                          "first": ds[0], "last": ds[-1],
                          "max_rank_w": max(a["w"] for a in arr),
                          "ret_60d_pct": ret60(t),
                          "names": sorted(names)[:4]})
    clusters.sort(key=lambda c: -(c["total_value"] or 0))
    decline_buys = sorted([b | {"ret_60d_pct": ret60(b["ticker"])} for b in buys
                            if (ret60(b["ticker"]) or 0) <= -25],
                           key=lambda x: x["ret_60d_pct"])[:25]
    decline_clusters = [c for c in clusters if (c["ret_60d_pct"] or 0) <= -25]
    DIAG.append("ret60 basis: %s (live cap %d, book %s)" % (ret_basis, LIVE_RET_CAP, "as_of %s" % _book.as_of() if book_ok else "unavailable"))

    # P/S context: cheap + insiders buying = the strongest version of the signal
    psm = ps_ttm_map([c["ticker"] for c in clusters[:20]]
                      + [b["ticker"] for b in decline_buys])
    for c in clusters:
        c["ps_ttm"] = psm.get(c["ticker"])
    for b in decline_buys:
        b["ps_ttm"] = psm.get(b["ticker"])

    # closed-loop: log strongest cluster-after-decline
    logged = []
    try:
        if decline_clusters:
            c = decline_clusters[0]
            r = rings.get(c["ticker"]) or []
            if r:
                tbl = DDB.Table("justhodl-signals")
                today = datetime.now(timezone.utc).date().isoformat()
                sid = f"insider_cluster_decline#{c['ticker']}#{today}"
                conf = min(0.7, 0.55 + 0.05 * (c["n_insiders"] - 2))
                tbl.put_item(Item={
                    "signal_id": sid, "signal_type": "insider_cluster_decline",
                    "predicted_direction": "UP", "confidence": Decimal(str(round(conf, 2))),
                    "baseline_price": Decimal(str(round(r[-1], 4))),
                    "measure_against": "ticker", "ticker": c["ticker"], "benchmark": "SPY",
                    "horizon_days_primary": 63, "check_windows": [21, 63],
                    "status": "pending", "logged_epoch": int(time.time()),
                    "ttl": int(time.time()) + 150 * 86400,
                    "rationale": (f"{c['n_insiders']} insiders bought ${c['total_value']:,.0f} "
                                   f"within {c['span_days']}d after {c['ret_60d_pct']}% 60d decline"
                                   + (f", P/S {c.get('ps_ttm')}" if c.get('ps_ttm') else "")),
                }, ConditionExpression="attribute_not_exists(signal_id)")
                logged.append(sid)
    except Exception as e:
        if "ConditionalCheckFailed" not in str(e):
            DIAG.append(f"loop: {str(e)[:60]}")

    # ── Finviz insider overlay: broad insider buy/sell breadth + cross-source confirm ──
    fv_buys, fv_sells, fv_confirm = [], [], []
    try:
        _sig = json.loads(S3.get_object(Bucket=BUCKET, Key="data/finviz-signals.json")["Body"].read()).get("signals", {})
        fv_buys = [{"ticker": x.get("ticker"), "sector": x.get("sector"),
                    "price": x.get("price"), "perf_m": x.get("perf_m")}
                   for x in (_sig.get("insider_buys") or []) if x.get("ticker")][:60]
        fv_sells = [{"ticker": x.get("ticker"), "sector": x.get("sector"),
                     "price": x.get("price"), "perf_m": x.get("perf_m")}
                    for x in (_sig.get("insider_sales") or []) if x.get("ticker")][:60]
        _desk = {(b.get("ticker") or b.get("symbol")) for b in buys}
        _fv = {x["ticker"] for x in fv_buys}
        fv_confirm = sorted(t for t in (_desk & _fv) if t)
        DIAG.append("finviz insider overlay: %d buys, %d sells, %d confirmed both sources" % (len(fv_buys), len(fv_sells), len(fv_confirm)))
    except Exception as _e:
        DIAG.append("finviz insider overlay fail: " + str(_e)[:60])

    out = {"engine": "insider-radar", "version": VERSION,
           "ret_60d_basis": ret_basis, "book_as_of": (_book.as_of() if book_ok else None),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "source_used": source, "n_raw": len(rows),
            "window_days": 30, "n_buys": len(buys), "n_sells": sells_n,
            "latest_buys": buys[:40],
            "set_aside": [{k: a.get(k) for k in ("ticker", "date", "insider", "shares", "price", "value", "tape_price", "reason")} for a in aside[:40]],
            "clusters": clusters[:20],
            "finviz_buys": fv_buys, "finviz_sells": fv_sells, "finviz_buy_confirm": fv_confirm,
            "decline_buys": decline_buys,
            "decline_clusters": decline_clusters[:10],
            "logged": logged, "diagnostics": list(DIAG),
            "methodology": ("Form-4 open-market purchases (P-type), 30d window. Clusters = "
                             "≥2 distinct insiders ≤14d. Decline join = ticker −25%+ over 60 "
                             "sessions from the desk's own close-rings, then the factor book's tape returns (bank close) for every other US-listed name, then a capped live Polygon 60d read. Officer rank weights "
                             "CEO 3.0 → director 1.8. Cluster∩decline logs to the graded "
                             "closed loop (insider_cluster_decline, 63d horizon). "
                             "Research, not advice.")}
    clean = json.loads(json.dumps(out, default=str), parse_constant=lambda c: None)
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(clean).encode(),
                  ContentType="application/json", CacheControl="public, max-age=1800")
    print(f"[insider] src={source} buys={len(buys)} clusters={len(clusters)} "
          f"decline_clusters={len(decline_clusters)} {round(time.time()-t0,1)}s")
    return {"statusCode": 200, "body": json.dumps({"src": source, "buys": len(buys),
                                                     "clusters": len(clusters)})}
