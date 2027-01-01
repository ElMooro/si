"""justhodl-etf-universe - every US-listed fund: its flows, its holdings, and which funds hold each stock.

Reads the warehouse only (no provider is asked):
  * justhodl-etf-bank's ledgers: the issuers' own shares outstanding and NAV, and FMP's shares for every fund
  * ETF Global's daily flow files and fund profiles in the Polygon bank (kept as history when Massive ends)
  * justhodl-etf-assets' ledger: the issuers' own net assets as FMP carries them - a fund's series when ETF Global's
    has stopped and no issuer file covers the fund
  * FMP's whole-universe ETF holdings file in the FMP bank, and the issuers' own holdings in the ETF bank
  * FMP's profile file: names, prices, market value

Publishes:
  data/etf-universe.json                headline: by asset class, category, issuer, region; boards; look-through
  data/etf-universe/funds.json          one row per fund (the whole table)
  data/etf-universe/stocks.json         one row per stock: funds holding it, share of the company, look-through flow
  data/etf-universe/f/<FUND>.json       a fund: daily flows, shares, NAV, holdings, what changed since last published
  data/etf-universe/s/<TICKER>.json     a stock: the funds that hold it

No published document carries a CUSIP or an ISIN. Events: {} | {"dry_run": true} | {"profiles": true} (re-read them)
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import csv
import gzip
import hashlib
import heapq
import io
import json
import os
import re
import time

import boto3
from botocore.config import Config

import eu_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/etf-universe"
HEAD_KEY = OUT + ".json"
FUNDS_KEY = OUT + "/funds.json"
STOCKS_KEY = OUT + "/stocks.json"
WARM = "data/warm/etf-universe/"
STATE_KEY = WARM + "_state/state.json.gz"
PROFILES_KEY = WARM + "profiles.json.gz"
ETFG_FLOWS = "data/warm/polygon-bank/etf-global-fund-flows-by-date/"
ETFG_PROFILES = "data/warm/polygon-bank/etf-global-profiles/"
LEDGER = "data/warm/etf-bank/ledger/%s.json.gz"
COPIES = "data/warm/etf-assets/ledger.json.gz"     # justhodl-etf-assets: the issuers' own net assets as FMP carries them
ISSUER_HOLDINGS = "data/warm/etf-bank/holdings/"
MORE_HOLDINGS = "data/warm/etf-issuers/holdings/"   # justhodl-etf-issuers: State Street, Vanguard, First Trust, Global X, ARK, KraneShares, ProShares, VanEck, YieldMax, Innovator
FMP_HOLDINGS = "data/warm/fmp-bank/etf-holder-bulk/"
ISSUERS = ("ishares", "ssga", "invesco", "proshares", "direxion")
PROFILE_DAYS = 7
PROFILE_FIELDS = ("issuer", "description", "inception_date", "product_type", "asset_class", "category", "focus", "development_class", "region", "leverage_style",
                  "management_classification", "net_expenses", "aum", "effective_date")
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
BOARD = 60
MIN_AUM = 1e8                 # a fund is ranked by share of its assets from $100 million up

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=48))
    return _S3


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(key, default=None):
    try:
        body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                         # noqa: BLE001
        return default
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def pack(doc, gz=False):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    basis = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return (gzip.compress(body, 6) if gz else body), hashlib.sha1(basis).hexdigest()[:14]


def put(key, body, cache="max-age=300"):
    extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)


def listing(prefix):
    out, token = [], None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = s3().list_objects_v2(**kw)
        out += [(o["Key"], o["Size"], o["LastModified"]) for o in resp.get("Contents", [])]
        token = resp.get("NextContinuationToken")
        if not token:
            return out


def r0(x):
    return None if x is None else int(round(x))


def safe(t):
    return re.sub(r"[^A-Z0-9.\-]", "_", str(t).upper())[:24]


# ------------------------------------------------------------------------------------------------------------ inputs
def reference():
    """({ticker: name, price, cap, shares_out, etf, us}, date) from FMP's profile file - every US listing."""
    import fmp_bank
    meta = {}
    for p in fmp_bank.snapshot("profile") or []:
        if str(p.get("exchange") or "").upper() not in US:
            continue
        t = str(p.get("symbol") or "").upper()
        price, cap = B.num(p.get("price")) or 0.0, B.num(p.get("marketCap")) or 0.0
        if t:
            meta[t] = {"name": str(p.get("companyName") or "")[:90], "price": price or None, "cap": cap or None, "shares_out": (cap / price) if price > 0 and cap > 0 else None,
                       "etf": p.get("isEtf") in (True, "true", "True"), "sector": p.get("sector") or None, "industry": p.get("industry") or None,
                       "trading": p.get("isActivelyTrading") not in (False, "false", "False", 0)}
    return meta, str(getattr(fmp_bank, "as_of", lambda: None)() or "")[:10]


def profiles(force, log):
    """{ticker: ETF Global's newest profile row}; re-read from the Polygon bank once a week (thousands of small files)."""
    doc = get_json(PROFILES_KEY) or {}
    built = str(doc.get("built_at") or "")
    fresh = built and (datetime.now(timezone.utc) - datetime.fromisoformat(built)).days < PROFILE_DAYS
    if doc.get("funds") and fresh and not force:
        return doc["funds"], built, False
    keys = [k for k, _s, _m in listing(ETFG_PROFILES) if k.endswith(".json.gz")]
    if len(keys) < 1000:                                                # the bank's folder is not there (or was emptied): keep what is on file
        return doc.get("funds") or {}, built, False

    def newest(key):
        rows = get_json(key)
        rows = rows if isinstance(rows, list) else ((rows or {}).get("results") or [])
        rows = [r for r in rows if isinstance(r, dict) and r.get("composite_ticker")]
        if not rows:
            return None
        r = max(rows, key=lambda x: str(x.get("effective_date") or ""))
        return str(r["composite_ticker"]).upper(), {k: r.get(k) for k in PROFILE_FIELDS}
    t0 = time.time()
    with ThreadPoolExecutor(32) as ex:
        got = dict(x for x in ex.map(newest, keys) if x)
    log.append("profiles re-read: %d funds from %d files (%.0f s)" % (len(got), len(keys), time.time() - t0))
    if len(got) < 1000:
        return doc.get("funds") or {}, built, False
    return got, now_iso(), True


def etfg_rows(log):
    """{ticker: [rows]} from the newest daily flow files of ETF Global in the Polygon bank."""
    keys = sorted(k for k, _s, _m in listing(ETFG_FLOWS) if k.endswith(".json.gz"))[-4:]
    out, n = {}, 0
    for k in keys:
        rows = get_json(k) or []
        rows = rows if isinstance(rows, list) else (rows.get("results") or [])
        for r in rows:
            t = r.get("composite_ticker")
            if t:
                out.setdefault(str(t).upper(), []).append(r)
                n += 1
    log.append("ETF Global daily files: %s, %d rows, %d funds" % (", ".join(k.split("/")[-1] for k in keys), n, len(out)))
    return out, [k.split("/")[-1] for k in keys]


def fmp_holdings(funds, log):
    """{fund: ([(ticker, name, weight, shares, value)], as of)} from FMP's whole-universe holdings file, US funds only."""
    resp = s3().list_objects_v2(Bucket=S3_BUCKET, Prefix=FMP_HOLDINGS, Delimiter="/")
    parts = sorted(p["Prefix"] for p in resp.get("CommonPrefixes", []) if "/part-" in p["Prefix"])
    out, asof, n, t0 = {}, {}, 0, time.time()
    for part in parts:
        try:
            obj = s3().get_object(Bucket=S3_BUCKET, Key=part + "latest.csv.gz")
        except Exception:                     # noqa: BLE001
            continue
        rd = csv.reader(io.TextIOWrapper(gzip.GzipFile(fileobj=obj["Body"]), encoding="utf-8", errors="replace", newline=""))
        head = next(rd, None)
        if not head or head[:5] != ["symbol", "name", "sharesNumber", "asset", "weightPercentage"]:
            log.append("%s: columns differ, not read" % part)
            continue
        iv, iu = head.index("marketValue"), head.index("lastUpdated")
        for rec in rd:
            if len(rec) <= iu or rec[0] not in funds:
                continue
            out.setdefault(rec[0], []).append((B.ticker_of(rec[3]), B.no_ids(rec[1])[:70], B.num(rec[4]), B.num(rec[2]), B.num(rec[iv])))
            if rec[iu] > asof.get(rec[0], ""):
                asof[rec[0]] = rec[iu][:10]
            n += 1
    log.append("FMP holdings file: %d parts, %d rows of %d US funds (%.0f s)" % (len(parts), n, len(out), time.time() - t0))
    return {f: (rows, asof.get(f)) for f, rows in out.items()}


def issuer_holdings(log):
    """{fund: the issuer's own holdings} from the two banks that keep them; where both hold a fund, the newer publication."""
    out, counts = {}, {}
    for prefix in (ISSUER_HOLDINGS, MORE_HOLDINGS):
        keys = [k for k, _s, _m in listing(prefix) if k.endswith(".json.gz")]
        with ThreadPoolExecutor(32) as ex:
            docs = [d for d in ex.map(get_json, keys) if d and d.get("fund") and d.get("rows")]
        counts[prefix.split("/")[2]] = len(docs)
        for d in docs:
            if d["fund"] not in out or str(d.get("as_of") or "") > str(out[d["fund"]].get("as_of") or ""):
                out[d["fund"]] = d
    log.append("issuers' own holdings in the banks: %s; %d funds" % (counts, len(out)))
    return out


# ------------------------------------------------------------------------------------------------------------- build
def build(event, log, generated):
    meta, fmp_day = reference()
    prof, prof_built, prof_new = profiles(bool(event.get("profiles")), log)
    eg, eg_files = etfg_rows(log)
    ledgers, ledger_at = {}, {}
    for src in ISSUERS + ("fmp",):
        doc = get_json(LEDGER % src) or {}
        ledgers[src], ledger_at[src] = {}, doc.get("updated_at")
        for t, f in (doc.get("funds") or {}).items():                   # one fund, one ticker: the longer record stands when a catalogue wrote it two ways
            ct = B.clean_ticker(t)
            if ct and len(f.get("rows") or []) >= len((ledgers[src].get(ct) or {}).get("rows") or []):
                ledgers[src][ct] = f
    copy_doc = get_json(COPIES) or {}
    copies = {}
    for t, f in (copy_doc.get("funds") or {}).items():
        ct = B.clean_ticker(t)
        if ct and len(f.get("rows") or []) >= len(copies.get(ct) or []):
            copies[ct] = f.get("rows") or []
    ledger_at["copy"] = copy_doc.get("updated_at")
    log.append("the issuers' net assets at FMP (justhodl-etf-assets): %d funds, written %s" % (len(copies), ledger_at["copy"]))
    known = dict((get_json(STATE_KEY) or {}).get("copy_same") or {})      # {fund: [what ETF Global said of its copied figure, the day]} - kept for when ETF Global is gone
    not_own, said = [], Counter()
    issuer_of = B.issuer_of

    named = set(eg) | set(prof)                                         # ETF Global lists exchange-traded funds only
    every = named | {t for src in ISSUERS for t in ledgers[src]} | {t for t, m in meta.items() if m["etf"]}
    # an issuer's catalogue may list its mutual funds beside its ETFs, and FMP keeps the old ticker of a mutual fund that became an ETF:
    # a share class that ETF Global does not list is not an exchange-traded fund
    classes = {t for t in every if B.share_class(t)} - named
    tickers = every - classes
    both, noted = {}, {}
    newest = []
    copy_told = Counter()
    for t in tickers:
        iss = {}
        for src in ISSUERS:
            f = ledgers[src].get(t)
            if f and f.get("rows"):
                iss.update(B.series_issuer(f["rows"]))
        e_s, e_n = B.repair(B.series_etfg(eg.get(t) or []))
        i_s, i_n = B.repair(iss)
        if copies.get(t):
            # is the copied figure the listed fund's own, or a whole fund's (every share class)?
            reads, verdict = B.copy_same(copies[t][0], e_s, (meta.get(t) or {}).get("cap"), (known.get(t) or [None])[0])
            if verdict is not None:
                known[t] = [verdict, copies[t][0][0]]
            said["ETF Global, now" if verdict is not None else "remembered" if t in known else "an older figure or FMP's market value"] += 1
            if not reads:
                not_own.append((copies[t][0][3], t))
                del copies[t]
        sound = B.copy_sound(copies.get(t))                                 # None: too few days to tell - not a series yet
        copy_told[sound] += 1
        c_s, c_n = B.repair(B.series_copy(copies.get(t))) if sound else ({}, [])
        if not B.tag(prof.get(t), (meta.get(t) or {}).get("name"), None)["lev"]:        # a leveraged fund's shares do swing; a heartbeat trade is an unleveraged fund's
            e_s, e_n = B.round_trips(e_s, e_n)
            i_s, i_n = B.round_trips(i_s, i_n)
            c_s, c_n = B.round_trips(c_s, c_n)
        if e_s or i_s or c_s:
            both[t] = (e_s, i_s, c_s)
            noted[t] = {"etfg": e_n, "issuer": i_n, "copy": c_n}
            newest.append(max(max(e_s) if e_s else "", max(i_s) if i_s else "", max(c_s) if c_s else ""))
    market_day = B.market_day_of(newest)
    if not market_day:
        return {"error": "no fund has a dated flow in the warehouse"}
    series, notes = {}, {}
    for t, (e_s, i_s, c_s) in both.items():
        s, src = B.choose(e_s, i_s, market_day, c_s)
        if s:
            series[t] = s
            notes[t] = [n for n in noted[t][src] if n[0] in s][-8:]
    n_both = sum(1 for e_s, i_s, _c in both.values() if e_s and i_s)
    log.append("the issuers' net assets at FMP as a series: sound %d funds, an old figure beside a new NAV %d, too few days to tell %d" % (copy_told[True], copy_told[False], copy_told[None]))
    not_own.sort(reverse=True)
    log.append("the issuers' net assets at FMP, whose fund: told by %s; not the listed fund's own (a whole fund's, every share class) and not read: %d funds, $%.1fbn; the largest ($m) %s" % (
        dict(said), len(not_own), sum(a for a, _t in not_own) / 1e9, [(t, round(a / 1e6)) for a, t in not_own[:14]]))
    del both

    funds = []
    by_source = Counter()
    not_trading = 0
    for t in sorted(tickers):
        m = meta.get(t) or {}
        tg = B.tag(prof.get(t), m.get("name"), issuer_of(m.get("name")))
        s = series.get(t)
        rd = B.read(s, market_day) if s else None
        if rd is None:
            first = next((ledgers[src][t]["rows"][0] for src in ISSUERS if t in ledgers[src] and ledgers[src][t].get("rows")), None)
            if first:                                                   # the issuer's first day on file: assets known, no flow yet
                rd = {"as_of": first[0], "shares": first[2], "nav": first[1], "aum": first[3], "source": "issuer", "days": 1, "current": B.days_between(first[0], market_day) <= B.STALE_DAYS,
                      "w1": None, "w5": None, "w20": None, "w60": None, "w126": None, "w252": None, "run": 0, "sources": {"issuer": 1}}
            elif m and not m.get("trading"):
                # only FMP's file knows it, and FMP says it does not trade: a matured note, a closed fund, a ticker that was changed.
                # Its market value there is not a fund's assets (a note of a bank can carry the bank's).
                not_trading += 1
                continue
            elif copies.get(t):                                         # the issuer's net assets at FMP, one day of them: assets known, no flow yet
                c = copies[t][0]
                rd = {"as_of": c[0], "shares": c[2], "nav": c[1], "aum": c[3], "source": "copy", "days": 1, "current": B.days_between(c[0], market_day) <= B.STALE_DAYS,
                      "w1": None, "w5": None, "w20": None, "w60": None, "w126": None, "w252": None, "run": 0, "sources": {"copy": 1}}
            else:
                rd = B.estimate((ledgers["fmp"].get(t) or {}).get("rows") or [], market_day)
        if rd is None:
            if not (m.get("cap") and m.get("price")):
                continue
            rd = {"as_of": fmp_day, "shares": m["cap"] / m["price"], "nav": m["price"], "aum": m["cap"], "source": "fmp", "days": 1, "current": True,
                  "w1": None, "w5": None, "w20": None, "w60": None, "w126": None, "w252": None, "run": 0, "sources": {"fmp": 1}}
        aum = rd.get("aum")
        row = {"t": t, **tg, "aum": r0(aum), "nav": rd.get("nav"), "shares": r0(rd.get("shares")), "as_of": rd.get("as_of"), "src": rd.get("source"), "current": bool(rd.get("current")),
               "w1": r0(rd.get("w1")), "w5": r0(rd.get("w5")), "w20": r0(rd.get("w20")), "w60": r0(rd.get("w60")), "w126": r0(rd.get("w126")), "w252": r0(rd.get("w252")), "run": rd.get("run") or 0, "days": rd.get("days"),
               "p5": B.share_of(rd.get("w5"), aum), "p20": B.share_of(rd.get("w20"), aum), "note": B.brief(notes.get(t), market_day)}
        funds.append(row)
        by_source[row["src"]] += 1
    log.append("funds read: %d (%s); newest day %s" % (len(funds), dict(by_source), market_day))

    # ------------------------------------------------------------------------------------------------- holdings
    us_funds = {f["t"] for f in funds}
    hold = fmp_holdings(us_funds, log)
    own = issuer_holdings(log)
    flow_of = {f["t"]: f for f in funds}
    stocks = {}
    blobs = {}
    n_hold = Counter()
    from_holdings = 0
    namesakes, odd = Counter(), []
    fmp_off, fmp_mv, fmp_eg = Counter(), Counter(), []
    whole_fund = {}                                       # {fund: the ETF's part of a whole fund's published portfolio}
    cls_tot = {}                                          # what funds hold by what a line is: [dollars, funds, flow x share for 1 / 5 / 20 days]

    def h_src_of(d):
        return d.get("source") or "issuer"
    for f in funds:
        t = f["t"]
        d = own.get(t)
        muni = bool(re.search(r"muni", " ".join(str(f.get(k) or "") for k in ("cat", "focus", "name")), re.I))
        if d:
            part = B.share_class_part(d, f["aum"])                       # Vanguard's file is the whole fund: the ETF's own part of each line
            scaled = (lambda v: v * part if v is not None else None) if part < 1.0 else (lambda v: v)
            rows = [{"t": B.ticker_of(x.get("t")), "n": B.no_ids(x.get("n"))[:70], "w": x.get("w"), "q": scaled(x.get("q")), "mv": scaled(x.get("mv")), "px": x.get("px")} for x in d["rows"]]
            if part < 1.0:
                whole_fund[t] = round(part, 4)
            is_us = B.us_by_price if d.get("place") == "price" else B.us_line      # a file that gives no exchange is told by currency and price
            for r, x in zip(rows, d["rows"]):                           # is the line the US-listed security its ticker names, or a namesake abroad, a bond, a currency
                a = r["t"]
                r["us"] = bool(a and a in meta and is_us(x, meta[a].get("price")))
                r["c"] = B.line_class(x, r["us"], bool(r["us"] and meta[a].get("etf")), muni)
                if a and a in meta and not r["us"]:
                    namesakes[h_src_of(d)] += 1
                    odd.append((r.get("mv") or 0.0, t, a, str(r.get("n"))[:40], x.get("cls"), x.get("exch") or x.get("loc")))
            prev = d.get("prev")
            if prev and prev.get("q") and part < 1.0:
                prev = dict(prev, q={k: [v[0] * part if v and v[0] is not None else None] + list(v[1:]) for k, v in prev["q"].items()})
            h_asof, h_src, chg = d.get("as_of"), d.get("source"), B.changes(rows, prev)
            h_prev = {"as_of": prev.get("as_of"), "q": {k: v[0] for k, v in prev["q"].items() if v and v[0] is not None}} if prev and prev.get("q") else None
        elif t in hold:
            rows = [{"t": a, "n": n, "w": w, "q": q, "mv": mv} for a, n, w, q, mv in hold[t][0]]
            for r in rows:                                              # FMP's file says nothing of a line but its worth: a bond's par beside the issuer's ticker is told by that
                a = r["t"]
                if a and a in meta and r.get("q") and r.get("mv") and meta[a].get("price"):
                    ratio = (r["mv"] / r["q"]) / meta[a]["price"] if r["q"] > 0 and r["mv"] > 0 else None
                    if ratio is not None and not 0.5 <= ratio <= 2.0:
                        band = "under 0.02" if ratio < 0.02 else "0.02 to 0.2" if ratio < 0.2 else "0.2 to 0.5" if ratio < 0.5 else "2 to 5" if ratio < 5 else "5 to 50" if ratio < 50 else "over 50"
                        fmp_off[band] += 1
                        fmp_mv[band] += r["mv"]
                        fmp_eg.append((r["mv"], band, t, a, str(r.get("n"))[:30], round(ratio, 4)))
                    if B.par_line(r, meta[a]["price"]):
                        r["us"] = False
                        namesakes["FMP holdings file"] += 1
                us = bool(a and a in meta and r.get("us", True))
                r["c"] = B.line_class(r, us, bool(us and meta[a].get("etf")), muni)
            h_asof, h_src, chg, h_prev = hold[t][1], "FMP holdings file", None, None
        else:
            rows, h_asof, h_src, chg, h_prev = [], None, None, None, None
        n_hold[h_src or "none"] += 1
        f["n_hold"] = len(rows)
        worth = B.held_assets(f["aum"], rows) if f["src"] == "fmp" else None
        if worth:
            # an estimated fund whose whole holdings are worth a fraction of FMP's market value for it: the holdings are the fund
            f.update({"aum": r0(worth), "shares": r0(worth / f["nav"]) if f.get("nav") else None, "w5": None, "w20": None, "w60": None, "w126": None, "w252": None, "p5": None, "p20": None,
                      "note": "assets are what its holdings are worth; FMP's market value for it is not its own"})
            from_holdings += 1
        look = not f["lev"] and f["current"]
        flows = (f["w1"], f["w5"], f["w20"], f.get("w60"), f.get("w126"), f.get("w252")) if look else None
        mix = B.class_dollars(rows, f["aum"])
        whole = sum(v for v in mix.values() if v > 0)
        shares_by_class = sorted(((c, round(100.0 * v / whole, 2)) for c, v in mix.items() if whole and v / whole >= 0.0005), key=lambda kv: -kv[1])
        if f["current"] and whole:
            for c, v in mix.items():
                agg = cls_tot.setdefault(c, [0.0, 0, 0.0, 0.0, 0.0])
                agg[0] += v
                agg[1] += 1 if v / whole >= 0.01 else 0
                if flows and v > 0:
                    for i in range(3):
                        agg[2 + i] += (flows[i] or 0.0) * v / whole
        for x in rows:
            a = x["t"]
            if a and a in meta and a != t and x.get("us", True):
                stocks.setdefault(a, B.Holders()).add(t, x["q"], x["w"], x["mv"], flows)
        s = series.get(t) or {}
        days = sorted(s)[-B.KEEP_DAYS:]
        doc = {"schema": "etf-universe-fund.v1", "generated_at": generated, **{k: f[k] for k in f if k != "n_hold"},
               "series_columns": ["date", "flow_usd", "shares", "nav", "source"], "series": [[d_] + [r0(s[d_][0]), r0(s[d_][1]), s[d_][2], s[d_][3]] for d_ in days],
               "notes": notes.get(t) or [],
               "holdings": {"as_of": h_asof, "source": h_src, "n": len(rows), "columns": ["ticker", "name", "weight_pct", "shares", "value_usd"], "rows": B.top_rows(rows)},
               "mix_columns": ["what the lines are", "share_pct"], "mix": shares_by_class,
               "changes": chg}
        blobs["%s/f/%s.json" % (OUT, safe(t))] = pack(doc)
        if rows:                                          # every line, for justhodl-etf-holdings (sectors, overlap, what changed): no identifier, as published
            blobs[WARM + "holdings/%s.json.gz" % safe(t)] = pack({"schema": "etf-universe-lines.v1", "t": t, "as_of": h_asof, "source": h_src,
                                                                  "columns": ["ticker", "name", "weight_pct", "shares", "value_usd", "class", "us", "key"],
                                                                  "rows": B.all_rows(rows), "prev": h_prev}, gz=True)
    del hold

    stock_rows = []
    for a, h in stocks.items():
        m = meta[a]
        so = m.get("shares_out")
        pct = round(100.0 * h.shares / so, 2) if so and 0 < h.shares <= so else None                # more than every share: a stale file somewhere, not a reading
        row = {"t": a, "n": m["name"], "sec": m.get("sector"), "ind": m.get("industry"), "etf": m["etf"], "funds": h.n, "sh": r0(h.shares), "val": r0(h.mv), "out": pct,
               "lt1": r0(h.lt[0]), "lt5": r0(h.lt[1]), "lt20": r0(h.lt[2]), "cap": r0(m.get("cap")),
               "lt5_bp": round(1e4 * h.lt[1] / m["cap"], 2) if m.get("cap") else None}
        stock_rows.append(row)
        top = sorted(h.top, reverse=True)
        blobs["%s/s/%s.json" % (OUT, safe(a))] = pack({"schema": "etf-universe-stock.v1", "generated_at": generated, "ticker": a, "name": m["name"], "n_funds": h.n,
            "etf_shares": r0(h.shares), "etf_value_usd": r0(h.mv), "pct_of_shares_out": pct,
            "flow_columns": ["1d", "1w", "1m", "1q", "6m", "1y"], "flows_usd": [r0(v) for v in h.lt],     # the holding funds' net creations x their weight here
            "columns": ["fund", "name", "issuer", "shares", "weight_pct", "value_usd", "fund_flow_5d_usd", "fund_aum_usd"],
            "funds": [[fd, flow_of[fd]["name"], flow_of[fd]["issuer"], r0(sh), w, r0(mv), flow_of[fd]["w5"], flow_of[fd]["aum"]] for mv, fd, sh, w in top]})
    log.append("holdings: %s; %d securities held by at least one fund" % (dict(n_hold), len(stock_rows)))
    log.append("files that are a whole fund's portfolio, scaled to the ETF's own share class: %d funds; the largest %s" % (
        len(whole_fund), [(t_, whole_fund[t_]) for t_ in sorted(whole_fund, key=lambda t_: -(flow_of[t_]["aum"] or 0))[:8]]))
    log.append("lines that carry a US ticker and are not that security: %s; the largest %s" % (dict(namesakes), [(f_, a_, n_, c_, e_) for _mv, f_, a_, n_, c_, e_ in heapq.nlargest(40, odd)]))
    log.append("lines of FMP's file worth a unit far from the stock's price (only those under a fifth are set aside): %s; dollars %s; the largest of each %s" % (
        dict(fmp_off), {k: round(v / 1e9, 2) for k, v in fmp_mv.items()},
        {b: [(f_, a_, n_, x_) for _mv, _b, f_, a_, n_, x_ in heapq.nlargest(7, [e for e in fmp_eg if e[1] == b])] for b in fmp_off}))
    classes = [{"name": c, "val": r0(cls_tot[c][0]), "funds": cls_tot[c][1], "lt1": r0(cls_tot[c][2]), "lt5": r0(cls_tot[c][3]), "lt20": r0(cls_tot[c][4])} for c in B.LINE_CLASSES if c in cls_tot]
    log.append("what funds hold, by what a line is: %s" % [(c["name"], round((c["val"] or 0) / 1e9), c["funds"], round((c["lt5"] or 0) / 1e9, 2)) for c in classes])
    return {"funds": funds, "classes": classes, "stocks": stock_rows, "blobs": blobs, "market_day": market_day, "by_source": dict(by_source), "holdings_by_source": dict(n_hold), "whole_funds": len(whole_fund), "from_holdings": from_holdings, "namesakes": dict(namesakes),
            "copy_same": known, "both_sources": n_both, "splits": sum(1 for v in notes.values() for n in v if "split" in n[1]), "set_aside": sum(1 for v in notes.values() for n in v if "set aside" in n[1]),
            "round_trips": sum(1 for v in notes.values() for n in v if "heartbeat" in n[1]), "share_classes": len(classes), "not_trading": not_trading,
            "inputs": {"etf_global_files": eg_files, "profiles_built_at": prof_built, "profiles": len(prof), "ledgers_updated_at": ledger_at, "fmp_profile_date": fmp_day},
            "profiles": (prof, prof_built) if prof_new else None}


def headline(res, generated):
    funds, stocks = res["funds"], res["stocks"]
    cur = [f for f in funds if f["current"]]
    big = lambda f: (f["aum"] or 0) >= MIN_AUM                           # noqa: E731
    # the look-through boards are of stocks: a money fund that funds sweep their cash into carries a share class's ticker
    plain = [s for s in stocks if not s["etf"] and (s["funds"] or 0) >= 5 and not B.share_class(s["t"])]
    aum_by = Counter()
    for f in cur:
        aum_by[f["src"]] += f["aum"] or 0
    tot = {k: sum(f[k] or 0 for f in cur) for k in ("aum", "w1", "w5", "w20")}
    return {"engine": "justhodl-etf-universe", "version": B.VERSION, "schema": B.SCHEMA, "generated_at": generated, "as_of": res["market_day"],
            "note": "A fund's flow is the shares it created or redeemed times its NAV, from the issuer's own figures where the issuer publishes them every day, else from "
                    "ETF Global's daily file while it is current, else from the issuer's own net assets as FMP carries them (over a NAV given to the cent: a day's flow "
                    "smaller than that rounding is held until it shows), else estimated from FMP's shares (which lag by days and give no one-day figure). "
                    "Flows of funds that hold other funds are not netted. "
                    "Share splits are taken out; shares created and redeemed again within days (a heartbeat trade) count only for what stayed. "
                    "A flow's share of assets is held against the fund's assets before or after it, whichever is larger. "
                    "The day shown is the newest day a tenth of the funds have reached; each fund's row carries its own day. "
                    "A mutual fund's share class (a five-letter ticker ending in X) that ETF Global does not list is left out. "
                    "A ticker that only FMP's file knows and that FMP says no longer trades (a matured note, a closed fund, an old ticker) is left out. "
                    "Where an estimated fund's whole holdings are worth less than a third of FMP's market value for it, the holdings are its assets. "
                    "Look-through is each unleveraged fund's flow times its weight in the stock: what the fund must buy or sell to stay in proportion. "
                    "A fund's line counts for a US stock only when it is that stock: not a foreign company with the same ticker at home, a bond of the company or a currency.",
            "totals": {"funds": len(funds), "current": len(cur), **tot, "in5": sum(1 for f in cur if (f["w5"] or 0) > 0), "out5": sum(1 for f in cur if (f["w5"] or 0) < 0)},
            "sources": {"funds": res["by_source"], "aum_usd": {k: r0(v) for k, v in aum_by.items()}, "holdings": res["holdings_by_source"],
                        "funds_in_both_issuer_and_etf_global": res["both_sources"], "splits_taken_out": res["splits"], "days_set_aside": res["set_aside"], "round_trips_netted": res["round_trips"],
                        "mutual_fund_share_classes_left_out": res["share_classes"], "not_trading_left_out": res["not_trading"], "assets_taken_from_holdings": res["from_holdings"], "whole_fund_files_scaled_to_the_etf": res["whole_funds"], "lines_not_the_us_security": res["namesakes"], "us_exchanges": sorted(B.US_EXCHANGES),
                        "inputs": res["inputs"]},
            "by": {"asset_class": B.grouped(funds, "cls"), "category": B.grouped([{**f, "cc": "%s / %s" % (f["cls"], f["cat"]) if f["cls"] and f["cat"] else None} for f in funds], "cc"),
                   "focus": B.grouped(funds, "focus")[:60], "issuer": B.grouped(funds, "issuer")[:60], "region": B.grouped(funds, "region"), "leverage": B.grouped(funds, "lev"),
                   "management": B.grouped(funds, "active")},
            "boards": {"in1": B.board(funds, "w1", BOARD), "out1": B.board(funds, "w1", BOARD, reverse=False), "in5": B.board(funds, "w5", BOARD), "out5": B.board(funds, "w5", BOARD, reverse=False),
                       "in20": B.board(funds, "w20", BOARD), "out20": B.board(funds, "w20", BOARD, reverse=False),
                       "in5_pct": B.board(funds, "p5", BOARD, keep=big), "out5_pct": B.board(funds, "p5", BOARD, reverse=False, keep=big),
                       "runs_in": B.board(funds, "run", 40, keep=big), "runs_out": B.board(funds, "run", 40, reverse=False, keep=big),
                       "largest": B.board(funds, "aum", BOARD)},
            "lookthrough": {"bought": sorted(plain, key=lambda s: -(s["lt5"] or 0))[:BOARD], "sold": sorted(plain, key=lambda s: (s["lt5"] or 0))[:BOARD],
                            "bought_bp": sorted((s for s in plain if (s["cap"] or 0) >= 2e9 and s["lt5_bp"] is not None), key=lambda s: -s["lt5_bp"])[:BOARD],
                            "sold_bp": sorted((s for s in plain if (s["cap"] or 0) >= 2e9 and s["lt5_bp"] is not None), key=lambda s: s["lt5_bp"])[:BOARD],
                            "most_owned": sorted((s for s in plain if s["out"] is not None and (s["cap"] or 0) >= 1e9), key=lambda s: -s["out"])[:BOARD],
                            "classes": res["classes"]},
            "files": {"funds": OUT + "/funds.json", "stocks": OUT + "/stocks.json", "fund": OUT + "/f/<FUND>.json", "stock": OUT + "/s/<TICKER>.json"}}


def columnar(rows, cols):
    return {"columns": cols, "rows": [[r.get(c) for c in cols] for r in rows]}


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    log = []
    generated = now_iso()
    res = build(event, log, generated)
    if res.get("error"):
        return {"ok": False, "reason": res["error"], "notes": log}
    writes = dict(res["blobs"])
    fcols = ["t", "name", "issuer", "cls", "cat", "focus", "region", "lev", "active", "aum", "nav", "shares", "as_of", "src", "current", "w1", "w5", "w20", "w60", "p5", "p20", "run", "days",
             "n_hold", "inception", "fee", "note", "w126", "w252"]                # the six-month and one-year flows for the fund screener (2027-01-01)
    scols = ["t", "n", "sec", "ind", "etf", "funds", "sh", "val", "out", "lt1", "lt5", "lt20", "lt5_bp", "cap"]
    writes[FUNDS_KEY] = pack({"schema": "etf-universe-funds.v1", "generated_at": generated, "as_of": res["market_day"],
                                        **columnar(sorted(res["funds"], key=lambda f: -(f["aum"] or 0)), fcols)})
    writes[STOCKS_KEY] = pack({"schema": "etf-universe-stocks.v1", "generated_at": generated, "as_of": res["market_day"],
                                         **columnar(sorted(res["stocks"], key=lambda s: -(s["val"] or 0)), scols)})
    head = headline(res, generated)
    head["run_seconds"] = round(time.time() - t0, 1)
    writes[HEAD_KEY] = pack(head)
    if res["profiles"]:
        writes[PROFILES_KEY] = pack({"built_at": res["profiles"][1], "funds": res["profiles"][0]}, gz=True)
    state = get_json(STATE_KEY) or {}
    hashes = dict(state.get("hashes") or {})
    changed = [k for k, (_b, mark) in writes.items() if hashes.get(k) != mark or k == HEAD_KEY]
    summary = {"ok": True, "dry_run": dry, "as_of": res["market_day"], "funds": len(res["funds"]), "stocks": len(res["stocks"]), "sources": head["sources"], "totals": head["totals"],
               "documents": len(writes), "documents_changed": len(changed), "bytes_changed": sum(len(writes[k][0]) for k in changed), "notes": log}
    if dry:
        if event.get("keep"):
            summary["kept"] = writes
        summary["seconds"] = round(time.time() - t0, 1)
        return summary
    named = (FUNDS_KEY, STOCKS_KEY, HEAD_KEY)
    with ThreadPoolExecutor(32) as ex:
        list(ex.map(lambda k: put(k, writes[k][0], "max-age=1800" if "/f/" in k or "/s/" in k else "max-age=300"), [k for k in changed if k not in named]))
    if FUNDS_KEY in changed:
        put(FUNDS_KEY, writes[FUNDS_KEY][0])                            # the whole tables by name: what writes them can be traced from the code
    if STOCKS_KEY in changed:
        put(STOCKS_KEY, writes[STOCKS_KEY][0])
    put(HEAD_KEY, writes[HEAD_KEY][0])                                  # the headline last: it names the others
    for k in changed:
        hashes[k] = writes[k][1]
    state.update(hashes=hashes, updated_at=generated, as_of=res["market_day"], version=B.VERSION, copy_same=res["copy_same"])
    put(STATE_KEY, pack(state, gz=True)[0], "no-cache")
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "kept"}, default=str)[:6000])
    return out
