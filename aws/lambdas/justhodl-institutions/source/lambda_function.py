"""justhodl-institutions - every 13F filer, every security: who holds it, who bought, who sold.

Reads the warehouse only (no provider is asked):
  * the SEC's Form 13F data sets kept by justhodl-sec-datasets under sec-datasets/raw/form13f/ (one zip a filing window)
  * filings read straight from EDGAR by the 13F harvest, kept in the same tables under sec-datasets/harvest13f/
  * FMP's profile file in the bank: which ticker a CUSIP is, its sector, industry, price and market value

Publishes, for the newest complete quarter against the quarter before:
  data/institutions.json                 headline, boards, sectors, industries, largest single moves
  data/institutions/stocks.json          one row per ticker (the whole table)
  data/institutions/managers.json        one row per manager
  data/institutions/t/<TICKER>.json      a ticker: holders, buyers, sellers, quarters
  data/institutions/m/<CIK>.json         a manager: holdings, buys, sells, puts and calls (the largest managers, and every followed one)
  data/institutions/followed.json        the managers people follow by name (inst_follow.ROSTER), side by side
  data/institutions/followed/stocks.json every stock those managers hold or left: who, how much, what changed
  data/warm/institutions/periods/<quarter>.json.gz   per-ticker holders / shares / value, one file a quarter

No published document carries a CUSIP. A security FMP cannot name is counted in the totals and listed by name only.
Events: {} | {"dry_run": true} (everything computed, nothing written) | {"force": true} | {"history": 0}
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import heapq
import json
import os
import re
import shutil
import time
import zipfile

import boto3
from botocore.config import Config

import inst_build as B
import inst_follow as F

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SEC_MANIFEST = "data/warm/sec-datasets/manifest.json"
HARVEST_PREFIX = "sec-datasets/harvest13f/"
MASTER_KEY = "data/13f-security-master.json"      # the 13F book's OpenFIGI answers (CUSIP -> ticker)
OUT = "data/institutions"
HEAD_KEY = OUT + ".json"
STOCKS_KEY = OUT + "/stocks.json"
MANAGERS_KEY = OUT + "/managers.json"
FOLLOWED_KEY = OUT + "/followed.json"
FOLLOWED_STOCKS_KEY = OUT + "/followed/stocks.json"
WARM = "data/warm/institutions/"
STATE_KEY = WARM + "_state/state.json.gz"
NAMES_KEY = WARM + "_state/names.json.gz"         # {name as filers write it: ticker}, from the newest quarter; no identifier
WORK = os.environ.get("WORK_DIR", "/tmp/institutions")
BUDGET_S = int(os.environ.get("BUDGET_S", "840"))
HISTORY_QUARTERS = int(os.environ.get("HISTORY_QUARTERS", "12"))
HISTORY_SECONDS = 210            # one older quarter is read only while this much time is left
TOP_MANAGER_DOCS = int(os.environ.get("TOP_MANAGER_DOCS", "3000"))
BOARD = 100
MOVE_MIN_USD = 25e6           # a single manager's move in one name is listed among the largest from this size
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")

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


def encode(key, doc):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return gzip.compress(body, 6) if key.endswith(".gz") else body


def put(key, body, cache="max-age=300"):
    extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)


def pack(doc):
    """(body, mark): the document as bytes and a mark of its content that ignores when it was written."""
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    basis = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return body, hashlib.sha1(basis).hexdigest()[:14]


def r0(x):
    return None if x is None else int(round(x))


def r2(x):
    return None if x is None else round(x, 2)


def safe_ticker(t):
    return re.sub(r"[^A-Z0-9.\-]", "_", str(t).upper())[:24]


# ------------------------------------------------------------------------------------------------------------ inputs
def window_end(name):
    """The last filing day a window covers: '01jun2026-31aug2026_form13f.zip' -> 2026-08-31, '2023q4_form13f.zip' ->
    2023-12-31, 'harvest-2026-09-01.zip' (open-ended, filings from that day on) -> '9999-<start>' so it sorts last."""
    m = re.search(r"-(\d{2})([a-z]{3})(\d{4})_form13f", name)
    if m and m.group(2).upper() in B.MONTHS:
        return "%s-%02d-%s" % (m.group(3), B.MONTHS[m.group(2).upper()], m.group(1))
    m = re.match(r"(\d{4})q([1-4])_form13f", name)
    if m:
        q = int(m.group(2))
        return "%s-%02d-%02d" % (m.group(1), q * 3, 31 if q in (1, 4) else 30)
    m = re.match(r"harvest-(\d{4}-\d{2}-\d{2})", name)
    return ("9999-" + m.group(1)) if m else None


def expected_quarter(name):
    """The quarter a window mostly reports: the last quarter end at least 45 days before its last filing day
    ('01dec2025-28feb2026' -> 2025-12-31; '2023q4' = filings of October to December -> 2023-09-30)."""
    end = window_end(name)
    if not end or end.startswith("9999"):
        return None
    cut = date.fromisoformat(end) - timedelta(days=44)
    for y in (cut.year, cut.year - 1):
        for m, d in ((12, 31), (9, 30), (6, 30), (3, 31)):
            if date(y, m, d) <= cut:
                return "%04d-%02d-%02d" % (y, m, d)
    return None


def list_windows():
    out = []
    man = get_json(SEC_MANIFEST) or {}
    for name, rec in (((man.get("sets") or {}).get("form13f") or {}).get("files") or {}).items():
        end = window_end(name)
        if "#" in name or not rec.get("key") or not end:
            continue
        out.append({"name": name, "key": rec["key"], "bytes": rec.get("bytes") or rec.get("size") or 0, "end": end, "mark": str(rec.get("sha256") or rec.get("bytes") or "")})
    try:
        resp = s3().list_objects_v2(Bucket=S3_BUCKET, Prefix=HARVEST_PREFIX)
        for o in resp.get("Contents", []):
            name = o["Key"][len(HARVEST_PREFIX):]
            end = window_end(name)
            if end and name.endswith(".zip"):
                out.append({"name": name, "key": o["Key"], "bytes": o["Size"], "end": end, "mark": o["ETag"].strip('"')})
    except Exception:                         # noqa: BLE001 - no harvest yet
        pass
    return B.live_windows(out)


def fetch(window):
    os.makedirs(WORK, exist_ok=True)
    path = os.path.join(WORK, re.sub(r"[^A-Za-z0-9._-]", "_", window["name"]))
    if not os.path.exists(path):
        s3().download_file(S3_BUCKET, window["key"], path)
    return path


def reference():
    """(by_cusip, meta, us, as_of): which ticker a CUSIP is - FMP's profile file first (a US listing wins), then the 13F
    book's OpenFIGI master for what FMP does not carry - {ticker: name, sector, ...}, and the tickers that are US listings."""
    import fmp_bank
    rows = fmp_bank.snapshot("profile") or []
    by_cusip, rank, meta, us = {}, {}, {}, set()
    for p in rows:
        sym = str(p.get("symbol") or "").upper()
        if not sym:
            continue
        ex = str(p.get("exchange") or "").upper()
        is_us = ex in US
        price, cap = B.fnum(p.get("price")), B.fnum(p.get("marketCap"))
        if is_us or sym not in meta:
            meta[sym] = {"name": str(p.get("companyName") or "")[:70], "sector": p.get("sector") or None, "industry": p.get("industry") or None,
                         "etf": p.get("isEtf") in (True, "true", "True"), "fund": p.get("isFund") in (True, "true", "True"), "price": price or None,
                         "cap": cap or None, "shares_out": (cap / price) if price > 0 and cap > 0 else None, "us": is_us}
        if is_us:
            us.add(sym)
        c = str(p.get("cusip") or "").upper()
        if len(c) == 9:
            score = (2 if is_us else 0) + (1 if p.get("isActivelyTrading") in (True, "true", "True") else 0)
            if score > rank.get(c, -1):
                by_cusip[c], rank[c] = sym, score
    master = (get_json(MASTER_KEY) or {}).get("by_cusip") or {}
    added = 0
    for c, row in master.items():
        c = str(c).upper()
        t = str((row or {}).get("ticker") or "").upper()
        if len(c) == 9 and t and (row or {}).get("status") == "resolved" and (c not in by_cusip or by_cusip[c] not in us):
            by_cusip[c] = t
            us.add(t)
            added += 1
    return by_cusip, meta, us, str(getattr(fmp_bank, "as_of", lambda: None)() or "")[:19], added


# ------------------------------------------------------------------------------------------------------------- build
def choose_quarters(filings_by_window):
    counts = {}
    for filings in filings_by_window.values():
        for _acc, cik, _filed, typ, period in filings:
            if typ == "13F-HR" and B.is_quarter_end(period):
                counts.setdefault(period, set()).add(cik)
    counts = {p: len(c) for p, c in counts.items()}
    full = sorted(p for p, n in counts.items() if n >= B.MIN_FILERS)
    if not full:
        return None, None, counts
    P = full[-1]
    P0 = B.quarter_before(P)
    return P, (P0 if counts.get(P0, 0) >= B.MIN_FILERS else None), counts


def build(windows, log, generated, stored):
    """The two-quarter comparison from the newest windows. -> dict of everything the publisher needs. Ticker and
    manager documents are packed to bytes as they are made (thousands of them would not fit as objects)."""
    t0 = time.time()
    paths = {w["name"]: fetch(w) for w in windows}
    filings = {}
    for w in windows:
        with zipfile.ZipFile(paths[w["name"]]) as zf:
            filings[w["name"]] = B.filings_of(zf)
    P, P0, counts = choose_quarters(filings)
    if not P or not P0:
        return {"error": "no two complete quarters in the newest windows", "filers_by_quarter": counts}
    db_path = os.path.join(WORK, "inst.sqlite")
    if os.path.exists(db_path):
        os.remove(db_path)
    db = B.open_db(db_path)
    loads = []
    for w in windows:
        if any(f[4] in (P, P0) for f in filings[w["name"]]):
            with zipfile.ZipFile(paths[w["name"]]) as zf:
                loads.append(B.load_window(db, zf, w["name"], {P, P0}))
            log.append("loaded %s: %s filings, %s rows (%.0f s)" % (w["name"], loads[-1]["filings"], loads[-1]["rows"], time.time() - t0))
    stands = {P: B.standing(db, P), P0: B.standing(db, P0)}
    log.append("amendments marked new holdings that are the list again or part of it again, not added a second time: %d this quarter, %d the quarter before" % (
        sum(m.get("again", 0) for m in stands[P].values()), sum(m.get("again", 0) for m in stands[P0].values())))
    n_pos = B.positions(db, stands)
    n_px = B.reference_prices(db)
    unit = B.units(db)
    odd = B.set_odd_rows_aside(db, unit)
    by_cusip, meta, us, bank_as_of, from_master = reference()
    wrong = B.name_corrections(db, by_cusip, {t: m["name"] for t, m in meta.items()}, us)
    if wrong:
        by_cusip = {**by_cusip, **wrong}
        log.append("a CUSIP the reference gave to an unrelated company, set right by the name filers write: %d (%s)" % (len(wrong), sorted(set(wrong.values()))[:30]))
    bonds = B.set_bonds_aside(db, by_cusip, us)
    if bonds:
        log.append("bonds entered as shares, set aside: %d rows, largest %s" % (len(bonds), [(b[5], stands[b[0]].get(b[1], {}).get("name"), b[0], r0(b[4])) for b in bonds[:12]]))
    ident, merged = B.identities(db, P, P0, by_cusip, us)
    issuer_names = B.names_now(db, P, ident, us)
    n_d = B.differences(db, P, P0, ident)
    db.execute("CREATE INDEX d_ident ON d(ident)")
    comparable, changed = B.comparable_managers(db, P, P0)
    log.append("standing filings %d / %d, comparable managers %d, positions %d, priced securities %d, manager-security pairs %d (%.0f s)" % (
        len(stands[P]), len(stands[P0]), len(comparable), n_pos, n_px, n_d, time.time() - t0))

    price = {}
    for period in (P0, P):                                         # the newer quarter's price wins
        q = """SELECT m.ident, SUM(p.sh * x.p) / SUM(p.sh) FROM pos p JOIN idmap m ON m.cusip = p.cusip JOIN px x ON x.period = p.period AND x.cusip = p.cusip
               WHERE p.period = ? AND p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 GROUP BY m.ident"""
        for i, p in db.execute(q, (period,)):
            price[i] = p
    label = {"#" + cusip: (B.no_ids(issuer), B.no_ids(cls)) for cusip, (issuer, cls) in B.labels(db).items()}
    reported = dict(db.execute("SELECT period, SUM(val) FROM pos WHERE putcall = '' GROUP BY period"))

    periods_doc = {}
    for period in (P, P0):
        q = """SELECT m.ident, COUNT(DISTINCT p.cik), SUM(p.sh), SUM(p.sh * COALESCE(x.p, 0)) FROM pos p JOIN idmap m ON m.cusip = p.cusip
               LEFT JOIN px x ON x.period = p.period AND x.cusip = p.cusip
               WHERE p.period = ? AND p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 AND m.ident NOT LIKE '#%' GROUP BY m.ident"""
        periods_doc[period] = {"period": period, "filers": len(stands[period]), "complete": True, "columns": ["holders", "shares", "value_usd"],
                               "tickers": {i: [n, r0(sh), r0(v)] for i, n, sh, v in db.execute(q, (period,))}}
    stored = dict(stored)
    stored.update(periods_doc)
    quarter_list = sorted(stored)

    # managers worth a page of their own: the largest by what they hold now
    q = """SELECT p.cik, SUM(p.sh * x.p) FROM pos p JOIN px x ON x.period = p.period AND x.cusip = p.cusip
           WHERE p.period = ? AND p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 GROUP BY p.cik"""
    rough = sorted(db.execute(q, (P,)), key=lambda r: -(r[1] or 0))
    paged = {cik for cik, _ in rough[:TOP_MANAGER_DOCS]} | set(F.CIKS)            # a followed manager has a page whatever its size
    book = {cik: [] for cik in paged}
    index_rows = []                                                 # every manager's lines of the funds that track the S&P 500
    options = {}                                                    # {cik: [(ident, puts, calls, puts before, calls before)]}: shares the options cover

    def blank():
        return {"value": 0.0, "n": 0, "bought": 0.0, "sold": 0.0, "new": 0, "closed": 0, "added": 0, "cut": 0, "tb": None, "ts": None, "tp": None}
    mgr = {}
    stocks, blobs, unnamed, aside_all, splits, moves = [], {}, [], [], [], []
    names = {cik: m["name"] for cik, m in stands[P0].items()}
    names.update({cik: m["name"] for cik, m in stands[P].items()})

    def close(ident_, rows):
        tk = None if ident_.startswith("#") else ident_
        m = meta.get(tk) if tk else None
        p = price.get(ident_)
        s, holders, aside = B.security(ident_, rows, comparable, p, (m or {}).get("shares_out"))
        life = s["life"]
        for a in aside:
            aside_all.append({"manager": names.get(a[0], str(a[0])), "security": tk or label.get(ident_, ("", ""))[0], "shares_filed": r0(max(a[1], a[2])),
                              "why": "more than three times the company's shares outstanding"})
        if s["split"]:
            splits.append({"t": tk or label.get(ident_, ("", ""))[0], "ratio": s["split"]})
        pp = p or 0.0
        for cik, _a, _b, pa, ca, pb, cb in rows:
            if cik in paged and (pa or ca or pb or cb):
                f = s["split"] or 1.0
                options.setdefault(cik, []).append((ident_, pa, ca, pb * f, cb * f))
        if ident_ in B.SP500_FUNDS:
            index_rows.extend((ident_,) + h for h in holders)
        for cik, a, b2, delta, cmp_ in holders:
            g = mgr.get(cik)
            if g is None:
                g = mgr[cik] = blank()
            v = a * pp
            if a > 0:
                g["value"] += v
                g["n"] += 1
                if g["tp"] is None or v > g["tp"][0]:
                    g["tp"] = (v, ident_)
            given = (life == "new listing" and b2 <= 0) or (life == "gone" and a <= 0)       # handed to holders, or paid out: not a trade
            if cmp_ and not given:
                dv = delta * pp
                if delta > 0:
                    g["bought"] += dv
                    if g["tb"] is None or dv > g["tb"][0]:
                        g["tb"] = (dv, ident_)
                elif delta < 0:
                    g["sold"] -= dv
                    if g["ts"] is None or dv < g["ts"][0]:
                        g["ts"] = (dv, ident_)
                if b2 <= 0:
                    g["new"] += 1
                elif a <= 0:
                    g["closed"] += 1
                elif delta > 0:
                    g["added"] += 1
                elif delta < 0:
                    g["cut"] += 1
            if cik in paged:
                book[cik].append((ident_, a, b2, delta, cmp_, life))
        if s["holders"] <= 0 and s["holders_before"] <= 0:
            return
        row = {"t": tk, "n": (m or {}).get("name") or label.get(ident_, ("", ""))[0], "sec": (m or {}).get("sector"), "ind": (m or {}).get("industry"),
               "etf": bool((m or {}).get("etf")), "h": s["holders"], "hb": s["holders_before"], "new": s["new"], "closed": s["closed"], "add": s["added"],
               "cut": s["cut"], "flat": s["unchanged"], "first": s["first_report"], "sh": r0(s["shares"]), "shb": r0(s["shares_before"]), "net_sh": r0(s["net_sh"]),
               "net": r0(s["net_usd"]), "buy": r0(s["bought_usd"]), "sell": r0(s["sold_usd"]), "val": r0(s["value"]), "px": r2(p), "out": s["pct_out"],
               "puts": r0(s["put_sh"]), "calls": r0(s["call_sh"]), "split": s["split"], "life": life, "valb": r0(s["value_before"])}
        if life:                                                          # a listing or a delisting is not a quarter's buying or selling
            row["net"] = row["buy"] = row["sell"] = row["net_sh"] = None
        if tk is None:
            row["cls"] = label.get(ident_, ("", ""))[1]
            unnamed.append(row)
            return
        stocks.append(row)
        held, buys, sells = B.tops(holders, pp, life)

        def line(h):
            cik, a, b2, delta, cmp_ = h
            return [cik, names.get(cik, ""), r0(a), r0(a * pp), r0(delta), (round(100.0 * delta / b2, 2) if b2 > 0 and cmp_ else None), r0(delta * pp), B.status(a, b2, delta, cmp_, life)]
        doc = {"schema": "institutions-ticker.v1", "ticker": tk, "name": row["n"], "sector": row["sec"], "industry": row["ind"], "etf": row["etf"],
               "period": P, "prior": P0, "generated_at": generated, "life": life,
               "summary": {**{k: s[k] for k in ("holders", "holders_before", "new", "closed", "added", "cut", "unchanged", "first_report",
               "stopped_filing", "put_holders", "call_holders", "split", "pct_out", "set_aside")}, "shares": r0(s["shares"]), "shares_before": r0(s["shares_before"]),
               "net_sh": r0(s["net_sh"]), "bought_usd": r0(s["bought_usd"]), "sold_usd": r0(s["sold_usd"]), "net_usd": r0(s["net_usd"]), "value": r0(s["value"]),
               "price": r2(p), "put_sh": r0(s["put_sh"]), "call_sh": r0(s["call_sh"]), "put_sh_before": r0(s["put_sh_before"]), "call_sh_before": r0(s["call_sh_before"])},
               "columns": ["cik", "manager", "shares", "value_usd", "change_sh", "change_pct", "change_usd", "status"],
               "holders": [line(h) for h in held], "followed": [line(h) for h in sorted((h for h in holders if h[0] in F.BY_CIK), key=lambda h: (-h[1], h[0]))], "buyers": [line(h) for h in buys], "sellers": [line(h) for h in sells],
               "quarter_columns": ["quarter", "holders", "shares", "value_usd"],
               "quarters": [[q_] + stored[q_]["tickers"][tk] for q_ in quarter_list if tk in stored[q_]["tickers"]]}
        blobs["%s/t/%s.json" % (OUT, safe_ticker(tk))] = pack(doc)
        if s["holders"] >= 20 and not life:
            for kind in ("buyers", "sellers"):
                for h in doc[kind][:3]:
                    if abs(h[6] or 0) >= MOVE_MIN_USD:
                        moves.append({"t": tk, "name": row["n"], "manager": h[1], "cik": h[0], "sh": h[4], "pct": h[5], "usd": h[6], "status": h[7]})

    cur_ident, rows = None, []
    for ident_, cik, a, b, pa, ca, pb, cb in db.execute("SELECT ident, cik, a, b, pa, ca, pb, cb FROM d ORDER BY ident"):
        if ident_ != cur_ident:
            if rows:
                close(cur_ident, rows)
            cur_ident, rows = ident_, []
        rows.append((cik, a, b, pa, ca, pb, cb))
    if rows:
        close(cur_ident, rows)
    log.append("securities read: %d named, %d unnamed, %d splits, %d set aside (%.0f s)" % (len(stocks), len(unnamed), len(splits), len(aside_all), time.time() - t0))

    def nm(ident_):
        return ident_ if ident_ and not ident_.startswith("#") else (label.get(ident_, ("", ""))[0] if ident_ else None)
    managers = []
    for cik, g in mgr.items():
        st = stands[P].get(cik) or stands[P0].get(cik) or {}
        u = unit.get((P, cik))
        managers.append({"cik": cik, "name": names.get(cik, ""), "value": r0(g["value"]), "n": g["n"], "bought": r0(g["bought"]), "sold": r0(g["sold"]),
                         "net": r0(g["bought"] - g["sold"]), "new": g["new"], "closed": g["closed"], "added": g["added"], "cut": g["cut"],
                         "filed": (stands[P].get(cik) or {}).get("filed"), "comparable": cik in comparable, "amended": bool(st.get("amended")),
                         "thousands": bool(u is not None and 0.0005 < u < 0.002),
                         "top_buy": [nm(g["tb"][1]), r0(g["tb"][0])] if g["tb"] else None, "top_sell": [nm(g["ts"][1]), r0(g["ts"][0])] if g["ts"] else None,
                         "top_pos": [nm(g["tp"][1]), r0(g["tp"][0])] if g["tp"] else None})
    managers.sort(key=lambda m: -(m["value"] or 0))
    n_mdocs = 0
    for m in [m for k, m in enumerate(managers) if k < TOP_MANAGER_DOCS or m["cik"] in F.BY_CIK]:
        cik = m["cik"]
        rows_ = book.get(cik) or []

        def mline(h):
            ident_, a, b2, delta, cmp_, life = h
            pp = price.get(ident_) or 0.0
            tk = None if ident_.startswith("#") else ident_
            mm = meta.get(tk) or {}
            return [tk, mm.get("name") or label.get(ident_, ("", ""))[0], mm.get("industry"), r0(a), r0(a * pp), (round(100.0 * a * pp / m["value"], 2) if m["value"] else None),
                    r0(delta), (round(100.0 * delta / b2, 2) if b2 > 0 and cmp_ else None), r0(delta * pp), B.status(a, b2, delta, cmp_, life)]

        def oline(o):
            pp = price.get(o[0]) or 0.0
            tk = None if o[0].startswith("#") else o[0]
            return [tk, (meta.get(tk) or {}).get("name") or label.get(o[0], ("", ""))[0], r0(o[1]), r0(o[1] * pp), r0(o[2]), r0(o[2] * pp), r0(o[3] * pp), r0(o[4] * pp)]

        def traded(h):
            return h[4] and not ((h[5] == "new listing" and h[2] <= 0) or (h[5] == "gone" and h[1] <= 0))
        held = heapq.nlargest(100, (h for h in rows_ if h[1] > 0), key=lambda h: h[1] * (price.get(h[0]) or 0.0))
        buys = heapq.nlargest(30, (h for h in rows_ if traded(h) and h[3] > 0), key=lambda h: h[3] * (price.get(h[0]) or 0.0))
        sells = heapq.nsmallest(30, (h for h in rows_ if traded(h) and h[3] < 0), key=lambda h: h[3] * (price.get(h[0]) or 0.0))
        sec = {}
        for ident_, a, b2, delta, cmp_, life in rows_:
            mm = meta.get(ident_) or {}
            k = "ETFs and funds" if mm.get("etf") or mm.get("fund") else (mm.get("sector") or "Not classified")
            e = sec.setdefault(k, [0.0, 0.0])
            pp = price.get(ident_) or 0.0
            e[0] += a * pp
            e[1] += (delta * pp) if traded((ident_, a, b2, delta, cmp_, life)) else 0.0
        blobs["%s/m/%d.json" % (OUT, cik)] = pack({"schema": "institutions-manager.v1", "period": P, "prior": P0, "generated_at": generated, **m,
                      "columns": ["ticker", "name", "industry", "shares", "value_usd", "pct_of_book", "change_sh", "change_pct", "change_usd", "status"],
                      "holdings": [mline(h) for h in held], "buys": [mline(h) for h in buys], "sells": [mline(h) for h in sells],
                      "sectors": sorted(([k, r0(v[0]), r0(v[1])] for k, v in sec.items()), key=lambda x: -x[1]),
                      "option_columns": ["ticker", "name", "puts_sh", "puts_usd", "calls_sh", "calls_usd", "puts_before_usd", "calls_before_usd"],
                      "options": [oline(o) for o in heapq.nlargest(40, options.get(cik) or [], key=lambda o: max(o[1], o[2], 1e-6 * max(o[3], o[4])) * (price.get(o[0]) or 0.0))]})
        n_mdocs += 1
    fdoc, fstocks = F.documents(book, options, price, meta, label, {m["cik"]: m for m in managers if m["cik"] in F.BY_CIK},
                                {c: (stands[P].get(c) or {}).get("filed") for c in F.CIKS}, B.status, P, P0, generated, B.VERSION)
    blobs[FOLLOWED_STOCKS_KEY] = pack(fstocks)
    sp500 = {"t": "S&P 500", "n": "the funds that track it: " + ", ".join(sorted({x[0] for x in index_rows})), "funds": sorted({x[0] for x in index_rows}), "etf": True, "sec": None, "ind": None,
             "life": None, "out": None, **B.together(index_rows, price)}
    log.append("followed managers: %d of %d reported, %d stocks (%.0f s)" % (len(fdoc["managers"]), len(F.ROSTER), len(fstocks["stocks"]), time.time() - t0))
    book.clear()

    db.close()
    os.remove(db_path)
    for period, cik, cusip, sh, val, pxm in odd[:400]:
        i = ident.get(cusip, "#" + cusip)
        aside_all.append({"manager": names.get(cik, str(cik)), "security": i if not i.startswith("#") else label.get(i, ("", ""))[0], "shares_filed": r0(sh), "quarter": period,
                          "why": "its filed value and its share count disagree with the price every other filer reports"})
    named_val = sum(s["val"] or 0 for s in stocks)
    unnamed_val = sum(s["val"] or 0 for s in unnamed)
    return {"P": P, "P0": P0, "counts": counts, "loads": loads, "stocks": stocks, "unnamed": unnamed, "blobs": blobs, "moves": moves, "managers": managers, "manager_pages": n_mdocs, "followed": fdoc, "sp500": sp500,
            "periods": periods_doc, "stored": stored, "names": issuer_names, "splits": splits, "aside": aside_all, "merged": merged, "comparable": len(comparable), "bank_as_of": bank_as_of,
            "quality": {"filings_read": sum(x["filings"] for x in loads), "rows_read": sum(x["rows"] for x in loads),
                        "rows_without_identifier": sum(x["rows_without_identifier"] for x in loads), "managers": len(stands[P]), "managers_before": len(stands[P0]),
                        "managers_in_both": len(comparable), "amended": sum(1 for m in stands[P].values() if m["amended"]),
                        "amendments_reread": sum(m.get("again", 0) for m in stands[P].values()), "amendments_reread_before": sum(m.get("again", 0) for m in stands[P0].values()),
                        "filed_in_thousands": sum(1 for m in managers if m["thousands"]), "securities_named": len(stocks), "securities_unnamed": len(unnamed),
                        "value_named_usd": named_val, "value_unnamed_usd": unnamed_val, "named_share_pct": round(100.0 * named_val / (named_val + unnamed_val), 2) if named_val else None,
                        "value_as_reported_usd": r0(reported.get(P)), "same_security_new_cusip": len(merged), "splits_read": len(splits), "positions_set_aside": len(aside_all) - min(len(odd), 400) + len(odd),
                        "rows_value_and_shares_disagree": len(odd), "managers_whose_book_changed_size": len(changed), "named_by_openfigi_master": from_master,
                        "new_listings": sum(1 for x in stocks if x["life"] == "new listing"), "gone": sum(1 for x in stocks if x["life"] == "gone")}}


def history_quarter(window, by_cusip, names=None, ticker_names=None, us=None):
    """An older quarter as first filed in its own window: per ticker holders, shares, value. With `names` (how filers
    write each ticker's issuer now), a company's earlier CUSIP is joined to its ticker (B.successions)."""
    path = fetch(window)
    with zipfile.ZipFile(path) as zf:
        filings = B.filings_of(zf)
        firms = {}
        for _a, cik, _f, typ, period in filings:
            if typ == "13F-HR" and B.is_quarter_end(period):
                firms.setdefault(period, set()).add(cik)
        if not firms:
            return None
        period = max(firms, key=lambda p: len(firms[p]))
        if len(firms[period]) < B.MIN_FILERS:
            return None
        db_path = os.path.join(WORK, "hist.sqlite")
        if os.path.exists(db_path):
            os.remove(db_path)
        db = B.open_db(db_path)
        B.load_window(db, zf, window["name"], {period})
    stands = {period: B.standing(db, period)}
    B.positions(db, stands)
    B.reference_prices(db)
    if ticker_names:
        by_cusip = {**by_cusip, **B.name_corrections(db, by_cusip, ticker_names, us)}
    earlier = B.successions(db, period, by_cusip, names, us=us) if names else {}
    db.executescript("DROP TABLE IF EXISTS idmap; CREATE TABLE idmap(cusip TEXT PRIMARY KEY, ident TEXT);")
    db.executemany("INSERT OR REPLACE INTO idmap VALUES (?,?)", list(by_cusip.items()) + list(earlier.items()))
    q = """SELECT m.ident, COUNT(DISTINCT p.cik), SUM(p.sh), SUM(p.sh * COALESCE(x.p, 0)) FROM pos p JOIN idmap m ON m.cusip = p.cusip
           LEFT JOIN px x ON x.period = p.period AND x.cusip = p.cusip WHERE p.putcall = '' AND p.kind = 'SH' AND p.sh > 0 GROUP BY m.ident"""
    doc = {"period": period, "filers": len(stands[period]), "complete": False, "window": window["name"], "columns": ["holders", "shares", "value_usd"],
           "rule": B.HISTORY_RULE if names else 1, "joined_by_name": sorted(set(earlier.values())),
           "tickers": {i: [n, r0(sh), r0(v)] for i, n, sh, v in db.execute(q)}}
    db.close()
    os.remove(db_path)
    os.remove(path)
    return doc


# ----------------------------------------------------------------------------------------------------------- publish
def board(rows, key, n=BOARD, reverse=True, keep=None):
    pool = [r for r in rows if r.get(key) is not None and (keep is None or keep(r))]
    return sorted(pool, key=lambda r: r[key], reverse=reverse)[:n]


def grouped(stocks, field):
    out = {}
    for s in stocks:
        if s["etf"] or not s.get(field):
            continue
        g = out.setdefault(s[field], {"name": s[field], "n": 0, "val": 0, "buy": 0, "sell": 0, "net": 0, "new": 0, "closed": 0, "add": 0, "cut": 0, "names": []})
        g["n"] += 1
        for k in ("val", "buy", "sell", "net", "new", "closed", "add", "cut"):
            g[k] += s[k] or 0
        g["names"].append((s["net"] or 0, s["t"]))
        if field == "ind":
            g["sector"] = s.get("sec")
    for g in out.values():
        names = sorted(g.pop("names"))
        g["sold_most"] = [t for v, t in names[:4] if v < 0]
        g["bought_most"] = [t for v, t in reversed(names[-4:]) if v > 0]
        g["net_pct"] = round(100.0 * g["net"] / g["val"], 2) if g["val"] else None
    return sorted(out.values(), key=lambda g: -g["val"])


def headline(res, history, generated):
    stocks, managers = res["stocks"], res["managers"]
    P, P0 = res["P"], res["P0"]
    real = [s for s in stocks if not s["etf"]]
    etfs = [s for s in stocks if s["etf"]]
    liquid = lambda s: (s["h"] or 0) >= 20 and not s["life"]            # noqa: E731 - a board is for names more than a handful hold, in both quarters
    moves = res["moves"]
    tot = {k: sum(s[k] or 0 for s in stocks) + sum(s[k] or 0 for s in res["unnamed"]) for k in ("val", "buy", "sell", "net")}
    doc = {"engine": "justhodl-institutions", "version": B.VERSION, "schema": B.SCHEMA, "generated_at": generated, "period": P, "prior": P0,
           "source": {"what": "SEC Form 13F holdings reports, every filer", "windows": [x["window"] for x in res["loads"]], "names": "FMP profile file (CUSIP to ticker)",
                      "names_as_of": res["bank_as_of"]},
           "note": "Counts and dollars are filed positions of managers that reported in both quarters; a dollar figure is shares x the median price the filers themselves report. "
                   "A security nearly nobody held the quarter before is a new listing (an IPO, a spin-off) and one nearly nobody holds now is gone (acquired, delisted): "
                   "neither counts as buying or selling. 13F covers US-listed securities held by managers above $100 million, long positions and listed options only, "
                   "up to 45 days after quarter end. A stock whose shares took a new CUSIP keeps its earlier quarters: they are joined to it by the name filers write.",
           "totals": {"managers": res["quality"]["managers"], "managers_in_both": res["comparable"], "value_usd": tot["val"], "bought_usd": tot["buy"], "sold_usd": tot["sell"],
                      "net_usd": tot["net"], "securities": len(stocks) + len(res["unnamed"]), "stocks_value_usd": sum(s["val"] or 0 for s in real),
                      "etfs_value_usd": sum(s["val"] or 0 for s in etfs), "etfs_net_usd": sum(s["net"] or 0 for s in etfs), "stocks_net_usd": sum(s["net"] or 0 for s in real),
                      "new_listings_value_usd": sum(s["val"] or 0 for s in stocks if s["life"] == "new listing"),
                      "gone_value_usd": sum(s["valb"] or 0 for s in stocks if s["life"] == "gone")},
           "quality": res["quality"], "filers_by_quarter": dict(sorted(res["counts"].items())[-6:]),
           "boards": {"bought": board(real, "net", keep=liquid), "sold": board(real, "net", reverse=False, keep=liquid),
                      "new_positions": board(real, "new", 60, keep=liquid), "closed_positions": board(real, "closed", 60, keep=liquid),
                      "holders_up": sorted((s for s in real if liquid(s)), key=lambda s: -(s["h"] - s["hb"]))[:60],
                      "holders_down": sorted((s for s in real if (s["hb"] or 0) >= 20 and not s["life"]), key=lambda s: (s["h"] - s["hb"]))[:60],
                      "new_listings": board([s for s in stocks if s["life"] == "new listing"], "val", 60),
                      "gone": board([s for s in stocks if s["life"] == "gone"], "valb", 60),
                      "most_held": board(real, "h", 60), "largest": board(real, "val", 60),
                      "etfs_bought": board(etfs, "net", 60, keep=liquid), "etfs_sold": board(etfs, "net", 60, reverse=False, keep=liquid), "etfs_most_held": board(etfs, "h", 40),
                      "puts": board(real, "puts", 40, keep=liquid), "calls": board(real, "calls", 40, keep=liquid)},
           "sp500": res["sp500"], "sectors": grouped(stocks, "sec"), "industries": grouped(stocks, "ind"),
           "moves": {"buys": sorted((m for m in moves if (m["usd"] or 0) > 0), key=lambda m: -m["usd"])[:80],
                     "sells": sorted((m for m in moves if (m["usd"] or 0) < 0), key=lambda m: m["usd"])[:80]},
           "managers": {"largest": managers[:60], "bought_most": sorted((m for m in managers if m["comparable"]), key=lambda m: -(m["net"] or 0))[:40],
                        "sold_most": sorted((m for m in managers if m["comparable"]), key=lambda m: (m["net"] or 0))[:40]},
           "unnamed": sorted(res["unnamed"], key=lambda s: -(s["val"] or 0))[:40], "splits": res["splits"][:80], "set_aside": sorted(res["aside"], key=lambda a: -(a["shares_filed"] or 0))[:40],
           "same_security_new_cusip": [{"was": a, "now": b} for a, b in res["merged"][:80]],
           "quarters": history, "files": {"stocks": STOCKS_KEY, "managers": MANAGERS_KEY, "ticker": OUT + "/t/<TICKER>.json", "manager": OUT + "/m/<CIK>.json",
                                         "followed": FOLLOWED_KEY, "followed_stocks": FOLLOWED_STOCKS_KEY}}
    return doc


def columnar(rows, cols):
    return {"columns": cols, "rows": [[r.get(c) for c in cols] for r in rows]}


def stored_quarters():
    """{quarter: document} for every quarter file in the warehouse."""
    try:
        resp = s3().list_objects_v2(Bucket=S3_BUCKET, Prefix=WARM + "periods/")
        keys = [o["Key"] for o in resp.get("Contents", [])]
    except Exception:                         # noqa: BLE001
        keys = []
    out = {}
    with ThreadPoolExecutor(8) as ex:
        for d in ex.map(get_json, keys):
            if d and d.get("period") and isinstance(d.get("tickers"), dict):
                out[d["period"]] = d
    return out


def quarter_row(d):
    return {"period": d["period"], "filers": d.get("filers"), "complete": bool(d.get("complete")), "tickers": len(d.get("tickers") or {}),
            "value_usd": sum(v[2] or 0 for v in (d.get("tickers") or {}).values())}


def run(event, context):
    t0 = time.time()
    deadline = t0 + BUDGET_S
    dry = bool(event.get("dry_run"))
    log = []
    shutil.rmtree(WORK, ignore_errors=True)
    os.makedirs(WORK, exist_ok=True)
    windows = list_windows()
    if len(windows) < 2:
        return {"ok": False, "reason": "fewer than two 13F windows in the warehouse"}
    state = get_json(STATE_KEY) or {}
    newest = windows[-3:]
    finger = hashlib.sha256(json.dumps([B.VERSION] + [[w["name"], w["bytes"], w["mark"]] for w in newest]).encode()).hexdigest()[:20]
    done = dict(state.get("history") or {})
    older = [w for w in reversed(windows[:-2]) if not w["end"].startswith("9999")][:HISTORY_QUARTERS]
    try:
        on_file = {o["Key"].rsplit("/", 1)[1][:10] for o in s3().list_objects_v2(Bucket=S3_BUCKET, Prefix=WARM + "periods/").get("Contents", [])}
    except Exception:                         # noqa: BLE001
        on_file = set()
    for w in older:                                                     # a quarter already on file is not read again
        if w["name"] not in done and expected_quarter(w["name"]) in on_file:
            done[w["name"]] = {"period": expected_quarter(w["name"]), "on_file": True}
    # an older quarter kept before a company's earlier CUSIP was joined to its ticker is read once more
    stale = {p for p, d in stored_quarters().items() if not d.get("complete") and (d.get("rule") or 1) < B.HISTORY_RULE}
    pending = [w for w in older if w["name"] not in done or expected_quarter(w["name"]) in stale]
    want_history = int(event.get("history", 3))
    # a rebuild: new filings in the newest windows, or older quarters read since the last one and none left to read
    rebuilt = finger != state.get("fingerprint") or bool(event.get("force")) or (bool(state.get("unfolded")) and not pending)
    if not rebuilt and (not pending or not want_history):
        return {"ok": True, "skipped": "inputs unchanged", "period": state.get("period"), "quarters_read": len(done)}

    generated = now_iso()
    writes = {}                                                         # key -> (body, mark)
    summary = {"ok": True, "dry_run": dry, "rebuilt": rebuilt, "notes": log}
    res, stored = None, None
    if rebuilt:
        stored = stored_quarters()
        res = build(newest, log, generated, stored)
        if res.get("error"):
            return {"ok": False, "reason": res["error"], "filers_by_quarter": res.get("filers_by_quarter"), "notes": log}
        stored = res["stored"]
        for x in res["loads"]:
            done[x["window"]] = {"period": "read with the newest two quarters"}
        writes.update(res["blobs"])
        writes[NAMES_KEY] = (encode("x.gz", {"period": res["P"], "names": res["names"]}), hashlib.sha1(json.dumps(res["names"], sort_keys=True).encode()).hexdigest()[:14])
        for period, d in res["periods"].items():
            writes[WARM + "periods/%s.json.gz" % period] = (encode("x.gz", d), hashlib.sha1(json.dumps(d, sort_keys=True).encode()).hexdigest()[:14])
        scols = ["t", "n", "sec", "ind", "etf", "h", "hb", "new", "closed", "add", "cut", "flat", "first", "sh", "shb", "net_sh", "net", "buy", "sell", "val", "px", "out", "puts", "calls", "split", "life"]
        mcols = ["cik", "name", "value", "n", "bought", "sold", "net", "new", "closed", "added", "cut", "filed", "comparable", "amended", "thousands", "top_buy", "top_sell", "top_pos"]
        writes[FOLLOWED_KEY] = pack(res["followed"])
        writes[STOCKS_KEY] = pack({"schema": "institutions-stocks.v1", "generated_at": generated, "period": res["P"], "prior": res["P0"],
                                             **columnar(sorted(res["stocks"], key=lambda x: -(x["val"] or 0)), scols)})
        writes[MANAGERS_KEY] = pack({"schema": "institutions-managers.v1", "generated_at": generated, "period": res["P"], "prior": res["P0"],
                                               "paged": res["manager_pages"], **columnar(res["managers"], mcols)})

    hist_new = {}
    by_cusip = ticker_names = us_now = None
    names = res["names"] if res else (get_json(NAMES_KEY) or {}).get("names")
    if not names:                                                       # nothing to join by yet: the quarters on file wait for the next rebuild
        pending = [w for w in pending if w["name"] not in done]
    for w in pending[:max(0, want_history)]:
        if deadline - time.time() < HISTORY_SECONDS:
            break
        if by_cusip is None:
            ref = reference()
            by_cusip, ticker_names, us_now = ref[0], {t: m["name"] for t, m in ref[1].items()}, ref[2]
        th = time.time()
        try:
            doc = history_quarter(w, by_cusip, names, ticker_names, us_now)
        except B.NotHandled as exc:
            done[w["name"]] = {"skipped": str(exc)}
            continue
        if not doc:
            done[w["name"]] = {"skipped": "not a full quarter"}
            continue
        if stored is None:
            stored = stored_quarters()
        done[w["name"]] = {"period": doc["period"], "filers": doc["filers"]}
        if (stored.get(doc["period"]) or {}).get("complete"):             # the quarter is on file from a two-quarter read: that one stands
            continue
        if doc["joined_by_name"]:
            log.append("quarter %s: an earlier CUSIP joined to its ticker by name for %s" % (doc["period"], doc["joined_by_name"][:40]))
        hist_new[doc["period"]] = doc
        stored[doc["period"]] = doc
        writes[WARM + "periods/%s.json.gz" % doc["period"]] = (encode("x.gz", doc), hashlib.sha1(json.dumps(doc, sort_keys=True).encode()).hexdigest()[:14])
        log.append("quarter %s read from %s: %d filers (%.0f s)" % (doc["period"], w["name"], doc["filers"], time.time() - th))
    summary["quarters_read_now"] = sorted(hist_new)

    if res:
        head = headline(res, [quarter_row(stored[p]) for p in sorted(stored)], generated)
        head["run_seconds"] = round(time.time() - t0, 1)
        writes[HEAD_KEY] = pack(head)
        summary.update(period=res["P"], prior=res["P0"], quality=res["quality"], totals=head["totals"], tickers=sum(1 for k in res["blobs"] if "/t/" in k),
                       manager_pages=res["manager_pages"], quarters=sorted(stored))
    elif hist_new:
        head = get_json(HEAD_KEY)                                        # the ticker files take the new quarters at the next rebuild
        if head:
            head["quarters"] = [quarter_row(stored[p]) for p in sorted(stored)]
            writes[HEAD_KEY] = pack(head)

    hashes = dict(state.get("hashes") or {})
    changed = [k for k, (_body, mark) in writes.items() if hashes.get(k) != mark or k == HEAD_KEY]
    summary.update(documents=len(writes), documents_changed=len(changed), bytes_changed=sum(len(writes[k][0]) for k in changed))
    if dry:
        if event.get("keep"):
            summary["kept"] = writes
            summary["names"] = res["names"] if res else None
        summary["seconds"] = round(time.time() - t0, 1)
        return summary
    named = (STOCKS_KEY, MANAGERS_KEY, FOLLOWED_KEY, FOLLOWED_STOCKS_KEY, HEAD_KEY)
    with ThreadPoolExecutor(32) as ex:
        list(ex.map(lambda k: put(k, writes[k][0], "max-age=3600" if "/t/" in k or "/m/" in k else "max-age=300"), [k for k in changed if k not in named]))
    if STOCKS_KEY in changed:
        put(STOCKS_KEY, writes[STOCKS_KEY][0])                          # the whole tables by name: what writes them can be traced from the code
    if MANAGERS_KEY in changed:
        put(MANAGERS_KEY, writes[MANAGERS_KEY][0])
    if FOLLOWED_STOCKS_KEY in changed:
        put(FOLLOWED_STOCKS_KEY, writes[FOLLOWED_STOCKS_KEY][0])
    if FOLLOWED_KEY in changed:
        put(FOLLOWED_KEY, writes[FOLLOWED_KEY][0])
    if HEAD_KEY in writes:
        put(HEAD_KEY, writes[HEAD_KEY][0])                              # the headline last: it names the others
    for k in changed:
        hashes[k] = writes[k][1]
    state.update(fingerprint=(finger if rebuilt else state.get("fingerprint")), period=(res["P"] if res else state.get("period")), history=done, hashes=hashes,
                 unfolded=(False if rebuilt and not hist_new else bool(hist_new) or bool(state.get("unfolded")) and not rebuilt), updated_at=generated, version=B.VERSION)
    put(STATE_KEY, encode(STATE_KEY, state), "no-cache")
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "kept"}, default=str)[:6000])
    return out
