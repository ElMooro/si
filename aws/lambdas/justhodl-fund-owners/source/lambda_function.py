"""justhodl-fund-owners: which registered funds hold each stock, what they did, and the dollars in and out of every fund.

Reads the warehouse only - the SEC's Form N-PORT data sets that justhodl-sec-datasets banks (the two newest archives),
FMP's profile file in the bank (which ticker a CUSIP is) and the 13F book's security master - and rebuilds only when a
new archive is banked.

  data/fund-owners.json               the headline: totals, dollars in and out by calendar month and by kind of fund,
                                      dollars held by asset class, the stocks funds bought and sold most, the funds and
                                      registrants with the largest inflows and outflows
  data/fund-owners/stocks.json        every US-listed stock a fund holds: funds, shares, dollars, bought, sold
  data/fund-owners/funds.json         every fund: assets, what it holds by asset class, sold / reinvested / redeemed
  data/fund-owners/t/<TICKER>.json    one stock: its largest fund holders, largest buyers and sellers

No published document carries a CUSIP or another licensed identifier.
Events: {} | {"dry_run": true} (+ "keep": true) | {"force": true}
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import re
import time

import boto3
from botocore.config import Config

import fo_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SEC_MANIFEST = "data/warm/sec-datasets/manifest.json"
MASTER_KEY = "data/13f-security-master.json"      # the 13F book's OpenFIGI answers (CUSIP -> ticker)
OUT = "data/fund-owners"
HEAD_KEY = OUT + ".json"
STOCKS_KEY = OUT + "/stocks.json"
FUNDS_KEY = OUT + "/funds.json"
STATE_KEY = "data/warm/fund-owners/_state/state.json.gz"
WORK = os.environ.get("WORK_DIR", "/tmp/fund-owners")
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
STOCK_COLS = ["t", "n", "sec", "ind", "etf", "funds", "funds_b", "sh", "val", "val_b", "px", "out", "new", "closed", "add", "cut", "buy", "sell", "net", "split", "life"]
FUND_COLS = ["name", "family", "etf", "kind", "net", "as_of", "sales", "reinvest", "redeem", "flow", "flow_pct", "both", "stocks", "bonds", "funds", "cash", "other", "wrapper", "index"]
CENSUS_ARCHIVES = 6            # a fund files its census once a year: six quarterly archives hold every fund's newest

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=40))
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


def put(key, body, cache="max-age=300"):
    extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)


def pack(doc):
    """(body, mark): the document as bytes and a mark of its content that ignores when it was written."""
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    basis = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return body, hashlib.sha1(basis).hexdigest()[:14]


def safe_ticker(t):
    return re.sub(r"[^A-Z0-9.\-]", "_", str(t).upper())[:16]


def archives():
    """The N-PORT archives in the bank, oldest first."""
    man = get_json(SEC_MANIFEST) or {}
    out = []
    for name, rec in (((man.get("sets") or {}).get("nport") or {}).get("files") or {}).items():
        m = re.match(r"^(\d{4})q([1-4])_nport\.zip$", name.lower())
        if "#" in name or not rec.get("key") or not m:
            continue
        out.append({"name": name, "key": rec["key"], "quarter": (int(m.group(1)), int(m.group(2))), "mark": str(rec.get("sha256") or rec.get("bytes") or rec.get("size") or "")})
    return sorted(out, key=lambda w: w["quarter"])


def census_archives():
    """The newest N-CEN archives in the bank, oldest first."""
    man = get_json(SEC_MANIFEST) or {}
    out = []
    for name, rec in (((man.get("sets") or {}).get("ncen") or {}).get("files") or {}).items():
        m = re.match(r"^(\d{4})q([1-4])_ncen(?:_\d)?\.zip$", name.lower())
        if "#" in name or not rec.get("key") or not m:
            continue
        out.append({"name": name, "key": rec["key"], "quarter": (int(m.group(1)), int(m.group(2))), "mark": str(rec.get("sha256") or rec.get("bytes") or rec.get("size") or "")})
    out.sort(key=lambda w: (w["quarter"], w["name"]))
    newest = sorted({w["quarter"] for w in out})[-CENSUS_ARCHIVES:]
    return [w for w in out if w["quarter"] in newest]


def fetch(window):
    os.makedirs(WORK, exist_ok=True)
    path = os.path.join(WORK, re.sub(r"[^A-Za-z0-9._-]", "_", window["name"]))
    if not os.path.exists(path):
        s3().download_file(S3_BUCKET, window["key"], path)
    return path


def reference():
    """(by_cusip, meta, us): which ticker a CUSIP is - FMP's profile file first (a US listing wins), then the 13F book's
    OpenFIGI master - {ticker: name, sector, ...}, and the tickers that are US listings."""
    import fmp_bank
    rows = fmp_bank.snapshot("profile") or []
    by_cusip, rank, meta, us = {}, {}, {}, set()
    for p in rows:
        sym = str(p.get("symbol") or "").upper()
        if not sym:
            continue
        is_us = str(p.get("exchange") or "").upper() in US
        price, cap = B.fnum(p.get("price")), B.fnum(p.get("marketCap"))
        if is_us or sym not in meta:
            meta[sym] = {"name": str(p.get("companyName") or "")[:70], "sector": p.get("sector") or None, "industry": p.get("industry") or None,
                         "etf": p.get("isEtf") in (True, "true", "True") or p.get("isFund") in (True, "true", "True"),
                         "shares_out": (cap / price) if price and cap and price > 0 and cap > 0 else None}
        if is_us:
            us.add(sym)
        c = str(p.get("cusip") or "").upper()
        if len(c) == 9:
            score = (2 if is_us else 0) + (1 if p.get("isActivelyTrading") in (True, "true", "True") else 0)
            if score > rank.get(c, -1):
                by_cusip[c], rank[c] = sym, score
    for c, row in ((get_json(MASTER_KEY) or {}).get("by_cusip") or {}).items():
        c = str(c).upper()
        t = str((row or {}).get("ticker") or "").upper()
        if len(c) == 9 and t and (row or {}).get("status") == "resolved" and (c not in by_cusip or by_cusip[c] not in us):
            by_cusip[c] = t
            us.add(t)
    return by_cusip, meta, us


def slim(row, keys=("t", "n", "sec", "funds", "funds_b", "val", "val_b", "out", "new", "closed", "buy", "sell", "net")):
    return {k: row.get(k) for k in keys}


def fund_line(f):
    m = f["mix"]
    part = lambda names: round(sum(m.get(n, 0) for n in names))                    # noqa: E731
    rest = [g for g in B.GROUPS if g not in B.STOCK_GROUPS + B.BOND_GROUPS + ("Other funds", "Cash, repo and money funds")]
    return [f["name"], f["registrant"], f["etf"], f["kind"], round(f["net"]) if f["net"] is not None else None, f["as_of"], round(f["sales"]), round(f["reinvest"]),
            round(f["redeem"]), round(f["flow"]), f["flow_pct"], f["both"], part(B.STOCK_GROUPS), part(B.BOND_GROUPS), part(("Other funds",)), part(("Cash, repo and money funds",)), part(rest),
            f["wrapper"], f["index"]]


def build(paths, ref, pair, generated, log, known=None):
    """Every document, {key: doc}, and the run's summary. known: the census of funds (ETF or not, index or not)."""
    by_cusip, meta, us = ref
    os.makedirs(WORK, exist_ok=True)
    db_path = os.path.join(WORK, "scratch.db")
    db = B.open_db(db_path)
    try:
        names = {0: {}, 1: {}}
        counts = [B.load_quarter(db, paths[0], 0, names[0], log.append), B.load_quarter(db, paths[1], 1, names[1], log.append)]
        holders = {0: {}, 1: {}}
        for q, cusip, n in db.execute("SELECT q, cusip, COUNT(DISTINCT sid) FROM pos GROUP BY q, cusip"):
            holders[q][cusip] = n
        cmap, joined = B.join_names(holders, names, by_cusip, us)
        unnamed = B.finish(db, cmap)
        if joined:
            log.append("a CUSIP the reference does not name, joined to its ticker by the name funds write: %s" % ", ".join("%s (%s archive, %d funds)" % (
                t, "newest" if q == 0 else "earlier", n) for t, q, n in joined[:40]))
        funds = B.funds_of(db, known)
        both = {sid for sid, f in funds.items() if f["both"]}
        months = B.calendar_months(db, B.kinds_of(db))
        groups = B.holdings_by_group(db, both)
        dates = Counter((f["as_of"] or "")[:7] for f in funds.values())
        period = {"newest": pair[0]["name"], "before": pair[1]["name"], "report_months": dict(sorted(dates.items())), "newest_report": max((f["as_of"] or "" for f in funds.values()), default=None)}

        renamed = {t for t, _q, _n in joined}                 # tickers whose two archives name them by different identifiers
        large = []
        stocks, docs = [], {}

        def close(t, rows):
            m = meta.get(t) or {}
            row, top, buyers, sellers = B.security(t, rows, funds, m.get("shares_out"), changed=t in renamed)
            common = row.pop("_common", None)
            if common:
                large.append((abs(row["net"]), "%s net $%.1fbn, split %s, %s, funds hold %s%% of its shares; continuing holders' shares now / before, the commonest: %s of %d" % (
                    t, row["net"] / 1e9, row["split"], "identifier changed" if t in renamed else "same identifier", row["out"], common[0], common[1])))
            if not row["funds"] and not row["funds_b"]:
                return
            row.update(n=m.get("name"), sec=m.get("sector"), ind=m.get("industry"), etf=bool(m.get("etf")))
            stocks.append(row)
            docs[OUT + "/t/%s.json" % safe_ticker(t)] = {
                "schema": B.SCHEMA, "ticker": t, "name": m.get("name"), "generated_at": generated, "period": period, "summary": row, "columns": B.HOLDER_COLS,
                "holders": top, "buyers": buyers, "sellers": sellers,
                "note": "Registered funds (mutual funds, ETFs, closed-end funds) from their N-PORT reports. The %d largest holders of %d; buyers and sellers are funds that "
                        "report in both archives, their change in shares valued at the reported price." % (len(top), row["funds"])}
        cur, rows = None, {}
        for t, sid, q, sh, val, pct in db.execute("SELECT ticker, sid, q, sh, val, pct FROM agg ORDER BY ticker"):
            if t != cur:
                if cur is not None:
                    close(cur, rows)
                cur, rows = t, {}
            r = rows.setdefault(sid, [0.0, 0.0, None, 0.0, 0.0])
            if q == 0:
                r[0], r[1], r[2] = sh or 0.0, val or 0.0, (round(pct, 4) if pct is not None else None)
            else:
                r[3], r[4] = sh or 0.0, val or 0.0
        if cur is not None:
            close(cur, rows)
        for _size, line in sorted(large, reverse=True)[:25]:
            log.append("a large move: " + line)
    finally:
        db.close()
        if os.path.exists(db_path):
            os.remove(db_path)

    stocks.sort(key=lambda r: -r["val"])
    plain = [r for r in stocks if not r["etf"] and r["funds"] >= B.MIN_FUNDS and not r["life"]]
    fl = sorted(funds.values(), key=lambda f: -(f["net"] or 0))
    sized = [f for f in fl if (f["net"] or 0) >= 50e6]
    tot = lambda k: round(sum(f[k] or 0 for f in fl))                                 # noqa: E731
    fund_board = lambda rows: [dict(zip(FUND_COLS, fund_line(f))) for f in rows]            # noqa: E731
    regs = B.flows_by(funds, "registrant")
    head = {
        "schema": B.SCHEMA, "engine": "justhodl-fund-owners", "version": B.VERSION, "generated_at": generated, "period": period,
        "totals": {"funds": len(fl), "funds_in_both": len(both), "net_assets": tot("net"), "sales": tot("sales"), "reinvest": tot("reinvest"), "redeem": tot("redeem"), "flow": tot("flow"),
                   "stocks": len(stocks), "stocks_value": round(sum(r["val"] for r in stocks)), "bought": round(sum(r["buy"] for r in plain)), "sold": round(sum(r["sell"] for r in plain))},
        "by_kind": B.flows_by(funds, "kind"),
        "by_wrapper": B.flows_by(funds, "wrapper"), "by_management": B.flows_by(funds, "index"),
        "months": months, "holdings": groups,
        "registrants": {"count": len(regs), "in": sorted(regs, key=lambda g: -g["flow"])[:B.BOARD], "out": sorted(regs, key=lambda g: g["flow"])[:B.BOARD]},
        "funds_in": fund_board(sorted(fl, key=lambda f: -f["flow"])[:B.BOARD]), "funds_out": fund_board(sorted(fl, key=lambda f: f["flow"])[:B.BOARD]),
        "funds_in_pct": fund_board(B.board(sized, "flow_pct")), "funds_out_pct": fund_board(B.board(sized, "flow_pct", reverse=False)),
        "boards": {"bought": [slim(r) for r in B.board(plain, "net")], "sold": [slim(r) for r in B.board(plain, "net", reverse=False)],
                   "held": [slim(r) for r in B.board(plain, "val")], "most_funds": [slim(r) for r in B.board(plain, "funds")],
                   "new": [slim(r) for r in B.board(plain, "new", keep=lambda r: r["new"] > 0)], "closed": [slim(r) for r in B.board(plain, "closed", keep=lambda r: r["closed"] > 0)],
                   "share": [slim(r) for r in B.board(plain, "out")],
                   "listed": [slim(r) for r in B.board([r for r in stocks if r["life"] == "new listing"], "val")], "gone": [slim(r) for r in B.board([r for r in stocks if r["life"] == "gone"], "val_b")],
                   # a merger paid in shares, a share count shrunk for all: every holder's shares moved together, and that is not buying or selling
                   "reshaped": [dict(slim(r), every=r.get("every"), life=r["life"]) for r in B.board([r for r in stocks if r["life"] in (B.MORE_SHARES, B.FEWER_SHARES)], "val")]},
        "quality": {"newest": counts[0], "before": counts[1], "tickers_named": len(stocks), "splits_read": sum(1 for r in stocks if r["split"]),
                    "common_stock_lines_not_named": {("newest" if q == 0 else "before"): {"lines": n, "value": round(v or 0)} for q, (n, v) in unnamed.items()},
                    "joined_by_name": [t for t, _q, _n in joined], "funds_in_the_census": sum(1 for f in fl if f["index"] is not None)},
        "source": {"what": "SEC Form N-PORT data sets (every registered fund's portfolio for the last month of each fiscal quarter)", "archives": [pair[0]["name"], pair[1]["name"]],
                   "names": "FMP profile file (CUSIP to ticker), the 13F book's security master", "census": "SEC Form N-CEN data sets (ETF or not, index or not)"},
        "notes": ["Funds report for different month-ends: each fund's own report date is given. A stock's fund holders are summed across those dates.",
                  "Money in and out of a fund is its own figure for the three months of its report: shares sold to investors less shares redeemed. Distributions reinvested are given "
                  "beside it and are not counted as new money.",
                  "Bought and sold in a stock: the change in shares of funds that report in both archives, valued at the reported price; a position opened or closed is worth what "
                  "the fund itself reported for it. A fund new to the data bought nothing.",
                  "A stock no fund held the quarter before (a spin-off, an offering) or none holds now is listed apart: its holders received it or were paid out.",
                  "A split is read from the holders; funds report for different month-ends, so each fund's earlier shares are restated only where its two reports stand either side of it.",
                  "A fund that holds other funds is counted with them: totals of assets count that money twice.",
                  "Whether a fund is an ETF, and whether it follows an index, is what it told the SEC's yearly census (Form N-CEN); a fund the census does not hold is told by its "
                  "name. A fund with both mutual-fund and ETF share classes reports one portfolio and stands apart: its dollars cannot be split between the two.",
                  "Money market funds report on Form N-MFP, not here."],
    }
    docs[STOCKS_KEY] = {"schema": B.SCHEMA, "generated_at": generated, "period": period, "columns": STOCK_COLS, "rows": [[r.get(c) for c in STOCK_COLS] for r in stocks]}
    docs[FUNDS_KEY] = {"schema": B.SCHEMA, "generated_at": generated, "period": period, "columns": FUND_COLS, "rows": [fund_line(f) for f in fl]}
    docs[HEAD_KEY] = head
    return docs, {"period": period, "totals": head["totals"], "tickers": len(stocks), "quality": head["quality"]}


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    log = []
    found = archives()
    if len(found) < 2:
        return {"ok": False, "reason": "fewer than two N-PORT archives in the bank", "archives": [w["name"] for w in found]}
    pair = (found[-1], found[-2])
    census_files = census_archives()
    finger = hashlib.sha1(("%s|%s:%s|%s:%s|%s" % (B.VERSION, pair[0]["name"], pair[0]["mark"], pair[1]["name"], pair[1]["mark"], ",".join(w["name"] + w["mark"] for w in census_files))).encode()).hexdigest()[:16]
    state = get_json(STATE_KEY) or {}
    summary = {"ok": True, "version": B.VERSION, "archives": [w["name"] for w in pair], "dry_run": dry, "notes": log}
    if not dry and not event.get("force") and state.get("fingerprint") == finger:
        summary.update(rebuilt=False, reason="no new archive since the last build", seconds=round(time.time() - t0, 1))
        return summary
    generated = now_iso()
    ref = reference()
    log.append("reference: %d CUSIPs named, %d US listings (%.0f s)" % (len(ref[0]), len(ref[2]), time.time() - t0))
    paths = [fetch(w) for w in pair]
    log.append("archives fetched: %s (%.0f s)" % (", ".join("%s %.0f MB" % (w["name"], os.path.getsize(p) / 1e6) for w, p in zip(pair, paths)), time.time() - t0))
    known_paths = [fetch(w) for w in census_files]
    try:
        known = B.census(known_paths)
        log.append("census: %d funds from %s" % (len(known), ", ".join(w["name"] for w in census_files)))
        docs, built = build(paths, ref, pair, generated, log, known)
    finally:
        for p in known_paths:
            if os.path.exists(p):
                os.remove(p)
        if not event.get("keep_archives"):
            for p in paths:
                if os.path.exists(p):
                    os.remove(p)
    docs[HEAD_KEY]["run_seconds"] = round(time.time() - t0, 1)
    writes = {k: pack(d) for k, d in docs.items()}
    hashes = dict(state.get("hashes") or {})
    changed = [k for k, (_b, mark) in writes.items() if hashes.get(k) != mark or k == HEAD_KEY]
    summary.update(rebuilt=True, **built, documents=len(writes), documents_changed=len(changed), bytes_changed=sum(len(writes[k][0]) for k in changed))
    if dry:
        if event.get("keep"):
            summary["kept"] = docs
        summary["seconds"] = round(time.time() - t0, 1)
        return summary
    named = (STOCKS_KEY, FUNDS_KEY, HEAD_KEY)
    with ThreadPoolExecutor(32) as ex:
        list(ex.map(lambda k: put(k, writes[k][0], "max-age=3600"), [k for k in changed if k not in named]))
    if STOCKS_KEY in changed:
        put(STOCKS_KEY, writes[STOCKS_KEY][0])
    if FUNDS_KEY in changed:
        put(FUNDS_KEY, writes[FUNDS_KEY][0])
    put(HEAD_KEY, writes[HEAD_KEY][0])                                    # the headline last: it names the others
    for k in changed:
        hashes[k] = writes[k][1]
    put(STATE_KEY, gzip.compress(json.dumps({"fingerprint": finger, "hashes": hashes, "updated_at": generated, "version": B.VERSION, "archives": summary["archives"]},
                                            separators=(",", ":")).encode(), 6), "no-cache")
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "kept"}, default=str)[:6000])
    return out
