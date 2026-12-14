"""justhodl-insider-history 1.0.0: every insider purchase and sale filed with the SEC since 2006.

Khalid, 2026-12-14: "Make sure we are extracting all the important information from them [10-K/10-Q, 13F, 8-K,
13D ...] to all the different engines in my system that needs them ... there is a lot of the data that my system
getting isnt used properly where it needs to. It isnt even extracted."

The SEC's Insider Transactions Data Sets (Forms 3, 4 and 5, one zip per quarter since 2006 Q1) were banked by
justhodl-sec-datasets under sec-datasets/raw/insiders/ and read by no engine.  This engine reads every quarter once
(the derived quarter is cached under data/insider-history/_q/ and read again only when the SEC replaces the zip),
then adds the days after the newest quarter from the Form 4 feed that the FMP walker banks each day
(data/warm/fmp/insider-trading-latest/<YYYY>/<date>.json.gz).

Only open-market purchases (code P, acquired) and open-market sales (code S, disposed) of non-derivative securities
are counted: grants, option exercises, gifts and tax withholding are not trading decisions.

Writes (all public):
  data/insider-history.json            market-wide monthly history since 2006, weekly for 3 years, quarters, the last
                                       30/90 days against 20 years, roles (CEO/CFO, directors, 10% owners), 10b5-1
                                       plan sales, S&P 500 companies, the biggest buys and sales, buying clusters
  data/insider-history/stocks.json     one row per company: last 12 months and since 2006
  data/insider-history/t/<T>.json      one company: every quarter since 2006 and its latest transactions
  data/insider-history/_state.json     which quarters are read, which company files were written
Once a day.  No paid source, no AI.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import hashlib
import io
import json
import os
import re
import statistics
import time
import zipfile

ENGINE = "justhodl-insider-history"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
RAW = "sec-datasets/raw/insiders/"
MANIFEST = "data/warm/sec-datasets/manifest.json"
CACHE = "data/insider-history/_q/%s.json.gz"
STATE = "data/insider-history/_state.json"
OUT = "data/insider-history.json"
STOCKS = "data/insider-history/stocks.json"
TKEY = "data/insider-history/t/%s.json"
SP500 = "data/sp500.json"
STOCK_ORDER = "data/stock-order.json"     # justhodl-leaders: market value of ~5,000 listed companies (caps_musd)
CACHE_V = "2"                           # bump to read every quarter again (2: typing-error lines dropped)
PRICE_JUMP = 25                         # a line priced 25x above or below the company's median that quarter is a typo
FEED = "insider-trading-latest"
FEED_DAYS = int(os.environ.get("FEED_DAYS", "130"))
RECENT_DAYS = 400                    # transactions kept per company for its latest-transactions list
MAX_VALUE = 5e9                      # a line worth more than $5 billion is a typing error in the filing
SOURCE_LINK = "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets"
csv.field_size_limit(10 ** 8)

MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
TICK_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,9}$")
ROLE_ORDER = ("ceo", "cfo", "officer", "director", "owner10", "other")


# ─────────────────────────────── small helpers ───────────────────────────────
def sec_date(text):
    """'29-SEP-2026' (the data sets' format) or '2026-09-29' -> '2026-09-29'; None when unreadable."""
    s = (text or "").strip()
    if not s:
        return None
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        try:
            return date.fromisoformat(s[:10]).isoformat()
        except ValueError:
            return None
    parts = s.split("-")
    if len(parts) == 3 and parts[1].upper() in MONTHS:
        try:
            return date(int(parts[2]), MONTHS[parts[1].upper()], int(parts[0])).isoformat()
        except ValueError:
            return None
    return None


def fnum(x):
    try:
        v = float(str(x).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def role_of(relationship, title=""):
    """The filer's role from the relationship boxes and officer title (SEC data sets) or FMP's typeOfOwner text."""
    rel = (relationship or "").lower()
    tit = (title or "").lower()
    both = rel + " " + tit
    if "chief executive" in both or re.search(r"\bceo\b", both):
        return "ceo"
    if "chief financial" in both or re.search(r"\bcfo\b", both):
        return "cfo"
    if "officer" in rel or "officer" in tit or "president" in both:
        return "officer"
    if "director" in both:
        return "director"
    if "tenpercent" in rel.replace(" ", "") or "10 percent" in both or "10%" in both:
        return "owner10"
    return "other"


def month_of(d):
    return d[:7]


def quarter_of(d):
    return "%sQ%d" % (d[:4], (int(d[5:7]) - 1) // 3 + 1)


def week_of(d):
    x = date.fromisoformat(d)
    return (x - timedelta(days=x.weekday())).isoformat()


def norm_cik(x):
    s = re.sub(r"\D", "", str(x or ""))
    return str(int(s)) if s else ""


def clean_ticker(sym):
    t = (sym or "").strip().upper().replace("/", ".")
    t = t.split(",")[0].split(";")[0].strip()
    return t if TICK_RE.match(t) and t not in ("NONE", "N/A", "NA") else ""


# ─────────────────────────────── one quarter's zip ───────────────────────────────
def _member(zf, stem):
    for info in zf.infolist():
        if info.filename.upper().rsplit("/", 1)[-1] == stem.upper() + ".TSV":
            return info
    return None


def _rows(zf, stem):
    info = _member(zf, stem)
    if info is None:
        return
    with zf.open(info) as fh:
        text = io.TextIOWrapper(fh, encoding="utf-8", errors="replace", newline="")
        rd = csv.reader(text, delimiter="\t", quoting=csv.QUOTE_NONE)
        head = next(rd, None)
        if not head:
            return
        idx = {h.strip().upper(): i for i, h in enumerate(head)}
        for row in rd:
            yield idx, row


def _get(idx, row, col):
    i = idx.get(col)
    return row[i] if i is not None and i < len(row) else ""


def transactions_from_zip(zbytes):
    """Yield one record per open-market purchase or sale line in a quarter's Forms 3/4/5 zip:
    (txn_date, side 'B'|'S', value, shares, issuer_cik, symbol, issuer_name, owner_key, owner_name, role, plan, filed).
    plan is True/False where the filing ticks the 10b5-1 box (from 2023), None before the box existed."""
    zf = zipfile.ZipFile(io.BytesIO(zbytes))
    subs = {}
    for idx, row in _rows(zf, "SUBMISSION"):
        acc = _get(idx, row, "ACCESSION_NUMBER").strip()
        if not acc:
            continue
        aff = _get(idx, row, "AFF10B5ONE").strip().lower()
        plan = True if aff in ("1", "true", "y", "yes") else (False if aff in ("0", "false", "n", "no") else None)
        subs[acc] = (sec_date(_get(idx, row, "FILING_DATE")), norm_cik(_get(idx, row, "ISSUERCIK")),
                     clean_ticker(_get(idx, row, "ISSUERTRADINGSYMBOL")), _get(idx, row, "ISSUERNAME").strip()[:80], plan)
    owners = {}
    for idx, row in _rows(zf, "REPORTINGOWNER"):
        acc = _get(idx, row, "ACCESSION_NUMBER").strip()
        if acc in owners:          # joint filers (a person and their trust) count once, as the first named owner
            continue
        owners[acc] = (norm_cik(_get(idx, row, "RPTOWNERCIK")), _get(idx, row, "RPTOWNERNAME").strip()[:50],
                       role_of(_get(idx, row, "RPTOWNER_RELATIONSHIP"), _get(idx, row, "RPTOWNER_TITLE")))
    for idx, row in _rows(zf, "NONDERIV_TRANS"):
        code = _get(idx, row, "TRANS_CODE").strip().upper()
        if code not in ("P", "S"):
            continue
        ad = _get(idx, row, "TRANS_ACQUIRED_DISP_CD").strip().upper()
        if (code == "P" and ad not in ("A", "")) or (code == "S" and ad not in ("D", "")):
            continue
        acc = _get(idx, row, "ACCESSION_NUMBER").strip()
        sub = subs.get(acc)
        if not sub:
            continue
        d = sec_date(_get(idx, row, "TRANS_DATE")) or sub[0]
        sh, px = fnum(_get(idx, row, "TRANS_SHARES")), fnum(_get(idx, row, "TRANS_PRICEPERSHARE"))
        if not d or not sh or not px or sh <= 0 or px <= 0:
            continue
        val = sh * px
        if val > MAX_VALUE or d < "2000-01-01":
            continue
        own = owners.get(acc) or ("", "", "other")
        yield (d, "B" if code == "P" else "S", val, sh, sub[1], sub[2], sub[3], own[0] or own[1], own[1], own[2],
               sub[4], sub[0])


def _feed_keep(r, after):
    """Cheap first filter on a banked feed row: a dict, a buy or a sale, filed after `after`."""
    if not isinstance(r, dict):
        return False
    tt = (r.get("transactionType") or "").upper().strip()
    if not (tt == "P" or tt == "S" or tt.startswith("P-") or tt.startswith("S-")):
        return False
    return (r.get("filingDate") or "")[:10] > after


def transactions_from_feed(days_rows, after):
    """Records like transactions_from_zip from the banked Form 4 feed, only filings dated after `after` (the newest
    quarter's end), duplicates (the feed repeats a line on later days) dropped."""
    seen = set()
    for _day, rows in days_rows:
        for r in rows or []:
            if not isinstance(r, dict):
                continue
            tt = (r.get("transactionType") or "").upper().strip()
            side = "B" if tt.startswith("P-") or tt == "P" else ("S" if tt.startswith("S-") or tt == "S" else None)
            if not side:
                continue
            form = str(r.get("formType") or "4").strip()
            if form and not form.startswith("4"):
                continue
            ad = (r.get("acquisitionOrDisposition") or r.get("acquisitionDisposition") or "").upper().strip()
            if (side == "B" and ad not in ("A", "")) or (side == "S" and ad not in ("D", "")):
                continue
            filed = (r.get("filingDate") or "")[:10]
            d = (r.get("transactionDate") or filed)[:10]
            if not filed or filed <= after or not sec_date(d):
                continue
            sh, px = fnum(r.get("securitiesTransacted")), fnum(r.get("price"))
            if not sh or not px or sh <= 0 or px <= 0 or sh * px > MAX_VALUE:
                continue
            owner = norm_cik(r.get("reportingCik")) or (r.get("reportingName") or "").strip()
            key = (str(r.get("url") or ""), owner, d, round(sh, 4), round(px, 4), side)
            if key in seen:
                continue
            seen.add(key)
            yield (d, side, sh * px, sh, norm_cik(r.get("companyCik")), clean_ticker(r.get("symbol")),
                   (r.get("companyName") or "").strip()[:80], owner, (r.get("reportingName") or "").strip()[:50],
                   role_of(r.get("typeOfOwner"), r.get("typeOfOwner")), None, filed)


# ─────────────────────────────── aggregation ───────────────────────────────
def drop_typos(records, caps=None, cap_from="9999"):
    """Drop lines that are typing errors in the filing: a price 25x above or below the company's median price in the same
    stream (a $0.20 share entered as $203.00), or, for lines dated on or after `cap_from`, a value larger than the whole
    company's market value today (caps: ticker -> $). Returns (kept records, number dropped)."""
    recs = list(records)
    prices = defaultdict(list)
    for r in recs:
        if r[3]:
            prices[r[4] or r[5]].append(r[2] / r[3])
    med = {k: statistics.median(v) for k, v in prices.items() if len(v) >= 3}
    caps = caps or {}
    out, dropped = [], 0
    for r in recs:
        ik = r[4] or r[5]
        px = r[2] / r[3] if r[3] else 0
        m = med.get(ik)
        if m and m > 0 and (px > m * PRICE_JUMP or px < m / PRICE_JUMP):
            dropped += 1
            continue
        cap = caps.get(r[5]) if r[5] else None
        if cap and r[0] >= cap_from and r[2] > cap:
            dropped += 1
            continue
        out.append(r)
    return out, dropped


def aggregate(records, recent_from):
    """The derived form of a stream of records: monthly and weekly market totals, per-company quarters, the latest
    transactions.  Distinct buyers/sellers are counted as (insider, company) pairs inside this stream."""
    mon = defaultdict(lambda: {"b_usd": 0.0, "s_usd": 0.0, "b_tx": 0, "s_tx": 0, "bp": set(), "sp": set(),
                               "bi": set(), "si": set(), "cb": set(), "db": set(), "ob": set(), "cs": set(),
                               "plan_s": 0.0, "plan_known_s": 0.0})
    wk = defaultdict(lambda: {"b_usd": 0.0, "s_usd": 0.0, "bp": set(), "sp": set()})
    iss = {}
    tx = []
    n = 0
    for (d, side, val, sh, cik, sym, name, okey, oname, role, plan, filed) in records:
        n += 1
        ik = cik or sym
        if not ik:
            continue
        pair = (okey, ik)
        m = mon[month_of(d)]
        w = wk[week_of(d)]
        if side == "B":
            m["b_usd"] += val; m["b_tx"] += 1; m["bp"].add(pair); m["bi"].add(ik)
            w["b_usd"] += val; w["bp"].add(pair)
            if role in ("ceo", "cfo"):
                m["cb"].add(pair)
            elif role == "director":
                m["db"].add(pair)
            elif role == "owner10":
                m["ob"].add(pair)
        else:
            m["s_usd"] += val; m["s_tx"] += 1; m["sp"].add(pair); m["si"].add(ik)
            w["s_usd"] += val; w["sp"].add(pair)
            if role in ("ceo", "cfo"):
                m["cs"].add(pair)
            if plan is not None:
                m["plan_known_s"] += val
                if plan:
                    m["plan_s"] += val
        rec = iss.get(ik)
        if rec is None:
            rec = iss[ik] = {"sym": sym, "name": name, "filed": filed or "", "q": defaultdict(lambda: [0.0, 0.0, 0.0, 0.0, set(), set(), set()])}
        if filed and filed >= rec["filed"]:
            rec["filed"] = filed
            if sym:
                rec["sym"] = sym
            if name:
                rec["name"] = name
        elif not rec["sym"] and sym:
            rec["sym"] = sym
        q = rec["q"][quarter_of(d)]
        if side == "B":
            q[0] += val; q[2] += sh; q[4].add(okey)
            if role in ("ceo", "cfo"):
                q[6].add(okey)
        else:
            q[1] += val; q[3] += sh; q[5].add(okey)
        if d >= recent_from:
            tx.append([d, side, round(val), round(sh), round(val / sh, 4), ik, oname, role,
                       None if plan is None else int(bool(plan)), filed])
    monthly = {k: {"b_usd": round(v["b_usd"]), "s_usd": round(v["s_usd"]), "b_tx": v["b_tx"], "s_tx": v["s_tx"],
                   "buyers": len(v["bp"]), "sellers": len(v["sp"]), "b_iss": len(v["bi"]), "s_iss": len(v["si"]),
                   "ceo_cfo_buyers": len(v["cb"]), "dir_buyers": len(v["db"]), "owner10_buyers": len(v["ob"]),
                   "ceo_cfo_sellers": len(v["cs"]), "plan_s": round(v["plan_s"]), "plan_known_s": round(v["plan_known_s"])}
               for k, v in mon.items()}
    weekly = {k: {"b_usd": round(v["b_usd"]), "s_usd": round(v["s_usd"]), "buyers": len(v["bp"]), "sellers": len(v["sp"])}
              for k, v in wk.items()}
    issuers = {ik: {"sym": r["sym"], "name": r["name"], "filed": r["filed"],
                    "q": {qk: [round(a[0]), round(a[1]), round(a[2]), round(a[3]), len(a[4]), len(a[5]), len(a[6])]
                          for qk, a in r["q"].items()}}
               for ik, r in iss.items()}
    return {"monthly": monthly, "weekly": weekly, "issuers": issuers, "tx": tx, "lines": n}


def empty_merge():
    return {"monthly": {}, "weekly": {}, "issuers": {}, "tx": []}


def merge_into(acc, p):
    """Add one derived part (a quarter cache or the feed's days) into the accumulator, in place."""
    monthly, weekly, issuers, tx = acc["monthly"], acc["weekly"], acc["issuers"], acc["tx"]
    for k, v in (p.get("monthly") or {}).items():
        t = monthly.setdefault(k, {kk: 0 for kk in v})
        for kk, vv in v.items():
            t[kk] = t.get(kk, 0) + vv
    for k, v in (p.get("weekly") or {}).items():
        t = weekly.setdefault(k, {kk: 0 for kk in v})
        for kk, vv in v.items():
            t[kk] = t.get(kk, 0) + vv
    for ik, r in (p.get("issuers") or {}).items():
        t = issuers.get(ik)
        if t is None:
            t = issuers[ik] = {"sym": r.get("sym") or "", "name": r.get("name") or "", "filed": r.get("filed") or "", "q": {}}
        elif (r.get("filed") or "") >= t["filed"]:
            t["filed"] = r.get("filed") or t["filed"]
            t["sym"] = r.get("sym") or t["sym"]
            t["name"] = r.get("name") or t["name"]
        for qk, a in (r.get("q") or {}).items():
            b = t["q"].get(qk)
            t["q"][qk] = list(a) if b is None else [x + y for x, y in zip(b, a)]
    tx.extend(p.get("tx") or [])
    return acc


def merge(parts):
    """Add derived parts (quarter caches + the feed's days) into one."""
    acc = empty_merge()
    for p in parts:
        merge_into(acc, p)
    return acc


# ─────────────────────────────── the published documents ───────────────────────────────
def _pct_rank(values, x):
    vals = [v for v in values if v is not None]
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v <= x) / len(vals), 1)


def _ratio(b, s):
    return round(b / (b + s), 4) if (b + s) else None


def window(tx, issuers, start, sp500, end=None):
    """Per-company totals of the transactions dated in [start, end]."""
    rows = defaultdict(lambda: {"b_usd": 0.0, "s_usd": 0.0, "buyers": set(), "sellers": set(), "ceo_cfo": set(),
                                "last_buy": "", "last_sell": "", "b_lines": 0, "s_lines": 0})
    for d, side, val, sh, px, ik, oname, role, plan, filed in tx:
        if d < start or (end and d > end):
            continue
        r = rows[ik]
        if side == "B":
            r["b_usd"] += val; r["buyers"].add(oname); r["b_lines"] += 1
            r["last_buy"] = max(r["last_buy"], d)
            if role in ("ceo", "cfo"):
                r["ceo_cfo"].add(oname)
        else:
            r["s_usd"] += val; r["sellers"].add(oname); r["s_lines"] += 1
            r["last_sell"] = max(r["last_sell"], d)
    out = []
    for ik, r in rows.items():
        meta = issuers.get(ik) or {}
        sym = meta.get("sym") or ""
        out.append({"ticker": sym, "name": meta.get("name") or "", "cik": ik if ik.isdigit() else "",
                    "buy_usd": round(r["b_usd"]), "sell_usd": round(r["s_usd"]), "net_usd": round(r["b_usd"] - r["s_usd"]),
                    "buyers": len(r["buyers"]), "sellers": len(r["sellers"]), "ceo_cfo_buyers": len(r["ceo_cfo"]),
                    "last_buy": r["last_buy"] or None, "last_sell": r["last_sell"] or None, "sp500": sym in sp500})
    return out


def sp500_members(doc):
    mem = (doc or {}).get("members") or []
    if isinstance(mem, dict):
        return {str(t).upper().replace("/", ".") for t in mem if t}
    out = set()
    for m in mem:
        t = (m.get("ticker") or m.get("symbol")) if isinstance(m, dict) else (m[0] if isinstance(m, list) and m else m)
        if isinstance(t, str) and t:
            out.add(t.upper().replace("/", "."))
    return out


def build(merged, now, sp500, coverage):
    monthly, weekly, issuers, tx = merged["monthly"], merged["weekly"], merged["issuers"], merged["tx"]
    today = now.date().isoformat()
    months = sorted(m for m in monthly if m <= today[:7])
    cols = ["month", "buy_usd", "sell_usd", "buyers", "sellers", "buy_lines", "sell_lines", "companies_bought",
            "companies_sold", "ceo_cfo_buyers", "director_buyers", "owner10_buyers", "ceo_cfo_sellers",
            "buyer_share", "plan_sale_share"]
    mrows = []
    for m in months:
        v = monthly[m]
        plan = round(v["plan_s"] / v["plan_known_s"], 4) if v.get("plan_known_s") else None
        mrows.append([m, v["b_usd"], v["s_usd"], v["buyers"], v["sellers"], v["b_tx"], v["s_tx"], v["b_iss"], v["s_iss"],
                      v["ceo_cfo_buyers"], v["dir_buyers"], v["owner10_buyers"], v["ceo_cfo_sellers"],
                      _ratio(v["buyers"], v["sellers"]), plan])
    last_complete = (now.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
    shares_hist = [r[13] for r in mrows if r[0] <= last_complete and r[13] is not None]
    # rolling three months, the usual way insider buying is read (one month is noisy)
    roll = []
    for i in range(len(mrows)):
        win = mrows[max(0, i - 2): i + 1]
        b, s = sum(r[3] for r in win), sum(r[4] for r in win)
        roll.append([mrows[i][0], _ratio(b, s)])
    roll_hist = [x[1] for x in roll if x[0] <= last_complete and x[1] is not None]
    weeks = sorted(weekly)[-160:]
    wrows = [[w, weekly[w]["b_usd"], weekly[w]["s_usd"], weekly[w]["buyers"], weekly[w]["sellers"],
              _ratio(weekly[w]["buyers"], weekly[w]["sellers"])] for w in weeks]
    quarters = defaultdict(lambda: [0, 0, 0, 0])
    for r in mrows:
        q = quarter_of(r[0] + "-01")
        quarters[q][0] += r[1]; quarters[q][1] += r[2]; quarters[q][2] += r[3]; quarters[q][3] += r[4]
    qrows = [[q, a[0], a[1], a[2], a[3], _ratio(a[2], a[3])] for q, a in sorted(quarters.items())]

    def recent(days):
        start = (now.date() - timedelta(days=days)).isoformat()
        b_usd = s_usd = 0.0
        bp, sp_ = set(), set()
        for d, side, val, sh, px, ik, oname, role, plan, filed in tx:
            if d < start or d > today:
                continue
            if side == "B":
                b_usd += val; bp.add((oname, ik))
            else:
                s_usd += val; sp_.add((oname, ik))
        share = _ratio(len(bp), len(sp_))
        return {"days": days, "from": start, "buy_usd": round(b_usd), "sell_usd": round(s_usd), "buyers": len(bp),
                "sellers": len(sp_), "buyer_share": share,
                "buyer_share_pct_rank_since_2006": _pct_rank(roll_hist if days >= 60 else shares_hist, share),
                "buyer_share_median_since_2006": round(statistics.median(roll_hist), 4) if roll_hist else None}

    r30, r90 = recent(30), recent(90)
    yoy = None
    if len(mrows) >= 13:
        cur = next((r for r in reversed(mrows) if r[0] <= last_complete), None)
        prev = next((r for r in mrows if cur and r[0] == "%04d-%s" % (int(cur[0][:4]) - 1, cur[0][5:])), None)
        if cur and prev:
            def chg(a, b):
                return round(100.0 * (a - b) / b, 1) if b else None
            yoy = {"month": cur[0], "vs": prev[0], "buyers_pct": chg(cur[3], prev[3]), "sellers_pct": chg(cur[4], prev[4]),
                   "buy_usd_pct": chg(cur[1], prev[1]), "sell_usd_pct": chg(cur[2], prev[2])}
    extremes = sorted((x for x in roll if x[1] is not None and x[0] <= last_complete), key=lambda x: -x[1])[:8]
    lows = sorted((x for x in roll if x[1] is not None and x[0] <= last_complete), key=lambda x: x[1])[:8]

    # S&P 500 companies (today's members, so earlier years carry survivorship)
    sp_mon = defaultdict(lambda: [0, 0, 0, 0])
    for ik, r in issuers.items():
        if (r.get("sym") or "") not in sp500:
            continue
        for qk, a in r["q"].items():
            sp_mon[qk][0] += a[0]; sp_mon[qk][1] += a[1]; sp_mon[qk][2] += a[4]; sp_mon[qk][3] += a[5]
    sp_rows = [[q, a[0], a[1], a[2], a[3], _ratio(a[2], a[3])] for q, a in sorted(sp_mon.items()) if q <= quarter_of(today)]

    w90 = window(tx, issuers, (now.date() - timedelta(days=90)).isoformat(), sp500, today)
    w30 = window(tx, issuers, (now.date() - timedelta(days=30)).isoformat(), sp500, today)

    def agg_row(rows, label):
        return {"ticker": "S&P 500", "name": label, "buy_usd": sum(r["buy_usd"] for r in rows),
                "sell_usd": sum(r["sell_usd"] for r in rows), "net_usd": sum(r["net_usd"] for r in rows),
                "buyers": sum(r["buyers"] for r in rows), "sellers": sum(r["sellers"] for r in rows),
                "ceo_cfo_buyers": sum(r["ceo_cfo_buyers"] for r in rows), "companies": len(rows), "aggregate": True}

    sp90 = [r for r in w90 if r["sp500"]]
    top_buys = [agg_row(sp90, "S&P 500 companies, all insider buys")] + sorted(
        (r for r in w90 if r["buy_usd"] > 0), key=lambda r: -r["buy_usd"])[:150]
    top_sells = [agg_row(sp90, "S&P 500 companies, all insider sales")] + sorted(
        (r for r in w90 if r["sell_usd"] > 0), key=lambda r: -r["sell_usd"])[:150]
    clusters = sorted((r for r in w30 if r["buyers"] >= 3), key=lambda r: (-r["buyers"], -r["buy_usd"]))[:100]
    ceo_buys = sorted((r for r in w90 if r["ceo_cfo_buyers"] > 0), key=lambda r: -r["buy_usd"])[:100]

    reading = None
    rk = r90.get("buyer_share_pct_rank_since_2006")
    if rk is not None:
        if rk >= 85:
            reading = "Insiders are buying far more than usual: the last 90 days rank in the top %d%% of months since 2006." % max(1, round(100 - rk))
        elif rk >= 60:
            reading = "Insiders are buying a little more than usual for the last 90 days (rank %d of 100 since 2006)." % round(rk)
        elif rk > 15:
            reading = "Insider buying is about normal for the last 90 days (rank %d of 100 since 2006)." % round(rk)
        else:
            reading = "Insiders are selling far more than they buy: the last 90 days rank in the bottom %d%% since 2006." % max(1, round(rk))
    return {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "as_of": max((t[0] for t in tx if t[0] <= today), default=months[-1] if months else None),
        "title": "Insider buying and selling since 2006",
        "reading": reading,
        "last_30_days": r30, "last_90_days": r90, "year_change": yoy,
        "monthly_columns": cols, "monthly": mrows,
        "rolling_3m_buyer_share": roll,
        "weekly_columns": ["week", "buy_usd", "sell_usd", "buyers", "sellers", "buyer_share"], "weekly": wrows,
        "quarterly_columns": ["quarter", "buy_usd", "sell_usd", "buyers", "sellers", "buyer_share"], "quarterly": qrows,
        "sp500_quarterly_columns": ["quarter", "buy_usd", "sell_usd", "buyers", "sellers", "buyer_share"],
        "sp500_quarterly": sp_rows,
        "most_buying_months": extremes, "most_selling_months": lows,
        "top_buys_90d": top_buys, "top_sales_90d": top_sells, "buying_clusters_30d": clusters,
        "ceo_cfo_buys_90d": ceo_buys,
        "coverage": coverage,
        "sources": [
            {"name": "SEC Insider Transactions Data Sets (Forms 3, 4 and 5)", "link": SOURCE_LINK,
             "covers": "every filing, one file per quarter, %s to %s" % (coverage.get("first_quarter"), coverage.get("last_quarter"))},
            {"name": "Form 4 filings after the newest SEC quarter (FMP's insider feed, banked daily)",
             "link": "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=4", "covers": coverage.get("feed")},
        ],
        "method": ("Open-market purchases (code P) and sales (code S) of shares and other non-derivative securities. "
                   "Grants, option exercises, gifts and shares withheld for tax are left out. A buyer is one insider "
                   "buying one company in the month; a person and their trust filing together count once. Buyer share "
                   "= buyers / (buyers + sellers). The 10b5-1 box exists on filings from April 2023 only."),
        "limitations": [
            "A late filing for an earlier month is counted in that month once its quarter is read, so the newest months can still rise.",
            "S&P 500 rows use today's members, so earlier years leave out companies that have since left the index.",
            "Prices are what the insider reported; a few filings carry typing errors, lines over $5 billion are dropped.",
        ],
    }


def stock_docs(merged, now, sp500):
    """stocks.json rows and one document per company that has a ticker."""
    issuers, tx = merged["issuers"], merged["tx"]
    today = now.date().isoformat()
    y1 = (now.date() - timedelta(days=365)).isoformat()
    by_ik = defaultdict(list)
    for t in tx:
        by_ik[t[5]].append(t)
    rows, docs = [], {}
    for ik, r in issuers.items():
        sym = r.get("sym") or ""
        qs = sorted(r["q"].items())
        tot_b = sum(a[0] for _, a in qs)
        tot_s = sum(a[1] for _, a in qs)
        mine = sorted(by_ik.get(ik, []), key=lambda t: (t[0], t[9] or ""), reverse=True)
        last12 = [t for t in mine if y1 <= t[0] <= today]
        b12 = sum(t[2] for t in last12 if t[1] == "B")
        s12 = sum(t[2] for t in last12 if t[1] == "S")
        buyers12 = len({t[6] for t in last12 if t[1] == "B"})
        sellers12 = len({t[6] for t in last12 if t[1] == "S"})
        last_buy = next((t[0] for t in mine if t[1] == "B"), None)
        last_sell = next((t[0] for t in mine if t[1] == "S"), None)
        if not last_buy:
            last_buy = next((q for q, a in reversed(qs) if a[0] > 0), None)
        rows.append([sym, r.get("name") or "", ik if ik.isdigit() else "", round(b12), round(s12), buyers12, sellers12,
                     last_buy, last_sell, tot_b, tot_s, int(sym in sp500), qs[0][0] if qs else None])
        if sym:
            docs[sym] = {
                "engine": ENGINE, "version": VERSION, "ticker": sym, "name": r.get("name") or "",
                "cik": ik if ik.isdigit() else "", "sp500": sym in sp500,
                "last_12_months": {"buy_usd": round(b12), "sell_usd": round(s12), "buyers": buyers12, "sellers": sellers12},
                "since_first": {"first_quarter": qs[0][0] if qs else None, "buy_usd": tot_b, "sell_usd": tot_s},
                "quarterly_columns": ["quarter", "buy_usd", "sell_usd", "buy_shares", "sell_shares", "buyers", "sellers", "ceo_cfo_buyers"],
                "quarterly": [[q] + list(a) for q, a in qs],
                "transactions_columns": ["date", "side", "value_usd", "shares", "price", "insider", "role", "plan_10b5_1", "filed"],
                "transactions": [[t[0], "buy" if t[1] == "B" else "sell", t[2], t[3], t[4], t[6], t[7], t[8], t[9]] for t in mine[:60]],
                "source": SOURCE_LINK,
            }
    rows.sort(key=lambda x: (-x[3], -x[9]))
    return rows, docs


# ─────────────────────────────── S3 and the run ───────────────────────────────
def _s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "standard"}))


def get_json(s3, key, gz=False):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    try:
        if gz or raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, gz=False, cache="max-age=600"):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8")
    kw = {"ContentType": "application/json", "CacheControl": cache}
    if gz:
        body = gzip.compress(body, 6)
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)
    return len(body)


def _jsonable(part):
    return part      # aggregate() already returns lists, dicts and numbers only


def lambda_handler(event=None, context=None):
    t0 = time.time()
    event = event or {}
    budget = float(event.get("budget_s") or 780)
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 90)
    now = datetime.now(timezone.utc)
    s3 = _s3()
    state = get_json(s3, STATE) or {}
    qstate = state.get("quarters") or {}
    man = get_json(s3, MANIFEST) or {}
    files = ((man.get("sets") or {}).get("insiders") or {}).get("files") or {}
    names = sorted(files)
    recent_from = (now.date() - timedelta(days=RECENT_DAYS)).isoformat()
    cap_from = (now.date() - timedelta(days=3 * 365)).isoformat()     # today's market value only judges recent lines
    caps = {t: v * 1e6 for t, v in ((get_json(s3, STOCK_ORDER) or {}).get("caps_musd") or {}).items() if isinstance(v, (int, float)) and v > 0}
    read_now, failed = [], []
    for name in names:
        rec = files[name]
        sha = (rec.get("sha256") or rec.get("sec_last_modified") or str(rec.get("bytes"))) + ":v" + CACHE_V
        if (qstate.get(name) or {}).get("src") == sha:
            continue
        if time.time() - t0 > budget * 0.55:      # leave time to merge and publish
            break
        try:
            zb = s3.get_object(Bucket=BUCKET, Key=rec.get("key") or RAW + name)["Body"].read()
            recs, dropped = drop_typos(transactions_from_zip(zb), caps, cap_from)
            part = aggregate(recs, recent_from)
            part["dropped"] = dropped
            del recs
            del zb
            put_json(s3, CACHE % name.replace(".zip", ""), {"file": name, "src": sha, "period": rec.get("period"), **part}, gz=True)
            qstate[name] = {"src": sha, "period": rec.get("period"), "lines": part["lines"],
                            "companies": len(part["issuers"]), "typo_lines_dropped": part.get("dropped", 0),
                            "read_at": now.isoformat(timespec="seconds")}
            read_now.append(name)
        except Exception as e:  # noqa: BLE001
            failed.append([name, str(e)[:160]])
    done = [n for n in names if n in qstate]
    # save what was read before the merge, so a run that dies later never reads those quarters again
    state.update({"engine": ENGINE, "version": VERSION, "quarters": qstate, "reading_at": now.isoformat(timespec="seconds")})
    put_json(s3, STATE, state, cache="no-cache")
    acc = empty_merge()
    for name in done:                       # one cached quarter in memory at a time
        part = get_json(s3, CACHE % name.replace(".zip", ""), gz=True)
        if part:
            part["tx"] = [t for t in part.get("tx") or [] if t[0] >= recent_from]
            merge_into(acc, part)
        del part
    last_period = max((files[n].get("period") or "" for n in done), default="")
    feed_info = None
    if last_period:
        # the banked Form 4 feed, one day at a time (the whole feed is ~10,000 rows a day; 130 days held at once ran the
        # function out of memory in 1.0.1), keeping only buys and sales filed after the newest quarter
        banked, feed_err = [], None
        span = (now.date() - date.fromisoformat(last_period[:10])).days + 3

        def feed_days():
            nonlocal feed_err
            try:
                import fmp_bank
            except Exception as e:  # noqa: BLE001
                feed_err = str(e)[:160]
                return
            for i in range(min(FEED_DAYS, max(span, 1))):
                day = (now.date() - timedelta(days=i)).isoformat()
                try:
                    rows = fmp_bank.walker(FEED, day=day)
                except Exception as e:  # noqa: BLE001
                    feed_err = str(e)[:160]
                    continue
                if isinstance(rows, list) and rows:
                    kept = [r for r in rows if _feed_keep(r, last_period)]
                    del rows
                    if day > last_period:
                        banked.append(day)
                    yield day, kept

        recs, feed_dropped = drop_typos(transactions_from_feed(feed_days(), last_period), caps, cap_from)
        part = aggregate(recs, recent_from)
        del recs
        merge_into(acc, part)
        banked.sort()
        feed_info = {"after": last_period, "days_banked": len(banked), "first_day": banked[0] if banked else None,
                     "last_day": banked[-1] if banked else None, "lines": part["lines"], "typo_lines_dropped": feed_dropped}
        if feed_err:
            feed_info["error"] = feed_err
    merged = acc
    # the data sets start with 2006 Q1; a few lines filed then are dated years earlier and would make months of their own
    first_period = min((files[n].get("period") or "9999" for n in done), default="")
    if first_period and first_period != "9999":
        fm = "%s-%02d" % (first_period[:4], (int(first_period[5:7]) - 1) // 3 * 3 + 1)
        fq = quarter_of(fm + "-01")
        merged["monthly"] = {k: v for k, v in merged["monthly"].items() if k >= fm}
        merged["weekly"] = {k: v for k, v in merged["weekly"].items() if k >= fm + "-01"}
        for r in merged["issuers"].values():
            if isinstance(r.get("q"), dict):
                r["q"] = {k: v for k, v in r["q"].items() if k >= fq}
    sp500 = sp500_members(get_json(s3, SP500))
    coverage = {"quarters_listed": len(names), "quarters_read": len(done), "read_this_run": read_now, "failed": failed,
                "first_quarter": done[0].split("_")[0] if done else None,
                "last_quarter": done[-1].split("_")[0] if done else None, "last_quarter_end": last_period or None,
                "feed": feed_info, "companies": len(merged["issuers"]), "sp500_members": len(sp500),
                "typo_lines_dropped": sum((qstate.get(n) or {}).get("typo_lines_dropped") or 0 for n in done) + ((feed_info or {}).get("typo_lines_dropped") or 0)}
    doc = build(merged, now, sp500, coverage)
    out_bytes = put_json(s3, OUT, doc)
    rows, docs = stock_docs(merged, now, sp500)
    put_json(s3, STOCKS, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"],
                          "columns": ["ticker", "name", "cik", "buy_usd_12m", "sell_usd_12m", "buyers_12m", "sellers_12m",
                                      "last_buy", "last_sell", "buy_usd_since_first", "sell_usd_since_first", "sp500",
                                      "first_quarter"],
                          "rows": rows, "source": SOURCE_LINK})
    hashes = state.get("ticker_hashes") or {}
    todo = []
    for sym, d in docs.items():
        h = hashlib.md5(json.dumps(d, sort_keys=True, default=str).encode()).hexdigest()[:16]
        if hashes.get(sym) != h:
            todo.append((sym, h, d))
    written = 0

    def put_one(item):
        sym, h, d = item
        if time.time() - t0 > budget:
            return None
        d["generated_at"] = doc["generated_at"]
        put_json(s3, TKEY % sym, d)
        return sym, h

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=24) as pool:      # ~13,700 company files on a first run
        for done_one in pool.map(put_one, todo):
            if done_one:
                hashes[done_one[0]] = done_one[1]
                written += 1
    state.update({"engine": ENGINE, "version": VERSION, "updated_at": now.isoformat(timespec="seconds"),
                  "quarters": qstate, "ticker_hashes": hashes, "feed": feed_info})
    put_json(s3, STATE, state, cache="no-cache")
    return {"ok": True, "quarters_read": len(done), "read_now": len(read_now), "failed": failed, "companies": len(merged["issuers"]),
            "company_files_written": written, "bytes": out_bytes, "elapsed_s": round(time.time() - t0, 1),
            "reading": doc.get("reading")}
