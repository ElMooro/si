"""justhodl-private-markets: private money as the SEC sees it, from two data sets nothing else in the system read.

Khalid 2026-12-14: "there is a lot of the data that my system getting isnt used properly where it needs to. It isnt
even extracted." justhodl-sec-datasets banks the SEC's Form D data sets (every private raise notice since 2008, monthly from 2009) and
the BDC data sets (every business development company's schedule of investments since late 2022); no engine read them.

  Form D   every notice a company or fund files within 15 days of its first sale under Regulation D: who raised, how
           much was sold, the industry, the kind of fund (hedge, private equity, venture), how many investors.
           -> new raises by month since 2009 by kind, the year change, the largest raises of the last 90 days.
  BDC      every loan and stake a BDC (the listed and private credit funds that lend to mid-sized companies) holds,
           at cost and at fair value, from their 10-Q and 10-K filings.
           -> how private credit is marked: value / cost, the share of loans marked below 90% and 80% of cost,
              by quarter, by BDC (largest first) and by industry.

Each SEC file is read once (its derived form is cached under data/private-markets/_c/ and read again only when the SEC
replaces the file). Outputs data/private-markets.json. Real filings only; an amount the filer left out stays out.
"""
import csv
import gzip
import io
import json
import os
import re
import time
import zipfile
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

ENGINE = "justhodl-private-markets"
VERSION = "1.2.0"
BDC_CACHE_V = "3"          # bump to read every BDC file again (3: older files label cost and fair value differently)
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
MANIFEST = "data/warm/sec-datasets/manifest.json"
CACHE = "data/private-markets/_c/%s/%s.json.gz"
STATE = "data/private-markets/_state.json"
OUT = "data/private-markets.json"
MAX_RAISE = 5e10                       # a single notice above $50 billion is a typing error
MIN_MONTH_NOTICES = 100      # Form D months start at the first month with this many new notices (electronic filing from March 2009)
RECENT_DAYS = 120
csv.field_size_limit(10 ** 8)
MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
FORMD_LINK = "https://www.sec.gov/data-research/sec-markets-data/form-d-data-sets"
BDC_LINK = "https://www.sec.gov/data-research/sec-markets-data/bdc-data-sets"

# Form D industry groups -> the sector the page groups them into
SECTOR_RULES = [
    ("Venture capital funds", lambda ind, fund: ind == "pooled investment fund" and "venture" in fund),
    ("Private equity funds", lambda ind, fund: ind == "pooled investment fund" and "private equity" in fund),
    ("Hedge funds", lambda ind, fund: ind == "pooled investment fund" and "hedge" in fund),
    ("Other pooled funds", lambda ind, fund: ind == "pooled investment fund"),
    ("Health care", lambda ind, fund: any(w in ind for w in ("biotech", "health", "pharma", "hospital", "medical"))),
    ("Technology", lambda ind, fund: any(w in ind for w in ("technology", "computer", "telecommunications", "internet"))),
    ("Banks and finance", lambda ind, fund: any(w in ind for w in ("bank", "insurance", "investing", "financial", "lending", "commercial banking"))),
    ("Real estate", lambda ind, fund: any(w in ind for w in ("real estate", "reits", "construction", "residential", "commercial"))),
    ("Energy", lambda ind, fund: any(w in ind for w in ("energy", "oil", "gas", "coal", "electric", "environmental"))),
]
SECTORS = [s[0] for s in SECTOR_RULES] + ["Other companies"]
FUND_SECTORS = SECTORS[:4]


def sector_of(ind, fund):
    i, f = (ind or "").strip().lower(), (fund or "").strip().lower()
    for name, rule in SECTOR_RULES:
        if rule(i, f):
            return name
    return "Other companies"


# ─────────────────────────────── small helpers ───────────────────────────────
def sec_date(text):
    s = (text or "").strip()
    if not s:
        return None
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    if len(s) == 8 and s.isdigit():
        return "%s-%s-%s" % (s[:4], s[4:6], s[6:])
    p = s.split("-")
    if len(p) == 3 and p[1].upper() in MONTHS:
        try:
            return date(int(p[2]), MONTHS[p[1].upper()], int(p[0])).isoformat()
        except ValueError:
            return None
    return None


def num(text):
    s = (text or "").strip().replace(",", "").replace("$", "")
    if not s or s.lower() in ("indefinite", "none", "n/a", "null"):
        return None
    try:
        v = float(s)
    except ValueError:
        return None
    return v if v == v else None


def rows_of(zf, stem):
    """The rows of the member whose name ends with <stem>.tsv, as dicts (case of the header kept)."""
    name = next((n for n in zf.namelist() if n.upper().endswith(stem.upper() + ".TSV")), None)
    if not name:
        return
    with zf.open(name) as fh:
        rd = csv.reader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
        head = next(rd, None)
        if not head:
            return
        for r in rd:
            yield dict(zip(head, r))


# ─────────────────────────────── Form D ───────────────────────────────
def formd_part(zb):
    """One Form D quarter -> monthly totals by sector and the notices filed (new notices only, amendments counted apart)."""
    zf = zipfile.ZipFile(io.BytesIO(zb))
    sub = {}
    for r in rows_of(zf, "FORMDSUBMISSION"):
        if (r.get("TESTORLIVE") or "LIVE").strip().upper() != "LIVE":
            continue
        sub[r.get("ACCESSIONNUMBER")] = (sec_date(r.get("FILING_DATE")), (r.get("SUBMISSIONTYPE") or "").strip().upper())
    iss = {}
    for r in rows_of(zf, "ISSUERS"):
        if (r.get("IS_PRIMARYISSUER_FLAG") or "").strip().upper() in ("YES", "Y", "TRUE"):
            iss[r.get("ACCESSIONNUMBER")] = (r.get("ENTITYNAME") or "").strip(), (r.get("CIK") or "").strip().lstrip("0"), \
                (r.get("STATEORCOUNTRY") or "").strip(), (r.get("ENTITYTYPE") or "").strip(), (r.get("YEAROFINC_VALUE_ENTERED") or "").strip()
    monthly = defaultdict(lambda: defaultdict(lambda: [0, 0.0, 0.0, 0]))   # month -> sector -> [new notices, sold, offered, amendments]
    states = defaultdict(lambda: [0, 0.0])
    notices = []
    lines = 0
    for r in rows_of(zf, "OFFERING"):
        acc = r.get("ACCESSIONNUMBER")
        s = sub.get(acc)
        if not s or not s[0]:
            continue
        lines += 1
        d, kind = s
        m = d[:7]
        ind, fund = (r.get("INDUSTRYGROUPTYPE") or "").strip(), (r.get("INVESTMENTFUNDTYPE") or "").strip()
        sec = sector_of(ind, fund)
        amend = kind != "D" or (r.get("ISAMENDMENT") or "").strip().lower() == "true"
        if amend:
            monthly[m][sec][3] += 1
            continue
        sold, offered = num(r.get("TOTALAMOUNTSOLD")), num(r.get("TOTALOFFERINGAMOUNT"))
        sold = sold if sold is not None and 0 <= sold <= MAX_RAISE else None
        offered = offered if offered is not None and 0 <= offered <= MAX_RAISE else None
        t = monthly[m][sec]
        t[0] += 1
        t[1] += sold or 0.0
        t[2] += offered or 0.0
        name, cik, st, etype, yinc = iss.get(acc, ("", "", "", "", ""))
        states[st or "?"][0] += 1
        states[st or "?"][1] += sold or 0.0
        notices.append([d, name, cik, st, ind, fund, sec, offered, sold, num(r.get("TOTALNUMBERALREADYINVESTED")),
                        num(r.get("MINIMUMINVESTMENTACCEPTED")), etype, yinc, acc])
    return {"monthly": {m: dict(v) for m, v in monthly.items()}, "states": dict(states), "notices": notices, "lines": lines}


# ─────────────────────────────── BDC ───────────────────────────────
def _col(head, *names):
    low = [h.strip().lower() for h in head]
    for n in names:
        if n.lower() in low:
            return low.index(n.lower())
    return None


def bdc_part(zb):
    """One BDC data-set file -> per filing: cost, fair value, how the loans are marked, by industry."""
    zf = zipfile.ZipFile(io.BytesIO(zb))
    name = next((n for n in zf.namelist() if n.lower().endswith("soi.tsv")), None)
    if not name:
        return {"filings": {}, "lines": 0, "note": "no soi.tsv"}
    filings, seen, lines = {}, set(), 0
    with zf.open(name) as fh:
        rd = csv.reader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
        head = next(rd, None)
        if not head:
            return {"filings": {}, "lines": 0, "note": "empty soi.tsv"}
        ix = {k: _col(head, *v) for k, v in {
            "adsh": ["adsh"], "cik": ["cik"], "name": ["name"], "ddate": ["ddate"], "form": ["form"], "filed": ["filed"], "period": ["period"],
            "inv": ["Investment, Identifier Axis"], "type": ["Investment Type Axis"],
            "rate": ["Investment Interest Rate"], "spread": ["Investment, Basis Spread, Variable Rate"]}.items()}
        # The SEC has labelled the same values differently over time: files before mid-2026 carry fair value as
        # "Initial fair value of Investment" and cost as "Adjusted cost basis" (the InvestmentOwnedAtFairValue / AtCost
        # tags), with the newer "Investment Owned, ..." columns present but empty. Take the first filled one per row.
        alts = {"cost": ["Investment Owned, Cost", "Adjusted cost basis", "Investment Owned, at Cost"],
                "fv": ["Investment Owned, Fair Value", "Initial fair value of Investment", "Investment Owned, at Fair Value"],
                "ind": ["Industry Sector Axis", "Investment, Industry Sector [Extensible Enumeration]"]}
        multi = {k: [i for i in (_col(head, n) for n in v) if i is not None] for k, v in alts.items()}
        if not multi["ind"]:                  # the data sets have named the industry column more than one way
            multi["ind"] = [i for i, h in enumerate(head) if "industry" in h.lower() and "axis" in h.lower()][:1] or \
                           [i for i, h in enumerate(head) if "industry" in h.lower()][:1]
        ix["ind"] = multi["ind"][0] if multi["ind"] else None
        accrual = [h for h in head if "accrual" in h.lower()]
        if not multi["cost"] or not multi["fv"] or ix["adsh"] is None:
            return {"filings": {}, "lines": 0, "note": "columns missing"}

        def gm(r, k):
            for i in multi[k]:
                if i < len(r) and r[i].strip():
                    return r[i].strip()
            return ""

        def g(r, k):
            i = ix[k]
            return r[i].strip() if i is not None and i < len(r) else ""
        for r in rd:
            period, dd = sec_date(g(r, "period")), sec_date(g(r, "ddate"))
            if not period or dd != period:          # only the balance at the report date, not the prior-period columns
                continue
            inv = g(r, "inv")
            if not inv:
                continue
            cost, fv = num(gm(r, "cost")), num(gm(r, "fv"))
            if cost is None or fv is None or cost <= 0 or fv < 0 or fv > 50 * cost:
                continue
            adsh = g(r, "adsh")
            key = (adsh, inv)
            if key in seen:
                continue
            seen.add(key)
            lines += 1
            f = filings.get(adsh)
            if f is None:
                f = filings[adsh] = {"cik": g(r, "cik").lstrip("0"), "name": g(r, "name"), "form": g(r, "form"), "filed": sec_date(g(r, "filed")),
                                     "period": period, "n": 0, "cost": 0.0, "fv": 0.0, "b90": 0.0, "b80": 0.0, "b50": 0.0, "above": 0.0,
                                     "sp_w": 0.0, "sp_c": 0.0, "rt_w": 0.0, "rt_c": 0.0, "ind": defaultdict(lambda: [0.0, 0.0, 0.0])}
            mk = fv / cost
            f["n"] += 1
            f["cost"] += cost
            f["fv"] += fv
            if mk < 0.9:
                f["b90"] += cost
            if mk < 0.8:
                f["b80"] += cost
            if mk < 0.5:
                f["b50"] += cost
            if mk > 1.0:
                f["above"] += cost
            sp, rt = num(g(r, "spread")), num(g(r, "rate"))
            if sp is not None and 0 < sp < 0.3:
                f["sp_w"] += sp * cost
                f["sp_c"] += cost
            if rt is not None and 0 < rt < 0.5:
                f["rt_w"] += rt * cost
                f["rt_c"] += cost
            ind = gm(r, "ind")
            if "#" in ind:                          # extensible enumeration: a taxonomy URI ending in ...Member
                ind = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", ind.rsplit("#", 1)[1]).replace(" Member", "")
            ind = re.sub(r"\s*\[Member\]\s*$", "", ind) or "(not stated)"
            t = f["ind"][ind[:80]]
            t[0] += cost
            t[1] += fv
            if mk < 0.8:
                t[2] += cost
    for f in filings.values():
        f["ind"] = {k: [round(x) for x in v] for k, v in f["ind"].items()}
        for k in ("cost", "fv", "b90", "b80", "b50", "above", "sp_w", "sp_c", "rt_w", "rt_c"):
            f[k] = round(f[k], 2)
    return {"filings": filings, "lines": lines, "accrual_columns": accrual[:10],
            "industry_column": head[ix["ind"]] if ix["ind"] is not None else None,
            "value_columns": {k: [head[i] for i in v] for k, v in multi.items()}}


# ─────────────────────────────── build ───────────────────────────────
def pct(a, b):
    return round(100.0 * a / b, 2) if b else None


def yoy(cur, prev):
    return round(100.0 * (cur - prev) / prev, 1) if prev else None


def build_formd(parts, now):
    monthly = defaultdict(lambda: defaultdict(lambda: [0, 0.0, 0.0, 0]))
    states = defaultdict(lambda: [0, 0.0])
    notices = []
    cut = (now.date() - timedelta(days=RECENT_DAYS)).isoformat()
    for p in parts:
        for m, secs in (p.get("monthly") or {}).items():
            for s, v in secs.items():
                t = monthly[m][s]
                for i in range(4):
                    t[i] += v[i]
        notices.extend(n for n in (p.get("notices") or []) if n[0] >= cut)
    months = sorted(m for m in monthly if m <= now.strftime("%Y-%m"))
    # electronic Form D filing became mandatory in March 2009; the few 2008 notices would make months of their own
    start = next((m for m in months if sum(x[0] for x in monthly[m].values()) >= MIN_MONTH_NOTICES), None) if months else None
    if start:
        months = [m for m in months if m >= start]
    cols = ["month", "new_notices", "sold_usd", "offered_usd", "amendments", "fund_notices", "fund_sold_usd", "company_notices", "company_sold_usd"] + \
        ["%s_n" % s for s in SECTORS] + ["%s_usd" % s for s in SECTORS]
    rows = []
    for m in months:
        v = monthly[m]
        tot = [sum(v[s][i] for s in v) for i in range(4)]
        fn = sum(v[s][0] for s in v if s in FUND_SECTORS)
        fs = sum(v[s][1] for s in v if s in FUND_SECTORS)
        rows.append([m, tot[0], round(tot[1]), round(tot[2]), tot[3], fn, round(fs), tot[0] - fn, round(tot[1] - fs)] +
                    [v[s][0] if s in v else 0 for s in SECTORS] + [round(v[s][1]) if s in v else 0 for s in SECTORS])
    # the newest month is still filling (notices arrive up to 15 days after the first sale; the SEC posts quarterly)
    by = {r[0]: r for r in rows}
    last_full = rows[-1][0] if rows else None
    yc = None
    if last_full:
        p = by.get("%d%s" % (int(last_full[:4]) - 1, last_full[4:]))
        if p:
            yc = {"month": last_full, "notices_pct": yoy(by[last_full][1], p[1]), "sold_pct": yoy(by[last_full][2], p[2]),
                  "fund_notices_pct": yoy(by[last_full][5], p[5]), "company_notices_pct": yoy(by[last_full][7], p[7])}
    # last 12 months by sector against the 12 before
    def window(ms):
        out = defaultdict(lambda: [0, 0.0])
        for m in ms:
            for s, v in monthly[m].items():
                out[s][0] += v[0]
                out[s][1] += v[1]
        return out
    last12, prior12 = window(months[-12:]), window(months[-24:-12])
    sectors = [{"sector": s, "notices_12m": last12[s][0], "sold_12m": round(last12[s][1]), "notices_prior_12m": prior12[s][0],
                "sold_prior_12m": round(prior12[s][1]), "notices_change_pct": yoy(last12[s][0], prior12[s][0]),
                "sold_change_pct": yoy(last12[s][1], prior12[s][1])} for s in SECTORS]
    sectors.sort(key=lambda x: -x["sold_12m"])
    notices.sort(key=lambda n: (n[8] or 0), reverse=True)
    ncols = ["filed", "issuer", "cik", "state", "industry", "fund_type", "sector", "offered_usd", "sold_usd", "investors", "min_investment", "entity_type", "year_incorporated", "accession"]
    d90 = (now.date() - timedelta(days=90)).isoformat()
    top_co = [n for n in notices if n[0] >= d90 and n[6] not in FUND_SECTORS][:60]
    top_fund = [n for n in notices if n[0] >= d90 and n[6] in FUND_SECTORS][:60]
    latest = sorted(notices, key=lambda n: n[0], reverse=True)[:150]
    return {"columns": cols, "monthly": rows, "year_change": yc, "sectors_12m": sectors, "notice_columns": ncols,
            "largest_company_raises_90d": top_co, "largest_fund_raises_90d": top_fund, "latest_notices": latest,
            "months": len(rows), "first_month": rows[0][0] if rows else None, "last_month": last_full}


def build_bdc(parts):
    best = {}
    accrual, ind_cols, cols, val_cols = set(), set(), None, set()
    for p in parts:
        accrual.update(p.get("accrual_columns") or [])
        if p.get("industry_column"):
            ind_cols.add(p["industry_column"])
        for k, v in (p.get("value_columns") or {}).items():
            val_cols.update("%s: %s" % (k, x) for x in v)
        if cols is None and p.get("columns"):
            cols = p["columns"]
        for adsh, f in (p.get("filings") or {}).items():
            k = (f["cik"], f["period"])
            if k not in best or (f.get("filed") or "") > (best[k].get("filed") or ""):
                best[k] = dict(f, adsh=adsh)
    byq = defaultdict(list)
    for f in best.values():
        q = f["period"][:7]
        byq[q].append(f)
    qrows = []
    for q in sorted(byq):
        fs = byq[q]
        if len(fs) < 5:                     # a quarter with only a handful of late filers says little
            continue
        c = sum(f["cost"] for f in fs)
        v = sum(f["fv"] for f in fs)
        spc = sum(f["sp_c"] for f in fs)
        qrows.append([q, len(fs), sum(f["n"] for f in fs), round(c), round(v), round(v / c, 4) if c else None,
                      pct(sum(f["b90"] for f in fs), c), pct(sum(f["b80"] for f in fs), c), pct(sum(f["b50"] for f in fs), c),
                      round(sum(f["sp_w"] for f in fs) / spc * 100, 2) if spc else None])
    latest_q = qrows[-1][0] if qrows else None
    # the newest filing of each BDC (its latest quarter), largest first
    newest = {}
    for f in best.values():
        if f["cik"] not in newest or f["period"] > newest[f["cik"]]["period"]:
            newest[f["cik"]] = f
    prev = {(f["cik"], f["period"][:7]): f for f in best.values()}
    bdcs = []
    for f in sorted(newest.values(), key=lambda x: -x["fv"]):
        if f["cost"] <= 0:
            continue
        py = "%d%s" % (int(f["period"][:4]) - 1, f["period"][4:7])
        p = prev.get((f["cik"], py))
        bdcs.append([f["name"], f["cik"], f["period"], f["form"], f["n"], round(f["cost"]), round(f["fv"]), round(f["fv"] / f["cost"], 4),
                     pct(f["b90"], f["cost"]), pct(f["b80"], f["cost"]), round(f["sp_w"] / f["sp_c"] * 100, 2) if f["sp_c"] else None,
                     round(p["fv"] / p["cost"], 4) if p and p["cost"] else None])
    ind = defaultdict(lambda: [0.0, 0.0, 0.0, 0])
    for f in (byq.get(latest_q) or []):
        for k, v in f["ind"].items():
            t = ind[k]
            t[0] += v[0]
            t[1] += v[1]
            t[2] += v[2]
            t[3] += 1
    inds = sorted(([k, round(v[0]), round(v[1]), round(v[1] / v[0], 4) if v[0] else None, pct(v[2], v[0]), v[3]] for k, v in ind.items() if v[0] > 0), key=lambda x: -x[1])
    return {"quarter_columns": ["quarter", "bdcs", "loans", "cost_usd", "fair_value_usd", "value_to_cost", "below_90_pct", "below_80_pct", "below_50_pct", "avg_spread_pct"],
            "quarters": qrows, "latest_quarter": latest_q,
            "bdc_columns": ["name", "cik", "period", "form", "loans", "cost_usd", "fair_value_usd", "value_to_cost", "below_90_pct", "below_80_pct", "avg_spread_pct", "value_to_cost_year_before"],
            "bdcs": bdcs[:200], "bdc_count": len(bdcs),
            "industry_columns": ["industry", "cost_usd", "fair_value_usd", "value_to_cost", "below_80_pct", "bdcs"], "industries": inds[:80],
            "accrual_columns_seen": sorted(accrual)[:10], "industry_columns_seen": sorted(ind_cols)[:5],
            "value_columns_seen": sorted(val_cols)[:12]}


def reading(fd, bd):
    out = []
    yc = (fd or {}).get("year_change") or {}
    if yc.get("notices_pct") is not None:
        out.append("Private raise notices in %s were %+.0f%% against a year earlier (companies %+.0f%%, funds %+.0f%%)." % (
            yc["month"], yc["notices_pct"], yc.get("company_notices_pct") or 0, yc.get("fund_notices_pct") or 0))
    q = (bd or {}).get("quarters") or []
    if q:
        last = q[-1]
        prev = next((r for r in q if r[0] == "%d%s" % (int(last[0][:4]) - 1, last[0][4:])), None)
        s = "BDC loans were marked at %.1f%% of cost in %s, with %.1f%% of cost below 80%%" % (100 * (last[5] or 0), last[0], last[7] or 0)
        if prev and prev[7] is not None:
            s += " (%.1f%% a year before)" % prev[7]
        out.append(s + ".")
    return " ".join(out)


# ─────────────────────────────── S3 ───────────────────────────────
def _s3():
    import boto3
    return boto3.client("s3")


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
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


def lambda_handler(event=None, context=None):
    t0 = time.time()
    event = event or {}
    budget = float(event.get("budget_s") or 780)
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 90)
    now = datetime.now(timezone.utc)
    s3 = _s3()
    state = get_json(s3, STATE) or {}
    seen = state.get("files") or {}
    man = get_json(s3, MANIFEST) or {}
    sets = man.get("sets") or {}
    read_now, failed = [], []
    for kind, fn in (("formd", formd_part), ("bdc", bdc_part)):
        files = (sets.get(kind) or {}).get("files") or {}
        for name in sorted(files, reverse=(kind == "bdc")):       # BDC: newest first, so the latest quarter lands first
            if "#" in name:
                continue
            rec = files[name]
            sha = rec.get("sha256") or rec.get("sec_last_modified") or str(rec.get("bytes"))
            if kind == "bdc":
                sha += ":v" + BDC_CACHE_V
            if (seen.get(kind + "/" + name) or {}).get("src") == sha:
                continue
            if time.time() - t0 > budget * 0.6:
                break
            try:
                zb = s3.get_object(Bucket=BUCKET, Key=rec["key"])["Body"].read()
                part = fn(zb)
                del zb
                put_json(s3, CACHE % (kind, name.replace(".zip", "")), part, gz=True)
                seen[kind + "/" + name] = {"src": sha, "lines": part.get("lines"), "read_at": now.isoformat(timespec="seconds"), "period": rec.get("period")}
                read_now.append(kind + "/" + name)
            except Exception as e:  # noqa: BLE001
                failed.append([kind + "/" + name, (type(e).__name__ + ": " + str(e))[:160]])
    state.update({"engine": ENGINE, "version": VERSION, "files": seen, "reading_at": now.isoformat(timespec="seconds")})
    put_json(s3, STATE, state, cache="no-cache")

    def parts(kind):
        for k in sorted(seen):
            if k.startswith(kind + "/"):
                p = get_json(s3, CACHE % (kind, k.split("/", 1)[1].replace(".zip", "")))
                if p:
                    yield p
    fd = build_formd(list(parts("formd")), now)
    bd = build_bdc(list(parts("bdc")))
    listed = {k: len([n for n in ((sets.get(k) or {}).get("files") or {}) if "#" not in n]) for k in ("formd", "bdc")}
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
           "reading": reading(fd, bd), "formd": fd, "bdc": bd,
           "coverage": {"formd_files_listed": listed["formd"], "formd_files_read": len([k for k in seen if k.startswith("formd/")]),
                        "bdc_files_listed": listed["bdc"], "bdc_files_read": len([k for k in seen if k.startswith("bdc/")]),
                        "read_this_run": read_now, "failed": failed},
           "sources": [{"name": "SEC Form D data sets", "url": FORMD_LINK}, {"name": "SEC BDC data sets (schedules of investments)", "url": BDC_LINK}],
           "method": ["Form D: a new notice (not an amendment) counts once in the month it was filed; dollars are the amount sold so far as the notice states it. Funds are pooled investment funds by the fund type they tick.",
                      "BDC: each loan or stake at the report date, cost and fair value as the BDC marked it; value / cost and the share of cost marked below 90%, 80% and 50% are cost-weighted. A BDC's newest filing for each quarter counts once."],
           "limitations": ["Form D is a notice, not a registration: amounts are what the filer stated, and many raises never file one.",
                           "The newest month fills as late notices arrive; the SEC posts Form D quarterly and BDC files monthly.",
                           "BDC marks are the funds' own valuations (level 3).",
                           "Before mid-2026 the SEC data sets label cost and fair value 'Adjusted cost basis' and 'Initial fair value of Investment'; both labellings are read. Most BDCs do not tag an industry, so many loans show as not stated."]}
    size = put_json(s3, OUT, doc)
    state["updated_at"] = now.isoformat(timespec="seconds")
    put_json(s3, STATE, state, cache="no-cache")
    return {"ok": True, "read_now": len(read_now), "failed": failed, "formd_months": fd["months"], "bdc_quarters": len(bd["quarters"]),
            "bytes": size, "elapsed_s": round(time.time() - t0, 1)}
