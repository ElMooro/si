"""Money and plumbing readings: bank funding stress, global dollar credit, China's FX flows, the world's reserve mix."""
from datetime import datetime, timedelta
import csv
import gzip
import html
import io
import json
import re

from ew_common import Refused, Shape, number, pct, quarter_key, shift_quarter, zscore, month_key

FHLB = {
    "BOGZ1FL763169330Q": "FHLB advances owed by US-chartered banks (Fed Z.1, $ millions)",
    "BOGZ1FL403069330Q": "FHLB advances made, all borrowers (Fed Z.1, $ millions)",
}
FDIC_LIST = "https://api.fdic.gov/banks/failures?limit=60&sort_by=FAILDATE&sort_order=DESC&fields=NAME,CERT,FAILDATE,CITYST,QBFASSET,QBFDEP,COST,RESTYPE,RESTYPE1"
FDIC_YEARS = "https://api.fdic.gov/banks/failures?limit=1&agg_by=FAILYR&agg_limit=200&agg_sum_fields=QBFASSET"
GLI = "https://stats.bis.org/api/v1/data/WS_GLI/all/all?startPeriod=2005&format=csv"
GLI_AREAS = {"3P": "the world outside the issuing area", "4T": "emerging and developing economies", "4U": "emerging Latin America",
             "4W": "emerging Africa and Middle East", "4Y": "emerging Asia and Pacific", "3C": "emerging Europe"}
SAFE_LIST = "https://www.safe.gov.cn/en/DataInterpretation/index%s.html"
SAFE_BASE = "https://www.safe.gov.cn"
COFER_KEY = "data/warm/imf-full/src/COFER.xml.gz"
MONTHS = {m: i + 1 for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july", "august",
                                           "september", "october", "november", "december"])}


def _json(get, url):
    try:
        return json.loads(get(url))
    except ValueError:
        raise Shape("not JSON: %s" % url.split("?")[0]) from None


FRED_CSV = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s"


def fred_quarters(get, ctx, sid):
    """[(date, value)] for a FRED series: the system's resolver first, FRED's own keyless CSV when the resolver refuses
    or serves too little (ops 7760: one refused answer on Dec 13 left the section on Dec 11's figures)."""
    try:
        doc = _json(get, ctx["resolver"] + "/series?id=fred:" + sid)
        rows = [(str(r[0])[:10], number(r[1])) for r in (doc.get("obs") or doc.get("bars") or []) if isinstance(r, (list, tuple)) and len(r) > 1]
        rows = [(d, v) for d, v in rows if v is not None]
        if len(rows) >= 12:
            return rows
    except (Refused, Shape):
        pass
    text = get(FRED_CSV % sid).decode("utf-8", "replace")
    rows = []
    for line in text.splitlines()[1:]:
        parts = line.split(",")
        if len(parts) == 2 and number(parts[1]) is not None:
            rows.append((parts[0][:10], number(parts[1])))
    return rows


def bank_funding(get, held, ctx):
    """FHLB advances (the lender banks run to first, as SVB and First Republic did) and FDIC bank failures."""
    series, flags = {}, []
    for sid, name in FHLB.items():
        rows = fred_quarters(get, ctx, sid)
        if len(rows) < 12:
            raise Shape("%s: only %d quarters served" % (sid, len(rows)))
        vals = [v for _, v in rows]
        yoys = [pct(vals[i], vals[i - 4]) for i in range(4, len(vals))]
        last, prev, year = rows[-1], rows[-2], rows[-5]
        series[sid] = {"name": name, "quarter": quarter_key(last[0]), "usd_bn": round(last[1] / 1000, 1),
                       "qoq_pct": pct(last[1], prev[1]), "yoy_pct": pct(last[1], year[1]),
                       "yoy_z": zscore(yoys[-1], yoys[:-1][-80:]),
                       "history_usd_bn": [[quarter_key(d), round(v / 1000, 1)] for d, v in rows[-40:]]}
    bank = series["BOGZ1FL763169330Q"]
    if (bank["yoy_pct"] or 0) >= 25 or (bank["qoq_pct"] or 0) >= 15:
        flags.append({"level": "warn", "text": "US banks' FHLB borrowing is up %s%% in a year (%s%% in the quarter): banks are reaching for emergency-style funding" % (bank["yoy_pct"], bank["qoq_pct"])})

    raw = _json(get, FDIC_LIST).get("data") or []
    recent = []
    for row in raw:
        d = row.get("data") or row
        try:
            when = datetime.strptime(d["FAILDATE"], "%m/%d/%Y").date()
        except (KeyError, ValueError):
            continue
        recent.append({"date": when.isoformat(), "bank": d.get("NAME"), "place": d.get("CITYST"), "cert": d.get("CERT"),
                       "assets_usd_mn": round((number(d.get("QBFASSET")) or 0) / 1000, 1),
                       "deposits_usd_mn": round((number(d.get("QBFDEP")) or 0) / 1000, 1),
                       "cost_to_fund_usd_mn": None if number(d.get("COST")) is None else round(number(d.get("COST")) / 1000, 1),
                       "resolution": d.get("RESTYPE1")})
    if not recent:
        raise Shape("the FDIC failures list came back empty")
    today = ctx["now"].date()
    last12 = [r for r in recent if r["date"] >= (today - timedelta(days=365)).isoformat()]
    prior12 = [r for r in recent if (today - timedelta(days=730)).isoformat() <= r["date"] < (today - timedelta(days=365)).isoformat()]
    years = {}
    for row in _json(get, FDIC_YEARS).get("data") or []:
        d = row.get("data") or row
        if str(d.get("FAILYR", "")).isdigit() and int(d["FAILYR"]) >= 1990:
            years[d["FAILYR"]] = {"count": d.get("count"), "assets_usd_bn": round((number(d.get("sum_QBFASSET")) or 0) / 1e6, 2)}
    failures = {"last_12_months": {"count": len(last12), "assets_usd_bn": round(sum(r["assets_usd_mn"] for r in last12) / 1000, 2)},
                "prior_12_months": {"count": len(prior12), "assets_usd_bn": round(sum(r["assets_usd_mn"] for r in prior12) / 1000, 2)},
                "recent": recent[:12], "by_year": years}
    if len(last12) >= 2 * max(1, len(prior12)) and len(last12) >= 4:
        flags.append({"level": "warn", "text": "%d US bank failures in the last 12 months against %d the year before" % (len(last12), len(prior12))})
    head = "US banks owe the FHLBs $%sbn (%s, %s%% on the year); %d bank failures in the last 12 months ($%sbn of assets)" % (
        bank["usd_bn"], bank["quarter"], bank["yoy_pct"], len(last12), failures["last_12_months"]["assets_usd_bn"])
    return {"headline": head, "as_of": bank["quarter"], "fhlb": series, "failures": failures, "flags": flags,
            "credit": "Federal Reserve Z.1 Financial Accounts (via FRED); FDIC BankFind failures"}, {}


def global_liquidity(get, held, ctx):
    """BIS global liquidity indicators: credit in dollars, euros and yen to borrowers outside the currency's home."""
    text = get(GLI, 40_000_000).decode("utf-8", "replace")
    rows = list(csv.reader(io.StringIO(text)))
    if not rows or "OBS_VALUE" not in rows[0]:
        raise Shape("the BIS answer has no OBS_VALUE column")
    col = {name: i for i, name in enumerate(rows[0])}
    need = ("CURR_DENOM", "BORROWERS_CTY", "BORROWERS_SECTOR", "LENDERS_SECTOR", "L_POS_TYPE", "L_INSTR", "UNIT_MEASURE", "UNIT_MULT", "TIME_PERIOD")
    if any(n not in col for n in need):
        raise Shape("the BIS answer lacks a column it used to have")
    found = {}
    for r in rows[1:]:
        if len(r) < len(rows[0]):
            continue
        cur, area = r[col["CURR_DENOM"]], r[col["BORROWERS_CTY"]]
        if cur not in ("USD", "EUR", "JPY") or area not in GLI_AREAS:
            continue
        if (r[col["BORROWERS_SECTOR"]], r[col["LENDERS_SECTOR"]], r[col["L_POS_TYPE"]]) != ("N", "A", "I"):
            continue
        instr, unit, q = r[col["L_INSTR"]], r[col["UNIT_MEASURE"]], quarter_key(r[col["TIME_PERIOD"]])
        v = number(r[col["OBS_VALUE"]])
        if q is None or v is None or instr not in ("B", "D", "G"):
            continue
        kind = "yoy" if unit == "771" else ("level" if unit == cur else None)
        if kind == "level":
            v = v * 10 ** int(number(r[col["UNIT_MULT"]]) or 0) / 1e9
        if kind:
            found.setdefault((cur, area, instr, kind), {})[q] = round(v, 2)
    if not found:
        raise Shape("no credit-to-non-banks series in the BIS answer")
    out, flags = {}, []
    for (cur, area, instr, kind), hist in sorted(found.items()):
        if instr != "B":
            continue
        key = "%s_%s" % (cur.lower(), area)
        q = max(hist)
        entry = out.setdefault(key, {"currency": cur, "borrowers": GLI_AREAS[area]})
        if kind == "level":
            entry.update(quarter=q, credit_usd_bn=hist[q] if cur == "USD" else None, credit_bn_own_currency=hist[q])
        else:
            yq = [hist[k] for k in sorted(hist)]
            entry.update(yoy_pct=hist[q], yoy_pct_4q_ago=hist.get(shift_quarter(q, -4)), yoy_z=zscore(hist[q], yq[:-1]),
                         yoy_history=[[k, hist[k]] for k in sorted(hist)[-40:]], quarter=q)
        for part, label in (("D", "debt_securities_yoy_pct"), ("G", "loans_yoy_pct")):
            ph = found.get((cur, area, part, "yoy")) or {}
            if ph:
                entry[label] = ph[max(ph)]
    usd = out.get("usd_3P") or {}
    em = out.get("usd_4T") or {}
    if usd.get("yoy_pct") is not None and usd["yoy_pct"] < 0:
        flags.append({"level": "alert", "text": "Dollar credit to borrowers outside the US is shrinking (%s%% on the year, %s): a dollar-shortage setting" % (usd["yoy_pct"], usd["quarter"])})
    elif usd.get("yoy_pct") is not None and usd.get("yoy_pct_4q_ago") is not None and usd["yoy_pct"] - usd["yoy_pct_4q_ago"] <= -5:
        flags.append({"level": "warn", "text": "Dollar credit to the rest of the world is slowing fast: %s%% a year ago, %s%% now" % (usd["yoy_pct_4q_ago"], usd["yoy_pct"])})
    if em.get("yoy_pct") is not None and em["yoy_pct"] < 0:
        flags.append({"level": "warn", "text": "Dollar credit to emerging economies is shrinking (%s%% on the year)" % em["yoy_pct"]})
    head = "Dollar credit to non-banks outside the US: $%sbn, %s%% on the year (%s); to emerging economies %s%%" % (
        usd.get("credit_usd_bn"), usd.get("yoy_pct"), usd.get("quarter"), em.get("yoy_pct"))
    return {"headline": head, "as_of": usd.get("quarter"), "series": out, "flags": flags,
            "credit": "Source: BIS global liquidity indicators (stats.bis.org)"}, {}


SAFE_FX = re.compile(r"in (\w+) (\d{4}), the amount of foreign exchange settlement and sales by banks (?:was|were) (RMB|USD) ([\d.,]+) billion and (?:RMB|USD) ([\d.,]+) billion", re.I)
SAFE_X = re.compile(r"in (\w+) (\d{4}), the amount of cross-border receipts and payments by non-banking sectors (?:was|were) (RMB|USD) ([\d.,]+) billion and (?:RMB|USD) ([\d.,]+) billion", re.I)


def safe_release(page):
    """The month's figures from one SAFE release page."""
    text = html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", page)))
    out = {}
    for pattern, name in ((SAFE_FX, "fx"), (SAFE_X, "cross_border")):
        for mon, year, cur, a, b in pattern.findall(text):
            if mon.lower() not in MONTHS:
                continue
            month = month_key(year, MONTHS[mon.lower()])
            slot = out.setdefault(month, {})
            first, second = ("settlement", "sales") if name == "fx" else ("receipts", "payments")
            slot.setdefault("%s_%s_%s_bn" % (name, first, cur.lower()), number(a))
            slot.setdefault("%s_%s_%s_bn" % (name, second, cur.lower()), number(b))
    if not out:
        raise Shape("no settlement figures in the release text")
    month = max(out)
    return month, out[month]


def safe_fx(get, held, ctx):
    """China's banks' FX settlement (exporters selling dollars) against sales (buyers of dollars), month by month."""
    months = dict(held.get("months") or {})
    pages = dict(held.get("pages") or {})
    links = []
    for n in range(1, (1 if months else 4) + 1):
        page = get(SAFE_LIST % ("" if n == 1 else "_%d" % n)).decode("utf-8", "replace")
        for href, title in re.findall(r'<a[^>]+href="(/en/\d{4}/\d{4}/\d+\.html)"[^>]*>([^<]{0,200})</a>', page):
            if "Settlement and Sales by Banks" in title and href not in pages and href not in links:
                links.append(href)
        ctx["pause"]()
    problems = []
    for href in links[:15]:
        try:
            month, figures = safe_release(get(SAFE_BASE + href).decode("utf-8", "replace"))
        except Shape as exc:
            problems.append("%s: %s" % (href, exc))
            pages[href] = "unread"
            continue
        months[month] = figures
        pages[href] = month
        ctx["pause"]()
    if not months:
        raise Shape("no SAFE release could be read")
    rows = []
    for m in sorted(months):
        f = months[m]
        s, b = f.get("fx_settlement_usd_bn"), f.get("fx_sales_usd_bn")
        r, p = f.get("cross_border_receipts_usd_bn"), f.get("cross_border_payments_usd_bn")
        rows.append({"month": m, "settlement_usd_bn": s, "sales_usd_bn": b, "net_settlement_usd_bn": None if None in (s, b) else round(s - b, 1),
                     "cross_border_receipts_usd_bn": r, "cross_border_payments_usd_bn": p,
                     "net_cross_border_usd_bn": None if None in (r, p) else round(r - p, 1)})
    last = rows[-1]
    nets = [x["net_settlement_usd_bn"] for x in rows if x["net_settlement_usd_bn"] is not None]
    flags = []
    if last["net_settlement_usd_bn"] is not None and last["net_settlement_usd_bn"] < 0:
        flags.append({"level": "warn", "text": "China's banks sold more dollars than they bought in %s (net %s bn): money leaving China" % (last["month"], last["net_settlement_usd_bn"])})
    head = "China's banks, %s: bought $%sbn of FX from clients and sold $%sbn (net %s)" % (
        last["month"], last["settlement_usd_bn"], last["sales_usd_bn"], last["net_settlement_usd_bn"])
    doc = {"headline": head, "as_of": last["month"], "latest": last, "net_last_3_months_usd_bn": round(sum(nets[-3:]), 1) if nets else None,
           "net_last_12_months_usd_bn": round(sum(nets[-12:]), 1) if len(nets) >= 12 else None,
           "net_z": zscore(nets[-1], nets[:-1]) if nets else None, "months": rows[-60:], "flags": flags, "problems": problems,
           "credit": "Source: State Administration of Foreign Exchange (SAFE), monthly releases"}
    return doc, {"months": months, "pages": pages}


def cofer(get, held, ctx):
    """The world's FX reserves by currency (IMF COFER), read from the system's own IMF bank: the dollar's share over time."""
    try:
        obj = ctx["s3"].get_object(Bucket=ctx["bucket"], Key=COFER_KEY)
    except Exception as exc:  # noqa: BLE001
        raise Refused("the IMF bank's COFER file is not readable (%s)" % type(exc).__name__) from None
    text = gzip.decompress(obj["Body"].read()).decode("utf-8", "replace")
    banked = obj.get("LastModified")
    shares, totals = {}, {}
    for attrs, body in re.findall(r"<Series ([^>]*)>(.*?)</Series>", text, re.S):
        a = dict(re.findall(r'(\w+)="([^"]*)"', attrs))
        if a.get("COUNTRY") != "G001" or a.get("FREQUENCY") != "Q":
            continue
        obs = {quarter_key(t): number(v) for t, v in re.findall(r'TIME_PERIOD="([^"]+)" OBS_VALUE="([^"]+)"', body)}
        obs = {k: v for k, v in obs.items() if k and v is not None}
        if a.get("INDICATOR") == "AFXRA" and a.get("TYPE_OF_TRANSFORMATION") == "SHRO_PT":
            shares[a.get("FXR_CURRENCY", "")[3:]] = obs
        elif a.get("TYPE_OF_TRANSFORMATION") == "NV_USD" and a.get("INDICATOR") in ("TFXRA", "AFXRA") and a.get("FXR_CURRENCY") in ("CI_T", None, ""):
            totals[a["INDICATOR"]] = obs
    usd = shares.get("USD") or {}
    if not usd:
        raise Shape("no dollar share in the banked COFER file")
    q = max(usd)
    cur = {}
    for c in ("USD", "EUR", "JPY", "GBP", "CNY", "CAD", "AUD", "CHF", "OTHC"):
        h = shares.get(c) or {}
        if q in h:
            cur[c] = {"share_pct": round(h[q], 2), "change_1y_pts": None if shift_quarter(q, -4) not in h else round(h[q] - h[shift_quarter(q, -4)], 2),
                      "change_5y_pts": None if shift_quarter(q, -20) not in h else round(h[q] - h[shift_quarter(q, -20)], 2)}
    flags = []
    d1 = cur["USD"]["change_1y_pts"]
    if d1 is not None and d1 <= -1.5:
        flags.append({"level": "warn", "text": "The dollar's share of world reserves fell %s points in a year, to %s%%" % (d1, cur["USD"]["share_pct"])})
    head = "Dollar share of allocated world FX reserves: %s%% (%s), %s points on the year" % (cur["USD"]["share_pct"], q, d1)
    return {"headline": head, "as_of": q, "shares": cur, "usd_share_history": [[k, round(usd[k], 2)] for k in sorted(usd)[-60:]],
            "total_reserves_usd_bn": {k: round(v[max(v)] / 1e9, 1) for k, v in totals.items() if v},
            "banked_at": banked.isoformat() if hasattr(banked, "isoformat") else banked, "flags": flags,
            "credit": "Source: IMF Currency Composition of Official Foreign Exchange Reserves (COFER), from JustHodl's IMF bank"}, {}
