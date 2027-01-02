"""web - what the market AI learns from outside the system: free, dated, text-based daily readings.

Everything read here is DATA from strangers. It is turned into numbers and nothing else: no word on a page is ever followed,
run or shown to another program as an instruction, and a page can't change what the AI does. A site that refuses is left alone.
Each reading keeps its source and its day, and joins the predictions only where a test on unseen years says it helps."""
from __future__ import annotations

import csv
import io
import json
import re
import time
import zipfile

import series as Q
import store as S

SF, GPR = "https://www.frbsf.org/wp-content/uploads/news_sentiment_data.xlsx", "https://www.matteoiacoviello.com/gpr_files/data_gpr_daily_recent.xls"
EPU, TPU = "https://www.policyuncertainty.com/media/All_Daily_Policy_Data.csv", "https://www.policyuncertainty.com/media/All_Daily_TPU_Data.csv"
WIKI = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/%s/daily/20150701/%s"
PAGES = {"fear": ["Recession", "Stock_market_crash", "Bank_run", "Great_Depression", "Bear_market", "Margin_call"], "inflation": ["Inflation", "Hyperinflation", "Consumer_price_index"],
         "safety": ["Gold_as_an_investment", "United_States_Treasury_security", "Money_market_fund"], "greed": ["Bitcoin", "Stock_market", "Call_option", "Short_squeeze"],
         "fed": ["Federal_Reserve", "Quantitative_easing", "Federal_funds_rate", "Repurchase_agreement"]}
GDELT = "https://api.gdeltproject.org/api/v2/doc/doc?query=%s&mode=%s&format=json&startdatetime=%s000000&enddatetime=%s000000"
TOPICS = {"stocks": "%22stock%20market%22", "recession": "recession", "fed": "%22federal%20reserve%22", "banks": "%22bank%20failure%22", "inflation": "inflation", "tariffs": "tariffs"}
SOURCES = [
    {"id": "web:sf_news", "name": "News sentiment, 24 US newspapers", "by": "Federal Reserve Bank of San Francisco", "url": "https://www.frbsf.org/research-and-insights/data-and-indicators/daily-news-sentiment-index/", "from": 1980},
    {"id": "web:gpr", "name": "Geopolitical risk in 10 newspapers", "by": "Caldara and Iacoviello", "url": "https://www.matteoiacoviello.com/gpr.htm", "from": 1985},
    {"id": "web:epu", "name": "Economic policy uncertainty in US newspapers", "by": "Baker, Bloom and Davis", "url": "https://www.policyuncertainty.com/", "from": 1985},
    {"id": "web:tpu", "name": "Trade policy uncertainty in US newspapers", "by": "Baker, Bloom and Davis", "url": "https://www.policyuncertainty.com/", "from": 1985},
    {"id": "web:wiki", "name": "What people look up on Wikipedia (20 money pages)", "by": "Wikimedia", "url": "https://pageviews.wmcloud.org/", "from": 2015},
    {"id": "web:gdelt", "name": "World news volume and tone on six money topics", "by": "GDELT Project", "url": "https://www.gdeltproject.org/", "from": 2017}]


def sheet(b):
    """rows of an .xlsx file's largest sheet, read as plain cells (no formulas run)."""
    z = zipfile.ZipFile(io.BytesIO(b))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        shared = [re.sub(r"<[^>]+>", "", x) for x in re.findall(r"<si>(.*?)</si>", z.read("xl/sharedStrings.xml").decode("utf-8", "replace"), re.S)]
    name = max((n for n in z.namelist() if n.startswith("xl/worksheets/sheet")), key=lambda n: z.getinfo(n).file_size)
    out = []
    for row in re.findall(r"<row[^>]*>(.*?)</row>", z.read(name).decode("utf-8", "replace"), re.S):
        cells = []
        for at, body in re.findall(r"<c([^>]*)>(.*?)</c>", row, re.S):
            v = re.search(r"<v>(.*?)</v>", body, re.S)
            v = v.group(1) if v else None
            cells.append(shared[int(v)] if v is not None and 't="s"' in at else v)
        out.append(cells)
    return out


def serial(x):
    from datetime import date, timedelta
    return (date(1899, 12, 30) + timedelta(days=int(float(x)))).isoformat()


def sf_news():
    out = []
    for r in sheet(S.http(SF, 90)):
        try:
            out.append((serial(r[0]), float(r[1])))
        except (TypeError, ValueError, IndexError):
            continue
    return out


def daily_csv(u):
    out = []
    for r in list(csv.reader(io.StringIO(S.http(u, 90).decode("utf-8", "replace"))))[1:]:
        try:
            out.append(("%04d-%02d-%02d" % (int(r[2]), int(r[1]), int(r[0])), float(r[3])))
        except (ValueError, IndexError):
            continue
    return out


def gpr():
    import xlrd
    s = xlrd.open_workbook(file_contents=S.http(GPR, 120)).sheet_by_index(0)
    head = [str(c).strip().upper() for c in s.row_values(0)]
    di, cols = head.index("DAY"), {k: head.index(k) for k in ("GPRD", "GPRD_ACT", "GPRD_THREAT") if k in head}
    out = {k: [] for k in cols}
    for i in range(1, s.nrows):
        r = s.row_values(i)
        try:
            d = str(int(float(r[di])))
        except (TypeError, ValueError):
            continue
        for k, j in cols.items():
            if isinstance(r[j], float):
                out[k].append(("%s-%s-%s" % (d[:4], d[4:6], d[6:8]), r[j]))
    return out


def smooth(pts, n):
    """a trailing average of the last n readings (nothing later)."""
    pts, out, s = sorted(pts), [], 0.0
    for i, (d, v) in enumerate(pts):
        s += v - (pts[i - n][1] if i >= n else 0.0)
        if i >= n - 1:
            out.append((d, s / n))
    return out


def wiki(until):
    out = {}
    for g, names in PAGES.items():
        tot = {}
        for p in names:
            try:
                items = json.loads(S.http(WIKI % (p, until.replace("-", "")), 60, 2)).get("items") or []
            except Exception:  # noqa: BLE001
                items = []
            for x in items:
                d = x["timestamp"]
                tot.setdefault("%s-%s-%s" % (d[:4], d[4:6], d[6:8]), []).append(x["views"])
            time.sleep(0.2)
        n = max((len(v) for v in tot.values()), default=0)
        out[g] = [(d, float(sum(v))) for d, v in sorted(tot.items()) if len(v) == n]
    return out


def gdelt(until, kept):
    """volume and tone by day since 2017; what is already kept is not asked again. One question every six seconds, as asked."""
    out = {k: dict(v) for k, v in (kept or {}).items()}
    for t, q in TOPICS.items():
        for mode, word in (("timelinevol", "volume"), ("timelinetone", "tone")):
            k = t + "_" + word
            have = out.setdefault(k, {})
            start = max(have) if have else "2017-01-01"
            if start >= until:
                continue
            try:
                time.sleep(6)
                d = json.loads(S.http(GDELT % (q, mode, start.replace("-", ""), until.replace("-", "")), 60, 1).decode("utf-8", "replace"))
                for x in (d.get("timeline") or [{}])[0].get("data") or []:
                    s = x["date"]
                    have["%s-%s-%s" % (s[:4], s[4:6], s[6:8])] = float(x["value"])
            except Exception:  # noqa: BLE001 - refused or slow: keep what there is and ask again tomorrow
                return out
    return out


def load(until, kept=None, log=print):
    """-> ({id: Series}, notes, kept GDELT readings)."""
    out, notes = {}, []

    def add(sid, name, src, pts, lag, kind="level"):
        s = Q.Series(sid, "web", name, src, pts, lag, kind)
        if len(s.t) >= 200:
            out[sid] = s
        else:
            notes.append("%s: %d readings" % (sid, len(s.t)))

    def ask(what, fn):
        try:
            return fn()
        except Exception as ex:  # noqa: BLE001
            notes.append("%s: %s" % (what, type(ex).__name__))
            return None
    p = ask("SF Fed news sentiment", sf_news)
    if p:
        add("web:sf_news", "News sentiment (San Francisco Fed)", "SF Fed", p, 8)
    g = ask("Geopolitical risk", gpr) or {}
    for k, v in g.items():
        add("web:gpr:" + k.lower(), "Geopolitical risk, " + {"GPRD": "all", "GPRD_ACT": "acts", "GPRD_THREAT": "threats"}[k], "Caldara and Iacoviello", smooth(v, 30), 8)
    for sid, u, nm in (("web:epu", EPU, "Policy uncertainty in the news"), ("web:tpu", TPU, "Trade policy uncertainty in the news")):
        p = ask(nm, lambda u=u: daily_csv(u))
        if p:
            add(sid, nm, "Baker, Bloom and Davis", smooth(p, 30), 3)
    for k, v in (ask("Wikipedia", lambda: wiki(until)) or {}).items():
        if v:
            add("web:wiki:" + k, "Wikipedia lookups: " + k, "Wikimedia", smooth(v, 28), 2, "price")
    kept = gdelt(until, kept)
    for k, v in kept.items():
        if len(v) > 300:
            add("web:gdelt:" + k, "World news on " + k.replace("_", ", "), "GDELT", smooth(list(v.items()), 28), 1)
        else:
            notes.append("GDELT %s: %d days" % (k, len(v)))
    log("web: %d series, notes %s" % (len(out), notes))
    return out, notes, kept
