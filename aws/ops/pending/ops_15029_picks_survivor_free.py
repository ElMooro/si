""" - idea 8 (coordinator Dec 23 23:29: ideas from pieces only his system holds, ranked by gain for the risk taken).
Re-test the pick models on S&P 500 members as they were, dead companies included, with statements as first reported:
Khalid's private Sharadar bank (sharadar-bank/: sp500.json, m/sep + m/mcap month ends, sf1 as first reported, tickers).
Same model code as justhodl-pick-models (hf_stock / hf_test / hf_build), only the inputs change. Read-only: prints
aggregate records only (licensed rows are never written anywhere)."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import csv
import io
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-pick-models" / "source"))
from ops_report import report  # noqa: E402
import sharadar_bank as SB  # noqa: E402
import hf_stock as H  # noqa: E402
import hf_test as T  # noqa: E402
import hf_build as HB  # noqa: E402

MAP = {"revenue": "revenue", "cogs": "cor", "gross_profit": "gp", "sga": "sgna", "ebit": "ebit", "net_income": "netinc",
       "shares": "shareswadil", "assets": "assets", "current_assets": "assetsc", "current_liab": "liabilitiesc",
       "liabilities": "liabilities", "receivables": "receivables", "lt_debt": "debt", "retained": "retearn",
       "equity": "equity", "cash": "cashneq", "cfo": "ncfo"}


def years_of(doc):
    out = []
    for cd, rec in sorted(((doc or {}).get("years") or {}).items()):
        dk, end = (rec.get("datekey") or "")[:10], (rec.get("reportperiod") or cd or "")[:10]
        if len(dk) != 10 or len(end) != 10:
            continue
        row = {k: rec.get(v) for k, v in MAP.items()}
        row["end"], row["known"] = end, (date.fromisoformat(dk) + timedelta(days=1)).isoformat()
        if row.get("revenue") is not None and row.get("net_income") is not None and row.get("assets"):
            out.append(row)
    clean = []
    for row in out:
        if clean and (date.fromisoformat(row["end"]) - date.fromisoformat(clean[-1]["end"])).days < 200:
            clean[-1] = row
        else:
            clean.append(row)
    return clean


def tb3ms():
    raw = urllib.request.urlopen("https://fred.stlouisfed.org/graph/fredgraph.csv?id=TB3MS", timeout=60).read().decode()
    rows = list(csv.reader(io.StringIO(raw)))[1:]
    return [[r[0], float(r[1])] for r in rows if len(r) > 1 and r[1] not in ("", ".")]


with report("ops_15029_picks_survivor_free") as r:
    s3 = SB.s3c()
    sp = SB.get_json(s3, "sharadar-bank/sp500.json", {}) or {}
    now, changes = sp.get("current") or [], sp.get("changes") or []
    r.log("sp500: %d now, %d changes, first change %s" % (len(now), len(changes), min((c[0] for c in changes), default=None)))
    fmp_style = [{"date": c[0], "addedTicker": c[2] if c[1] == "added" else None, "removedTicker": c[2] if c[1] == "removed" else None}
                 for c in changes]
    at = H.membership(now, fmp_style)
    names = set(now) | {c[2] for c in changes}
    mp = (SB.get_json(s3, "sharadar-bank/m/sep.json.gz", {}) or {}).get("t") or {}
    mc = (SB.get_json(s3, "sharadar-bank/m/mcap.json.gz", {}) or {}).get("t") or {}
    tk = SB.get_json(s3, "sharadar-bank/tickers.json.gz", {}) or {}
    ix = {c: i for i, c in enumerate(tk.get("columns") or [])}
    info = {}
    for row in tk.get("rows") or []:
        if row[ix["table"]] == "SF1" or (row[ix["table"]] == "SEP" and row[ix["ticker"]] not in info):
            info[row[ix["ticker"]]] = (row[ix["sector"]], row[ix["lastpricedate"]] if str(row[ix["isdelisted"]]).upper() == "Y" else None)
    r.log("month-end prices for %d tickers, values for %d; %d S&P names ever; %d with prices" % (len(mp), len(mc), len(names), sum(1 for t in names if t in mp)))

    def sf1(t):
        return t, SB.get_json(s3, "sharadar-bank/sf1/t/%s.json.gz" % t.replace("/", "_"), {}) or {}
    with ThreadPoolExecutor(24) as ex:
        fin = dict(ex.map(sf1, sorted(names)))
    last_me = H.month_end((date.today().replace(day=1) - timedelta(days=1)).isoformat())
    H.Stock.last_me = last_me
    stocks = {}
    for t in names:
        if t not in mp:
            continue
        m = [[me, v[1], None] for me, v in sorted(mp[t].items()) if v and v[1]]
        m = [[H.month_end(x[0] + "-01") if len(x[0]) == 7 else x[0], x[1], None] for x in m]
        cap = [[H.month_end(me + "-01") if len(me) == 7 else me, v[1] * 1e6] for me, v in sorted((mc.get(t) or {}).items()) if v and v[1]]
        sec, dead = info.get(t, (None, None))
        stocks[t] = H.Stock(t, m, cap, years_of(fin.get(t)), sec, dead)
    if len(stocks) < 400:
        r.fail("too few S&P names with Sharadar prices (%d)" % len(stocks))
        sys.exit(1)
    r.log("stocks built %d (with statements %d)" % (len(stocks), sum(1 for s in stocks.values() if s.years)))
    T.CASH = {H.shift(d, -1): v for d, v in HB.cash_from(HB.X.monthly(tb3ms(), last_me)).items()}
    days = H.month_days(HB.START, last_me)
    panel, mkt = H.build_panel(stocks, days, at)
    cov = {}
    for d in days:
        mem = at(d)
        c = cov.setdefault(d[:4], [0, 0, 0])
        c[0] = max(c[0], sum(1 for t in mem if t in panel[d]))
        c[1] = max(c[1], len(mem))
        c[2] = max(c[2], sum(1 for t in mem if t in panel[d] and panel[d][t]["sig"].get("bp") is not None))
    r.log("COVERAGE year: priced / members / with statements  " + "  ".join("%s %d/%d/%d" % (y, *v) for y, v in sorted(cov.items())))
    for nm, ns in [(k, v[3]) for k, v in HB.BLENDS.items()] + list(HB.EXTRA_BLENDS.items()):
        for d in days:
            sc = T.composite(panel[d], ns)
            for k, row in panel[d].items():
                row["sig"]["c_" + nm] = sc.get(k)
    pub = SB.get_json(s3, "data/pick-models.json", {}) or {}
    old = {m.get("id"): m for m in (pub.get("models") or []) if isinstance(m, dict)}
    out = {}
    for mid in ["c_" + k for k in list(HB.BLENDS) + list(HB.EXTRA_BLENDS)] + list(HB.STOCK_MODELS):
        rec = T.test_model(panel, mid, survivor="free")
        st = rec.get("strict") or {}
        late, early = rec.get("late") or {}, rec.get("early") or {}
        out[mid] = {"verdict": T.verdict(rec), "strict": st.get("verdict"), "cuts": st.get("cuts_risk"), "words": st.get("words"),
                    "late_cagr": late.get("cagr"), "late_all": late.get("cagr_all"), "late_mdd": late.get("mdd"), "late_mdd_all": late.get("mdd_all"),
                    "early_t": early.get("t")}
        o = old.get(mid.replace("c_", "")) or old.get(mid) or {}
        r.log("MODEL %-8s %s strict %s cuts %s | late %.1f%% vs %.1f%% worst %s vs %s | early t %s | %s || before: %s strict %s" % (
            mid, out[mid]["verdict"], out[mid]["strict"], out[mid]["cuts"], 100 * (late.get("cagr") or 0), 100 * (late.get("cagr_all") or 0),
            late.get("mdd"), late.get("mdd_all"), early.get("t"), (st.get("words") or "")[:260],
            o.get("verdict"), ((o.get("record") or {}).get("strict") or {}).get("verdict") if isinstance(o.get("record"), dict) else o.get("strict")))
    r.log("JSON " + json.dumps(out)[:6000])
    r.ok("survivor-free retest done")
